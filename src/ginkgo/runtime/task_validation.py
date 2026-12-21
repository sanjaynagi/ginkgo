"""Task contract validation and return-value coercion.

This module isolates the rules that decide whether a task definition,
its resolved inputs, and its return value are well-formed. The logic was
previously inlined in ``ConcurrentEvaluator`` — extracting it lets the
scheduler stay focused on graph and lifecycle management while keeping
validation independently testable.
"""

from __future__ import annotations

import numbers
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Iterable, Literal, get_args, get_origin

import numpy as np

from ginkgo.core.directive import ExecutionDirective
from ginkgo.core.expr import Expr, ExprList, OutputIndex, OutputName
from ginkgo.core.remote import RemoteRef, is_remote_uri
from ginkgo.core.secret import SecretRef
from ginkgo.core.task import TaskDef
from ginkgo.core.types import (
    annotation_includes,
    file,
    PLAIN_SCALAR_TYPES,
    folder,
    holds_only_plain_scalars,
    is_path_like,
    is_path_shaped_annotation,
    is_untracked_annotation,
    looks_like_path_string,
    pair_elements_with_annotations,
    plain_data_strings,
    rebuild_sequence,
    require_path_value,
    tmp_dir,
    untracked,
    unwrap_optional_annotation,
)
from ginkgo.runtime.backend import ExecutionEnvironment
from ginkgo.runtime.environment.secrets import SecretResolver, collect_secret_refs
from ginkgo.runtime.artifacts.value_codec import CodecError, ensure_serializable
from ginkgo.runtime.task_kinds import task_kind
from ginkgo.errors import FailureKind, GinkgoError
from ginkgo.plugins.api import TaskKind
from ginkgo.plugins.registry import plugin_registry

if TYPE_CHECKING:
    from ginkgo.runtime.placement import Placement


class EnvNotAllowedError(GinkgoError, TypeError):
    """Raised when a task declares ``env=`` on a kind that cannot take one."""

    diagnostic_code: ClassVar[str] = "invalid_env_kind"
    diagnostic_suggestion: ClassVar[str] = (
        "Declare the task with a kind that runs in a foreign environment."
    )

    def __init__(self, *, task_def: TaskDef) -> None:
        allowed = ", ".join(
            f"@task({kind.name!r})" for kind in plugin_registry().all(TaskKind) if kind.allows_env
        )
        super().__init__(
            f"{task_def.base_name} uses env {task_def.env!r} but is declared with "
            f"kind={task_def.kind!r}, which cannot run in a foreign environment. "
            f"Use one that can: {allowed or 'none is installed'}."
        )


def _normalized(path: Any) -> str:
    """Normalise a path value the same way :mod:`edge_inference` does.

    Kept local (rather than importing ``edge_inference``) to avoid a cycle:
    ``edge_inference`` itself imports ``contains_dynamic_expression`` from
    this module.
    """
    return os.path.normpath(os.path.abspath(str(path)))


def is_path_annotation(annotation: Any) -> bool:
    """Return whether an annotation is a pathlib path type."""
    return isinstance(annotation, type) and issubclass(annotation, Path)


def _resolved_existing_path_text(value: Any) -> str | None:
    """Return *value*'s text when it is a path-like, non-remote, existing path.

    Shared groundwork for :func:`is_content_trackable_path_value` and
    :func:`is_untracked_path_value`: both need "is this even a path worth
    asking about" before they diverge on what to do with it.
    """
    if not is_path_like(value):
        return None
    text = str(value)
    if not text or is_remote_uri(text):
        return None
    # os.path.exists, not Path.exists: a string that cannot name a path at all
    # — a long piece of text, say, longer than NAME_MAX or carrying a NUL —
    # must answer "not an existing path" rather than raise.
    if not os.path.exists(text):
        return None
    return text


def is_content_trackable_path_shape(*, annotation: Any, value: Any) -> bool:
    """Return whether a value would be content-hashed if its file existed.

    Everything :func:`is_content_trackable_path_value` checks except that the
    file is there, so a caller can notice a task creating such a file.
    """
    if (
        annotation is tmp_dir
        or is_untracked_annotation(annotation)
        or is_path_shaped_annotation(annotation)
    ):
        return False
    if isinstance(value, (file, folder, tmp_dir, untracked)) or not is_path_like(value):
        return False
    text = str(value)
    if not text or is_remote_uri(text) or "\x00" in text:
        return False
    return looks_like_path_string(text)


def is_content_trackable_path_value(*, annotation: Any, value: Any) -> bool:
    """Return whether a value is a root-input path eligible for content hashing.

    The #307 phase 2 rule: a parameter that is not ``Out[...]``, not
    ``tmp_dir``, not ``untracked``, and not already annotated ``file``/
    ``folder`` (those are content-hashed by their own branch already) is
    nonetheless content-hashed — like a ``file`` input — when its value:

    - is a ``str``/``PathLike``, not a remote URI (``is_remote_uri``);
    - reads as a path textually, per :func:`~ginkgo.core.types.looks_like_path_string`
      (a separator or a file extension — a bare word like ``"alpha"`` does
      not qualify even if a same-named file exists);
    - names an existing **regular file** on disk (``os.path.isfile``,
      following symlinks).

    A directory is deliberately excluded — hashing "." or "results" would
    hash an entire tree as a side effect of a plain ``str`` parameter, which
    is never what a caller passing a bare directory name intends. A
    directory stays keyed by its path string only (see
    :func:`is_untracked_path_value`); annotate it ``folder`` to track its
    contents.

    Parameters
    ----------
    annotation : Any
        The declared annotation of the parameter receiving ``value``. Passed
        already unwrapped of any admits-``None`` optional and already known
        not to be an ``Out[...]`` parameter (the caller checks that first).
    value : Any
        The resolved argument value.

    Returns
    -------
    bool
        ``True`` when the value should be content-hashed as a root path
        input.
    """
    # The textual test first: it settles most strings without a stat or a
    # walk over the annotation.
    if not is_path_like(value) or not looks_like_path_string(str(value)):
        return False
    if (
        annotation is tmp_dir
        or is_untracked_annotation(annotation)
        or is_path_shaped_annotation(annotation)
    ):
        return False
    if isinstance(value, (file, folder, tmp_dir, untracked)):
        return False
    text = _resolved_existing_path_text(value)
    return text is not None and os.path.isfile(text)


def is_untracked_path_value(*, annotation: Any, value: Any) -> bool:
    """Return whether a value is a path whose contents miss the cache key.

    True when the declared annotation is not path-shaped (and not
    ``untracked``, which already says so explicitly) and the value is
    nonetheless a path naming something that exists on disk, but is not
    eligible for the root-input content hashing
    :func:`is_content_trackable_path_value` performs — a directory (never
    auto-hashed; annotate ``folder``), or a bare word that happens to collide
    with a file name (no separator, no extension). Such a value contributes
    only its path string to the downstream cache key, so content changes
    never invalidate it.

    A ``file`` / ``folder`` marker instance is excluded because the cache key
    content-hashes it whatever the annotation says.

    Parameters
    ----------
    annotation : Any
        The declared annotation of the parameter receiving ``value``.
    value : Any
        The resolved argument value.

    Returns
    -------
    bool
        ``True`` when the value is a path the cache key does not track.
    """
    # Most values name nothing on disk, which one stat settles.
    if _resolved_existing_path_text(value) is None:
        return False
    if (
        annotation is tmp_dir
        or is_untracked_annotation(annotation)
        or is_path_shaped_annotation(annotation)
    ):
        return False
    if isinstance(value, (file, folder, tmp_dir, untracked)):
        return False
    if is_content_trackable_path_value(annotation=annotation, value=value):
        return False
    return True


def is_untracked_directory_value(*, annotation: Any, value: Any) -> bool:
    """Return whether a value is an existing *directory* the cache key does not track.

    The narrowed #121 case (issue #307 phase 2): a path-like ``str`` naming a
    directory still contributes only its path string to a consumer's cache
    key, since directories are never auto-hashed (see
    :func:`is_content_trackable_path_value`). A same-named existing *file*
    no longer qualifies — it is content-hashed by default now, so warning
    about it would describe something that no longer happens.

    Parameters
    ----------
    annotation : Any
        The declared annotation of the parameter receiving ``value``.
    value : Any
        The resolved argument value.

    Returns
    -------
    bool
        ``True`` when the value is an existing directory the cache key
        tracks by path string only.
    """
    if not is_untracked_path_value(annotation=annotation, value=value):
        return False
    return os.path.isdir(str(value))


#: The tracking labels ``label_input_value`` returns, in the order a mixed
#: container's label is chosen from (see its docstring).
INPUT_TRACKING_LABELS = ("path", "output", "value", "version", "content", "untracked")

# Values each scalar annotation accepts. ``float`` takes any real number,
# ``str`` a path object and ``bool`` a NumPy bool (what a pandas comparison
# returns), the widenings a caller would expect; ``bool`` is excluded from the
# numbers below in ``_validate_scalar``.
_SCALAR_TYPES: dict[type, tuple[type, ...]] = {
    int: (numbers.Integral,),
    float: (numbers.Real,),
    bool: (bool, np.bool_),
    str: (str, os.PathLike),
}


def _combine_container_labels(labels: list[str]) -> str:
    """Return the one label that stands for a whole container's elements.

    The container is only as reliable as its least-tracked element, so the
    label chosen is the first of :data:`INPUT_TRACKING_LABELS` present among
    the elements — a path buried inside ``inputs=[a, b]`` is exactly the
    silent-staleness trap this label exists to surface, so it wins over a
    sibling element that is fully content-tracked.
    """
    present = set(labels)
    for label in INPUT_TRACKING_LABELS:
        if label in present:
            return label
    return "value"


def label_input_value(
    *,
    annotation: Any,
    value: Any,
    is_output: bool = False,
) -> str:
    """Return how :meth:`CacheStore.build_cache_key` tracks *value* in the cache key.

    One of ``"content"`` (file/folder bytes are hashed — including, since
    #307 phase 2, a plain ``str``/``Any``/``list[str]``/... value that names
    an existing regular file, see :func:`is_content_trackable_path_value`),
    ``"version"`` (a ``RemoteRef`` or fuse-streamed ref —
    tracked by its version id, or its ETag or listing from the store), ``"path"`` (a value that names an existing path
    but is not content-hashed — a directory, or a bare word colliding with a
    file name — tracked by its path *string* only), ``"output"`` (an ``Out[...]`` parameter — tracked by
    path string only, by design, since it names what the task is about to
    write), ``"value"`` (an ordinary scalar or object, tracked by its own
    repr/pickle digest), or ``"untracked"`` (``tmp_dir`` or ``untracked``,
    excluded from content tracking by explicit annotation).

    Mirrors :meth:`CacheStore._hash_value`'s dispatch order exactly — same
    branches, same order — so the label always describes what that method
    actually did, without hashing anything itself. It is metadata only: it
    is never folded into the cache key, so computing or storing it must
    never change one.

    A container (``list``, ``tuple``, or ``dict``) is labelled by combining
    its elements' labels; see :func:`_combine_container_labels` for the rule.

    Parameters
    ----------
    annotation : Any
        The parameter's declared annotation (or the container element's, on
        recursive calls).
    value : Any
        The resolved argument value.
    is_output : bool
        Whether this is an ``Out[...]`` parameter. Only meaningful at the
        top level: ``build_cache_key`` never passes it down into containers,
        so recursive calls omit it.

    Returns
    -------
    str
        One of ``"content"``, ``"version"``, ``"path"``, ``"value"``,
        ``"output"``, ``"untracked"``.
    """
    if annotation is tmp_dir or isinstance(value, tmp_dir):
        return "untracked"
    if is_untracked_annotation(annotation) or isinstance(value, untracked):
        return "untracked"

    annotation, admits_none = unwrap_optional_annotation(annotation)
    if value is None and admits_none:
        return "value"
    if is_output:
        return "output"
    if isinstance(value, RemoteRef):
        return "version"

    from ginkgo.remote.access.protocol import is_remote_input

    if is_remote_input(value):
        return "version"
    if isinstance(value, SecretRef):
        return "value"
    # A long list of numbers is labelled without a call per element.
    if holds_only_plain_scalars(value) and not annotation_includes(
        annotation=annotation, expected=tmp_dir
    ):
        return "value"
    # A nested container of plain data is labelled from its distinct strings,
    # with one existence check each rather than a call per element: under an
    # annotation binding nothing to a path, a string that does not read as a
    # path is labelled "path" exactly when it names something on disk.
    if (
        type(value) in (list, tuple, dict)
        and get_origin(annotation) is None
        and annotation not in (file, folder, tmp_dir)
        and not is_untracked_annotation(annotation)
    ):
        strings = plain_data_strings(value)
        if strings is not None and not any(looks_like_path_string(text) for text in strings):
            return "path" if any(os.path.exists(text) for text in strings if text) else "value"

    origin = get_origin(annotation)
    if origin in {list, tuple}:
        labels = [
            label_input_value(annotation=item_annotation, value=item)
            for item_annotation, item in pair_elements_with_annotations(
                annotation=annotation, value=value
            )
        ]
        return _combine_container_labels(labels) if labels else "value"

    if origin is dict:
        args = get_args(annotation)
        key_annotation, value_annotation = (args[0], args[1]) if len(args) == 2 else (Any, Any)
        labels = []
        for key, item in value.items():
            labels.append(label_input_value(annotation=key_annotation, value=key))
            labels.append(label_input_value(annotation=value_annotation, value=item))
        return _combine_container_labels(labels) if labels else "value"

    if isinstance(value, (list, tuple)):
        labels = [label_input_value(annotation=annotation, value=item) for item in value]
        return _combine_container_labels(labels) if labels else "value"

    if annotation_includes(annotation=annotation, expected=file) or isinstance(value, file):
        return "content"
    if annotation_includes(annotation=annotation, expected=folder) or isinstance(value, folder):
        return "content"

    if isinstance(value, dict):
        labels = []
        for key, item in value.items():
            labels.append(label_input_value(annotation=Any, value=key))
            labels.append(label_input_value(annotation=Any, value=item))
        return _combine_container_labels(labels) if labels else "value"

    if value is None or isinstance(value, (bool, int, float, str)):
        if is_content_trackable_path_value(annotation=annotation, value=value):
            return "content"
        if is_untracked_path_value(annotation=annotation, value=value):
            return "path"
        return "value"

    return "value"


def _reject_list_for_single_value(*, annotation: Any, label: str) -> None:
    """Raise ``TypeError`` if *annotation* declares one scalar or path, given a list.

    The caller has already found the value to be a list, tuple or fan-out.
    """
    annotation = unwrap_optional_annotation(annotation)[0]
    if annotation not in _SCALAR_TYPES and annotation not in (file, folder):
        return
    raise TypeError(
        f"{label} is annotated {annotation.__name__!r} but was given a list. "
        "To run the task once per element, fan out with "
        "`task(...).map(name=[...])`; to pass the whole list, annotate it "
        f"`list[{annotation.__name__}]`."
    )


def _is_exact_scalar(*, annotation: Any, value: Any) -> bool:
    """Return whether *value* is exactly the scalar type *annotation* names.

    Settles each element of a long ``list[int]`` with a type check, where the
    general check costs an ABC ``isinstance`` and a walk for secrets.
    """
    if type(value) is annotation:
        return annotation in _SCALAR_TYPES
    return annotation is float and type(value) is int


def _validate_scalar(*, annotation: type, value: Any, label: str) -> None:
    """Raise ``TypeError`` when *value* does not match a scalar annotation.

    A secret or remote reference stands in for a value resolved later, so it
    is not checked.
    """
    if _is_exact_scalar(annotation=annotation, value=value):
        return
    if collect_secret_refs(value) or is_remote_path_value(value):
        return
    accepted = _SCALAR_TYPES[annotation]
    if isinstance(value, accepted) and not (isinstance(value, bool) and annotation is not bool):
        return
    raise TypeError(
        f"{label} is annotated {annotation.__name__!r} but was given "
        f"{type(value).__name__} {value!r}."
    )


def is_remote_path_value(value: Any) -> bool:
    """Return whether a value is a remote reference or supported remote URI.

    Also accepts remote-input marker dicts produced by
    :func:`ginkgo.remote.access.protocol.encode_remote_input` — those stand
    in for a ``file`` / ``folder`` value from the driver's perspective
    and are resolved to a local path on the worker.
    """
    if isinstance(value, RemoteRef):
        return True
    if isinstance(value, str) and is_remote_uri(value):
        return True
    from ginkgo.remote.access.protocol import is_remote_input

    return is_remote_input(value)


def declared_output_paths(
    *,
    task_def: TaskDef,
    resolved_args: dict[str, Any],
) -> list[tuple[str, str, str]]:
    """Flatten every ``Out[...]`` parameter's value into path entries.

    Used both to check outputs were actually written after execution, and to
    treat a cache hit whose declared outputs are missing on disk as a miss.

    Parameters
    ----------
    task_def : TaskDef
        The task definition, whose ``output_params`` names which parameters
        are declared ``Out[...]``.
    resolved_args : dict[str, Any]
        Resolved argument values for the task call.

    Returns
    -------
    list[tuple[str, str, str]]
        One ``(parameter_name, path, kind)`` tuple per declared output path,
        ``kind`` being ``"file"`` or ``"folder"``. An absent optional output
        (``None``) contributes nothing.
    """
    entries: list[tuple[str, str, str]] = []
    for name in sorted(task_def.output_params):
        if name not in resolved_args:
            continue
        annotation = task_def.type_hints.get(name)
        _collect_output_paths(
            annotation=annotation,
            value=resolved_args[name],
            name=name,
            entries=entries,
        )
    return entries


def declared_output_paths_in_order(
    *,
    task_def: TaskDef,
    resolved_args: dict[str, Any],
) -> list[str]:
    """Flatten every ``Out[...]`` parameter's path(s), in declaration order.

    Unlike :func:`declared_output_paths` (sorted by parameter name, and kept
    alongside the parameter and kind for existence checks), this is used
    where the *order* must line up with :attr:`TaskDef.effective_return_annotation`
    — filling in a directive's omitted ``output=`` and, for an *explicit*
    return annotation, positionally matching a flat ``output=`` against it.
    An absent optional output (``None``) contributes nothing.

    Parameters
    ----------
    task_def : TaskDef
        The task definition.
    resolved_args : dict[str, Any]
        Resolved argument values for the task call.

    Returns
    -------
    list[str]
        Every declared output path, in parameter declaration order (and, for
        a parameter whose value is itself a list/tuple, in that order too).
    """
    paths: list[str] = []
    for name in task_def.output_params_in_order:
        if name not in resolved_args:
            continue
        entries: list[tuple[str, str, str]] = []
        _collect_output_paths(
            annotation=task_def.type_hints.get(name),
            value=resolved_args[name],
            name=name,
            entries=entries,
        )
        paths.extend(path for _, path, _ in entries)
    return paths


def _collect_output_paths(
    *,
    annotation: Any,
    value: Any,
    name: str,
    entries: list[tuple[str, str, str]],
) -> None:
    """Recursively flatten one output parameter's value into path entries."""
    annotation, _ = unwrap_optional_annotation(annotation)
    if value is None:
        return

    origin = get_origin(annotation)
    if origin in {list, tuple}:
        for item_annotation, item in pair_elements_with_annotations(
            annotation=annotation, value=value
        ):
            _collect_output_paths(
                annotation=item_annotation, value=item, name=name, entries=entries
            )
        return

    if isinstance(value, list | tuple):
        for item in value:
            _collect_output_paths(annotation=annotation, value=item, name=name, entries=entries)
        return

    kind = "file" if annotation_includes(annotation=annotation, expected=file) else "folder"
    entries.append((name, str(value), kind))


def output_path_matches_kind(*, path: str, kind: str) -> bool:
    """Return whether a declared output path exists with its declared kind."""
    path_obj = Path(path)
    if kind == "file":
        return path_obj.is_file()
    return path_obj.exists() and path_obj.is_dir()


def contains_dynamic_expression(value: Any) -> bool:
    """Return whether a nested value contains unresolved expressions."""
    if isinstance(value, (Expr, ExprList, OutputIndex, OutputName)):
        return True
    if isinstance(value, list | tuple):
        return any(contains_dynamic_expression(item) for item in value)
    if isinstance(value, dict):
        return any(
            contains_dynamic_expression(key) or contains_dynamic_expression(item)
            for key, item in value.items()
        )
    return False


class DeclaredOutputNotWrittenError(GinkgoError, FileNotFoundError):
    """Raised when a task finished without writing one of its ``Out[...]`` paths.

    A ``FileNotFoundError`` for callers that already catch one, but its own
    type so failure classification reports it as an output failure rather
    than a missing input.
    """

    failure_kind: ClassVar[FailureKind] = "output_validation_error"


@dataclass(kw_only=True)
class TaskValidator:
    """Validate task definitions, inputs, and return values.

    Parameters
    ----------
    backend : ExecutionEnvironment | None
        Execution environment used to validate declared task environments.
    secret_resolver : SecretResolver | None
        Resolver used to verify declared secret references resolve.

    Attributes
    ----------
    env_warnings : list[Exception]
        What env validation found that fails a task only if it has to run (a
        stopped container daemon), for the caller to report as warnings.
    """

    backend: ExecutionEnvironment | None = None
    secret_resolver: SecretResolver | None = None
    env_warnings: list[Exception] = field(default_factory=list, init=False)
    # Functions already found importable; a fan-out validates one per call.
    _importable: set[Any] = field(default_factory=set, init=False, repr=False)

    # Static graph validation -------------------------------------------------

    def validate_declared_envs(
        self, *, nodes: Iterable[Any], placement: Placement | None = None
    ) -> None:
        """Raise before any work starts if a declared env cannot be resolved.

        Only a kind whose spec ``allows_env`` may declare one. A task that
        *placement* runs in its image remotely needs nothing of the driver's
        own container runtime, so its env is left to its executor.
        """
        node_list = list(nodes)
        for node in node_list:
            if node.task_def.env is not None and not task_kind(node.task_def).allows_env:
                raise EnvNotAllowedError(task_def=node.task_def)

        if self.backend is None:
            return

        env_names: set[str] = {
            node.task_def.env
            for node in node_list
            if node.task_def.env is not None
            and not (
                placement is not None and placement.runs_in_remote_image(task_def=node.task_def)
            )
        }
        if env_names:
            self.env_warnings = self.backend.validate_envs(env_names=env_names)

    def validate_declared_secrets(self, *, nodes: Iterable[Any]) -> None:
        """Raise if any statically declared secrets are missing."""
        if self.secret_resolver is None:
            return

        missing: list[SecretRef] = []
        seen: set[SecretRef] = set()
        for node in nodes:
            for ref in collect_secret_refs(node.expr.args):
                if ref in seen:
                    continue
                seen.add(ref)
                try:
                    self.secret_resolver.resolve(ref=ref)
                except BaseException:
                    missing.append(ref)

        if missing:
            rendered = ", ".join(f"{ref.backend}:{ref.name}" for ref in sorted(missing, key=str))
            raise RuntimeError(f"Missing secrets: {rendered}")

    # Per-node contract validation -------------------------------------------

    def validate_task_contract(
        self,
        *,
        task_def: TaskDef,
        execution_args: dict[str, Any],
    ) -> None:
        """Validate that a task can run safely under its declared contract."""
        self.validate_task_preconditions(task_def=task_def, resolved_args=execution_args)

    def validate_task_preconditions(
        self,
        *,
        task_def: TaskDef,
        resolved_args: dict[str, Any],
    ) -> None:
        """Validate top-level importability and serializable input types."""
        self.validate_task_importable(task_def=task_def)
        for name, value in resolved_args.items():
            if task_def.type_hints.get(name) is tmp_dir:
                continue
            self.validate_process_safe_value(
                value=value,
                label=f"{task_def.base_name}.{name}",
            )

    def validate_static_inputs(
        self, *, node: Any, produced_paths: frozenset[str] | set[str] = frozenset()
    ) -> None:
        """Validate literal-only task inputs during dry-run mode.

        Parameters
        ----------
        produced_paths : frozenset[str] | set[str]
            Every ``Out[...]`` path declared anywhere in this dry-run's graph
            (normalised the same way edge inference does). A ``file``/
            ``folder`` input that does not exist yet is normally rejected
            here, but not when its path is one of these — a real run would
            produce it first, since an edge was inferred for it (#280).
        """
        self.validate_command_paths(task_def=node.task_def, args=node.expr.args)
        for name, parameter in node.task_def.signature.parameters.items():
            annotation = node.task_def.type_hints.get(name, parameter.annotation)
            if annotation is tmp_dir or name not in node.expr.args:
                continue
            value = node.expr.args[name]
            # A fan-out result is dynamic, so it is checked here, before the
            # skip below, when it lands on a parameter declared to hold one value.
            if isinstance(value, ExprList | list | tuple):
                _reject_list_for_single_value(
                    annotation=annotation, label=f"{node.task_def.base_name}.{name}"
                )
            if contains_dynamic_expression(value):
                continue
            if collect_secret_refs(value):
                continue
            if name in node.task_def.output_params:
                self.validate_output_argument(
                    annotation=annotation,
                    value=value,
                    label=f"{node.task_def.base_name}.{name}",
                )
                continue
            self.validate_annotated_value(
                annotation=annotation,
                value=value,
                label=f"{node.task_def.base_name}.{name}",
                execution_mode=task_kind(node.task_def).execution_mode,
                produced_paths=produced_paths,
                is_input=True,
            )

    def validate_command_paths(self, *, task_def: TaskDef, args: dict[str, Any]) -> None:
        """Reject a path with a space in a task whose body writes its command.

        A ``shell(cmd=...)`` command is a string the shell splits on
        whitespace, and ginkgo cannot quote the paths a body formats into
        it, so a ``file``, ``folder`` or ``Out[...]`` path containing a space
        would reach the command as two words. Other kinds receive their
        paths as Python values or as arguments ginkgo quotes itself, and may
        use any path.

        Parameters
        ----------
        task_def : TaskDef
            The task whose kind decides whether the rule applies.
        args : dict[str, Any]
            The task's arguments; a value not resolved yet is skipped.

        Raises
        ------
        ValueError
            If the kind builds its own command and a path contains a space.
        """
        if not task_kind(task_def).user_built_command:
            return
        for name, value in args.items():
            annotation = task_def.type_hints.get(name)
            if name not in task_def.output_params and not is_path_shaped_annotation(annotation):
                continue
            # A remote input's path exists only once a worker has fetched it.
            if (
                contains_dynamic_expression(value)
                or collect_secret_refs(value)
                or is_remote_path_value(value)
            ):
                continue
            entries: list[tuple[str, str, str]] = []
            _collect_output_paths(annotation=annotation, value=value, name=name, entries=entries)
            for _name, path, _kind in entries:
                if " " in path:
                    raise ValueError(
                        f"{task_def.base_name}.{name} must not contain spaces: {path!r}. "
                        f"A {task_def.kind} task's command is a string the shell splits "
                        "on whitespace; rename the path, or use a python or script task."
                    )

    def validate_task_importable(self, *, task_def: TaskDef) -> None:
        """Require Python tasks to be plain top-level importable functions."""
        # Imported lazily to avoid a hard cycle with the module loader.
        from ginkgo.runtime.module_loader import load_module, resolve_module_file

        fn = task_def.fn
        if fn in self._importable:
            return
        if fn.__qualname__ != fn.__name__:
            raise TypeError(
                f"{task_def.base_name} is not a top-level function. "
                "Define tasks at module scope for process execution."
            )

        if fn.__closure__:
            raise TypeError(
                f"{task_def.base_name} closes over local state. "
                "Pass required values as task arguments instead."
            )

        module = load_module(fn.__module__, module_file=resolve_module_file(fn.__module__))
        imported = getattr(module, fn.__name__, None)
        if imported is not fn and getattr(imported, "fn", None) is not fn:
            raise TypeError(
                f"{task_def.base_name} is not importable by module path. "
                "Define tasks as plain module-level functions."
            )
        self._importable.add(fn)

    def validate_process_safe_value(self, *, value: Any, label: str) -> None:
        """Reject values that are not supported across process and cache boundaries."""
        if isinstance(value, (Expr, ExprList, ExecutionDirective, SecretRef)):
            return
        if plain_data_strings(value) is not None:
            return
        if collect_secret_refs(value):
            return
        try:
            ensure_serializable(value, label=label)
        except CodecError as exc:
            raise TypeError(str(exc)) from exc

    def validate_inputs(
        self,
        *,
        task_def: TaskDef,
        resolved_args: dict[str, Any],
    ) -> None:
        """Validate resolved task inputs against Ginkgo path types."""
        self.validate_command_paths(task_def=task_def, args=resolved_args)
        for name, parameter in task_def.signature.parameters.items():
            annotation = task_def.type_hints.get(name, parameter.annotation)
            if annotation is tmp_dir or name not in resolved_args:
                continue
            if name in task_def.output_params:
                self.validate_output_argument(
                    annotation=annotation,
                    value=resolved_args[name],
                    label=f"{task_def.base_name}.{name}",
                )
                continue
            if isinstance(resolved_args[name], list | tuple):
                _reject_list_for_single_value(
                    annotation=annotation, label=f"{task_def.name}.{name}"
                )
            self.validate_annotated_value(
                annotation=annotation,
                value=resolved_args[name],
                label=f"{task_def.base_name}.{name}",
                execution_mode=task_kind(task_def).execution_mode,
                is_input=True,
            )

    def validate_output_argument(
        self,
        *,
        annotation: Any,
        value: Any,
        label: str,
    ) -> None:
        """Validate an ``Out[...]`` argument before execution.

        Unlike a read (``file``/``folder``), an output need not already
        exist. It must be a local path-like value — not a remote reference,
        since remote output paths are out of scope —
        and if something already exists at the path, it must be the right
        kind: an ``Out[file]`` pointing at an existing directory is an error,
        and vice versa.
        """
        annotation, admits_none = unwrap_optional_annotation(annotation)
        if value is None:
            if admits_none:
                return
            raise TypeError(
                f"{label} is None but its `Out[...]` annotation does not admit "
                "None. Annotate it `Out[file | None]` when the output is "
                "declared `optional(...)`."
            )

        origin = get_origin(annotation)
        if origin in {list, tuple}:
            paired = pair_elements_with_annotations(annotation=annotation, value=value)
            for index, (item_annotation, item) in enumerate(paired):
                self.validate_output_argument(
                    annotation=item_annotation,
                    value=item,
                    label=f"{label}[{index}]",
                )
            return

        if isinstance(value, list | tuple):
            for index, item in enumerate(value):
                self.validate_output_argument(
                    annotation=annotation,
                    value=item,
                    label=f"{label}[{index}]",
                )
            return

        if is_remote_path_value(value):
            raise TypeError(
                f"{label} is declared `Out[...]` but received a remote path. "
                "Remote output paths are out of scope for `Out[...]`; pass a "
                "local path."
            )
        if not is_path_like(value):
            received = f"{type(value).__module__}.{type(value).__name__}"
            raise TypeError(
                f"{label} is declared `Out[...]` but received a {received}, not a path-like value."
            )

        path_str = str(value)
        is_file_kind = annotation_includes(annotation=annotation, expected=file)
        path_obj = Path(path_str)
        if not path_obj.exists():
            return
        if is_file_kind and not path_obj.is_file():
            raise TypeError(
                f"{label} is declared `Out[file]` but {path_str!r} already exists "
                "and is a directory."
            )
        if not is_file_kind and not path_obj.is_dir():
            raise TypeError(
                f"{label} is declared `Out[folder]` but {path_str!r} already exists and is a file."
            )

    def validate_declared_outputs_written(
        self,
        *,
        task_def: TaskDef,
        resolved_args: dict[str, Any],
    ) -> None:
        """Fail a task whose declared ``Out[...]`` paths were not written.

        Runs after a task body has completed successfully (or, for
        shell/script/notebook tasks, after the directive's command has
        actually run), naming the task, parameter and path so the failure is
        legible.
        """
        for name, path, kind in declared_output_paths(
            task_def=task_def, resolved_args=resolved_args
        ):
            if output_path_matches_kind(path=path, kind=kind):
                continue
            # Something of the other kind at the path is a different mistake
            # from nothing at all: the task wrote, just not what it declared.
            found = Path(path)
            written = "a directory" if found.is_dir() else "a file" if found.exists() else None
            if written is None:
                detail = "was not written."
            else:
                detail = f"is {written}; `Out[{kind}]` needs " + (
                    "a regular file there." if kind == "file" else "a directory there."
                )
            raise DeclaredOutputNotWrittenError(
                f"{task_def.base_name}.{name} is declared `Out[{kind}]` but {path!r} {detail}"
            )

    def validate_return_value(self, *, task_def: TaskDef, value: Any) -> None:
        """Validate a task return value against its path or scalar annotation."""
        annotation = task_def.effective_return_annotation
        inner, admits_none = unwrap_optional_annotation(annotation)
        if (
            value is None
            and task_kind(task_def).directive is None
            and not admits_none
            and is_path_shaped_annotation(inner)
        ):
            # A Python task whose body has no return statement: `optional(...)`
            # belongs to driver kinds, so the generic advice below would mislead.
            outputs = task_def.output_params_in_order
            fix = (
                f"Return the output it wrote (`return {outputs[0]}`), or drop the return "
                "annotation so the task returns its Out[...] parameters itself."
                if outputs
                else "Return the path it wrote, or annotate the return `... | None` if "
                "returning nothing is expected."
            )
            raise TypeError(
                f"{task_def.base_name} returned None, but its return annotation does not "
                f"admit None. {fix}"
            )
        self.validate_annotated_value(
            annotation=annotation,
            value=value,
            label=f"{task_def.base_name}.return",
            execution_mode=task_kind(task_def).execution_mode,
        )

    def validate_annotated_value(
        self,
        *,
        annotation: Any,
        value: Any,
        label: str,
        execution_mode: str | None = None,
        produced_paths: frozenset[str] | set[str] = frozenset(),
        is_input: bool = False,
    ) -> None:
        """Validate a value for direct and container-wrapped Ginkgo types.

        ``execution_mode`` is the consuming task kind's ``execution_mode``,
        carried through so a kind/path mismatch can offer the remedies that
        work for that kind of task. ``produced_paths`` is forwarded to the
        existence check only (see :meth:`validate_static_inputs`); real
        execution never passes it, since by dispatch time the producer has
        actually run and the path either exists or the task fails honestly.
        ``is_input`` marks a task argument rather than a return value, so a
        missing path can suggest ``Out[...]`` for a path the task writes.
        """
        if annotation in {None, Any}:
            return

        annotation, admits_none = unwrap_optional_annotation(annotation)
        if value is None:
            # Only path-shaped annotations reject None. Other annotations have
            # never validated None — CLI probes such as `doctor` and
            # `inspect workflow` pass it as a placeholder for an unsupplied
            # parameter — and tightening that is not this change's business.
            if admits_none or not (is_path_shaped_annotation(annotation) or annotation is tmp_dir):
                return
            raise TypeError(
                f"{label} is None but its annotation does not admit None. "
                "Annotate it `file | None` when the output is declared "
                "`optional(...)`."
            )

        origin = get_origin(annotation)
        if origin in {list, tuple}:
            paired = pair_elements_with_annotations(annotation=annotation, value=value)
            for index, (item_annotation, item) in enumerate(paired):
                if _is_exact_scalar(annotation=item_annotation, value=item):
                    continue
                self.validate_annotated_value(
                    annotation=item_annotation,
                    value=item,
                    label=f"{label}[{index}]",
                    execution_mode=execution_mode,
                    produced_paths=produced_paths,
                    is_input=is_input,
                )
            return

        if annotation in _SCALAR_TYPES and isinstance(value, list | tuple):
            _reject_list_for_single_value(annotation=annotation, label=label)

        if isinstance(value, list | tuple):
            # Each element is checked against this same annotation, which
            # only checks a leaf when it is a path, scratch or scalar type:
            # under any other, a long list has nothing to check.
            if not (
                annotation in {file, folder, tmp_dir}
                or annotation in _SCALAR_TYPES
                or is_path_annotation(annotation)
            ):
                return
            for index, item in enumerate(value):
                self.validate_annotated_value(
                    annotation=annotation,
                    value=item,
                    label=f"{label}[{index}]",
                    execution_mode=execution_mode,
                    produced_paths=produced_paths,
                    is_input=is_input,
                )
            return

        if annotation is file:
            if is_remote_path_value(value):
                return
            require_path_value(
                value=value,
                annotation_label="file",
                label=label,
                execution_mode=execution_mode,
            )
            if _normalized(value) not in produced_paths:
                self._validate_path(path=value, label=label, kind="file", is_input=is_input)
            return

        if annotation is folder:
            if is_remote_path_value(value):
                return
            require_path_value(
                value=value,
                annotation_label="folder",
                label=label,
                execution_mode=execution_mode,
            )
            if _normalized(value) not in produced_paths:
                self._validate_path(path=value, label=label, kind="folder", is_input=is_input)
            return

        if annotation is tmp_dir:
            self._validate_tmp_dir_path(path=value, label=label)
            return

        if annotation in _SCALAR_TYPES:
            _validate_scalar(annotation=annotation, value=value, label=label)
            return

        if is_path_annotation(annotation):
            if not Path(value).exists():
                raise FileNotFoundError(f"{label} must exist: {str(value)!r}")

    def _validate_path(
        self, *, path: Any, label: str, kind: Literal["file", "folder"], is_input: bool
    ) -> None:
        """Validate a concrete file or folder path argument or return value.

        A missing input may be one the task means to write, which ``file``
        and ``folder`` cannot express, so the error then names ``Out[...]``.
        """
        path_str = str(path)
        path_obj = Path(path_str)
        if path_obj.is_file() if kind == "file" else path_obj.is_dir():
            return
        noun = "a file" if kind == "file" else "a directory"
        message = f"{label} must exist and be {noun}: {path_str!r}"
        if is_input:
            message += (
                f". If the task writes this path, annotate the parameter `Out[{kind}]`; "
                f"`{kind}` declares a path the task reads."
            )
        raise FileNotFoundError(message)

    def _validate_tmp_dir_path(self, *, path: Any, label: str) -> None:
        """Validate an auto-created scratch directory."""
        path_obj = Path(str(path))
        if not path_obj.exists() or not path_obj.is_dir():
            raise FileNotFoundError(f"{label} tmp_dir does not exist: {str(path)!r}")

    # Coercion ----------------------------------------------------------------

    def coerce_return_value(self, *, task_def: TaskDef, value: Any) -> Any:
        """Coerce string returns into the declared Ginkgo path marker type."""
        annotation = task_def.effective_return_annotation
        return self.coerce_annotated_value(annotation=annotation, value=value)

    def coerce_annotated_value(self, *, annotation: Any, value: Any) -> Any:
        """Coerce values recursively for direct and container-wrapped path types.

        A rewritten ``list`` or ``tuple`` keeps its own type, so a
        ``namedtuple`` is not turned into the builtin the codec would not.
        """
        if annotation in {None, Any} or type(value) in PLAIN_SCALAR_TYPES:
            return value

        # An absent optional output stays None; a present one coerces against
        # the inner annotation so it becomes a `file` the cache can store.
        annotation, _ = unwrap_optional_annotation(annotation)
        if value is None:
            return None

        origin = get_origin(annotation)
        if origin in {list, tuple} and isinstance(value, (list, tuple)):
            return rebuild_sequence(
                like=value,
                items=(
                    self.coerce_annotated_value(annotation=item_annotation, value=item)
                    for item_annotation, item in pair_elements_with_annotations(
                        annotation=annotation, value=value
                    )
                ),
            )

        if isinstance(value, (list, tuple)):
            return rebuild_sequence(
                like=value,
                items=(
                    self.coerce_annotated_value(annotation=annotation, value=item)
                    for item in value
                ),
            )

        if annotation in {file, folder, tmp_dir} and isinstance(value, str):
            return annotation(value)

        if is_path_annotation(annotation) and isinstance(value, str):
            return Path(value)

        return value
