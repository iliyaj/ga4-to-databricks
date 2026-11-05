"""Schema drift classification for Bronze, against the contract or the previous schema.

New keys inside ``event_params`` are data-level drift and never force an event-table column.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass

from . import bronze_contract

BASELINE_CONTRACT = "contract"
BASELINE_PREVIOUS_RUN = "previous_run"

CLASS_ADDITIVE = "additive_field"
CLASS_MISSING = "missing_field"
CLASS_REMOVED = "removed_field"
CLASS_RENAMED = "renamed_field"
CLASS_TYPE_CHANGE = "type_change"
CLASS_PARAMETER_SET = "parameter_set_change"
CLASS_SCHEMA_VERSION = "schema_version"

RESULT_COMPATIBLE = "compatible"
RESULT_INCOMPATIBLE = "incompatible"
RESULT_NON_STRUCTURAL = "non_structural"

UNKNOWN_TYPE = "*"
MIXED_TYPE = "mixed"
ARRAY_ELEMENT = "[]"


@dataclass(frozen=True)
class Finding:
    field_path: str
    compatibility_class: str
    compatibility_result: str
    observed_type: str | None
    baseline_type: str | None
    detail: str


@dataclass(frozen=True)
class Comparison:
    baseline_kind: str
    contract_version: int
    baseline_fingerprint: str | None
    observed_fingerprint: str | None
    findings: tuple[Finding, ...]

    @property
    def compatible(self) -> bool:
        return all(finding.compatibility_result != RESULT_INCOMPATIBLE for finding in self.findings)

    def summary(self) -> str:
        if not self.findings:
            return "no schema drift"
        incompatible = [f for f in self.findings if f.compatibility_result == RESULT_INCOMPATIBLE]
        if incompatible:
            paths = ", ".join(f.field_path for f in incompatible)
            return f"INCOMPATIBLE schema drift ({len(incompatible)} finding(s)): {paths}"
        return f"compatible schema drift ({len(self.findings)} finding(s))"


def _split_top_level(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    current: list[str] = []
    for character in text:
        if character in "<":
            depth += 1
        elif character in ">":
            depth -= 1
        if character == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(character)
    if current:
        parts.append("".join(current))
    return [part for part in parts if part]


def _struct_members(struct_type: str) -> dict[str, str]:
    body = struct_type[len("struct<"):-1]
    members: dict[str, str] = {}
    for part in _split_top_level(body):
        name, _, type_text = part.partition(":")
        members[name] = type_text
    return members


def flatten_type(path: str, type_text: str, out: dict[str, str]) -> None:
    out[path] = type_text
    if type_text.startswith("struct<"):
        for name, member_type in _struct_members(type_text).items():
            flatten_type(f"{path}.{name}", member_type, out)
    elif type_text.startswith("array<"):
        flatten_type(f"{path}{ARRAY_ELEMENT}", type_text[len("array<"):-1], out)


def tree_from_fields(fields: Mapping[str, str]) -> dict[str, str]:
    tree: dict[str, str] = {}
    for name, type_text in fields.items():
        flatten_type(name, type_text, tree)
    return tree


def fingerprint_fields(fields: Mapping[str, str]) -> str:
    pairs = sorted(f"{name}:{type_text}" for name, type_text in fields.items())
    return hashlib.sha256(",".join(pairs).encode("utf-8")).hexdigest()


def _scalar_type(value: object) -> str | None:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    return None


def _merge_type(tree: dict[str, str], path: str, type_text: str) -> None:
    existing = tree.get(path)
    if existing is None:
        tree[path] = type_text
    elif type_text == UNKNOWN_TYPE or existing == type_text:
        return
    elif existing == UNKNOWN_TYPE:
        tree[path] = type_text
    else:
        tree[path] = MIXED_TYPE


def tree_from_rows(rows: list[dict]) -> dict[str, str]:
    """Infer a flattened schema tree from JSON-style rows.

    A field seen only as null is unknown; only an absent key counts as missing.
    """
    tree: dict[str, str] = {}

    def walk(value: object, path: str) -> None:
        if isinstance(value, dict):
            _merge_type(tree, path, UNKNOWN_TYPE)
            for key, child in value.items():
                walk(child, f"{path}.{key}")
        elif isinstance(value, list):
            _merge_type(tree, path, UNKNOWN_TYPE)
            for item in value:
                walk(item, f"{path}{ARRAY_ELEMENT}")
        else:
            scalar = _scalar_type(value)
            _merge_type(tree, path, scalar if scalar else UNKNOWN_TYPE)

    for row in rows:
        for key, value in row.items():
            walk(value, key)
    return tree


def param_keys_from_rows(rows: list[dict]) -> set[str]:
    keys: set[str] = set()
    for row in rows:
        for entry in row.get("event_params") or []:
            key = entry.get("key")
            if key:
                keys.add(str(key))
    return keys


def _types_conflict(observed: str | None, baseline: str | None) -> bool:
    if observed is None or baseline is None:
        return False
    if observed == UNKNOWN_TYPE or baseline == UNKNOWN_TYPE:
        return False
    if observed == MIXED_TYPE:
        return True
    return observed != baseline


def _parent(path: str) -> str:
    return path.rsplit(".", 1)[0] if "." in path else ""


def _is_internal(path: str, tree: Mapping[str, str]) -> bool:
    """True when the path is a container whose children are compared separately."""
    return any(
        other != path and other.startswith((f"{path}.", f"{path}["))
        for other in tree
    )


def _is_container(type_text: str) -> bool:
    return type_text.startswith(("struct<", "array<"))


def _is_covered(path: str, roots: set[str]) -> bool:
    return any(
        root != path and path.startswith((f"{root}.", f"{root}["))
        for root in roots
    )


def _structural_findings(
    baseline_kind: str,
    baseline_tree: Mapping[str, str],
    observed_tree: Mapping[str, str],
    required_fields: frozenset[str],
) -> list[Finding]:
    findings: list[Finding] = []

    collapse_roots: set[str] = set()
    for path in sorted(set(baseline_tree) & set(observed_tree)):
        internal_baseline = _is_internal(path, baseline_tree)
        internal_observed = _is_internal(path, observed_tree)
        if internal_baseline and internal_observed:
            # Null-only containers match anything; a scalar where children exist stays reportable.
            observed_type = observed_tree[path]
            baseline_type = baseline_tree[path]
            if UNKNOWN_TYPE in (observed_type, baseline_type):
                continue
            if _is_container(observed_type) and _is_container(baseline_type):
                continue
        if _types_conflict(observed_tree[path], baseline_tree[path]):
            collapse_roots.add(path)
            findings.append(
                Finding(
                    field_path=path,
                    compatibility_class=CLASS_TYPE_CHANGE,
                    compatibility_result=RESULT_INCOMPATIBLE,
                    observed_type=observed_tree[path],
                    baseline_type=baseline_tree[path],
                    detail=(
                        f"type changed from {baseline_tree[path]} to {observed_tree[path]};"
                        " ingestion is blocked until the Bronze contract is reviewed"
                    ),
                )
            )

    added_paths = [
        path
        for path in observed_tree
        if path not in baseline_tree and not _is_covered(path, collapse_roots)
    ]
    for path in sorted(added_paths):
        if _is_internal(path, observed_tree):
            continue
        findings.append(
            Finding(
                field_path=path,
                compatibility_class=CLASS_ADDITIVE,
                compatibility_result=RESULT_COMPATIBLE,
                observed_type=observed_tree[path],
                baseline_type=None,
                detail="new field; retained as-is, no wide-table migration needed",
            )
        )

    reported_roots: set[str] = set()
    for path in sorted(baseline_tree):
        if path in observed_tree or _is_covered(path, collapse_roots | reported_roots):
            continue
        baseline_type = baseline_tree[path]
        required = path in required_fields
        if baseline_kind == BASELINE_CONTRACT:
            if required:
                findings.append(
                    Finding(
                        field_path=path,
                        compatibility_class=CLASS_MISSING,
                        compatibility_result=RESULT_INCOMPATIBLE,
                        observed_type=None,
                        baseline_type=baseline_type,
                        detail=(
                            "required field is absent; ingestion is blocked until the contract"
                            " is reviewed"
                        ),
                    )
                )
            else:
                findings.append(
                    Finding(
                        field_path=path,
                        compatibility_class=CLASS_MISSING,
                        compatibility_result=RESULT_COMPATIBLE,
                        observed_type=None,
                        baseline_type=baseline_type,
                        detail=(
                            "field absent from an older export shape; stored as null with a"
                            " diagnostics flag"
                        ),
                    )
                )
        else:
            candidates = sorted(p for p in added_paths if _parent(p) == _parent(path))
            renamed = bool(candidates)
            findings.append(
                Finding(
                    field_path=path,
                    compatibility_class=CLASS_RENAMED if renamed else CLASS_REMOVED,
                    compatibility_result=RESULT_INCOMPATIBLE,
                    observed_type=None,
                    baseline_type=baseline_type,
                    detail=(
                        (
                            f"field disappeared while {', '.join(candidates)} appeared under the"
                            " same parent; possible rename, operator review required"
                        )
                        if renamed
                        else "field disappeared since the previous schema; operator review required"
                    ),
                )
            )
        if _is_internal(path, baseline_tree):
            reported_roots.add(path)
    return findings


def _parameter_findings(
    known_params: frozenset[str],
    observed_params: set[str],
    baseline_params: set[str] | None,
) -> list[Finding]:
    findings: list[Finding] = []
    for name in sorted(observed_params - known_params):
        findings.append(
            Finding(
                field_path=f"event_params.{name}",
                compatibility_class=CLASS_PARAMETER_SET,
                compatibility_result=RESULT_NON_STRUCTURAL,
                observed_type=name,
                baseline_type=None,
                detail="new parameter name; stays inside event_params, no column is added for it",
            )
        )
    if baseline_params is not None:
        for name in sorted(baseline_params - observed_params):
            findings.append(
                Finding(
                    field_path=f"event_params.{name}",
                    compatibility_class=CLASS_PARAMETER_SET,
                    compatibility_result=RESULT_NON_STRUCTURAL,
                    observed_type=None,
                    baseline_type=name,
                    detail="parameter no longer observed; stays inside event_params, no column is removed",
                )
            )
    return findings


def _comparison(
    baseline_kind: str,
    baseline_tree: Mapping[str, str],
    observed_tree: Mapping[str, str],
    baseline_params: set[str] | None,
    observed_params: set[str],
    baseline_fingerprint: str | None,
    observed_fingerprint: str | None,
) -> Comparison:
    required = bronze_contract.REQUIRED_FIELDS
    known_params = bronze_contract.KNOWN_PARAM_KEYS
    structural = _structural_findings(baseline_kind, baseline_tree, observed_tree, required)
    parameter = _parameter_findings(known_params, observed_params, baseline_params)
    return Comparison(
        baseline_kind=baseline_kind,
        contract_version=bronze_contract.CONTRACT_VERSION,
        baseline_fingerprint=baseline_fingerprint,
        observed_fingerprint=observed_fingerprint,
        findings=tuple(structural + parameter),
    )


def compare_to_contract(
    observed_tree: Mapping[str, str],
    observed_params: set[str],
    observed_fingerprint: str | None = None,
    contract_fields: Mapping[str, str] | None = None,
) -> Comparison:
    fields = (
        dict(contract_fields)
        if contract_fields is not None
        else dict(bronze_contract.BRONZE_GA4_EVENTS)
    )
    return _comparison(
        BASELINE_CONTRACT,
        tree_from_fields(fields),
        observed_tree,
        None,
        observed_params,
        fingerprint_fields(fields),
        observed_fingerprint,
    )


def compare_to_previous(
    previous_tree: Mapping[str, str],
    observed_tree: Mapping[str, str],
    previous_params: set[str],
    observed_params: set[str],
    previous_fingerprint: str | None,
    observed_fingerprint: str | None,
) -> Comparison:
    return _comparison(
        BASELINE_PREVIOUS_RUN,
        previous_tree,
        observed_tree,
        previous_params,
        observed_params,
        previous_fingerprint,
        observed_fingerprint,
    )
