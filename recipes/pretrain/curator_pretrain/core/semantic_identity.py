# SPDX-License-Identifier: Apache-2.0
"""Conservative import closures and effective configuration for L0-L2 reuse."""

from __future__ import annotations

import ast
import importlib.util
from functools import lru_cache
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, digest, file_sha256

if TYPE_CHECKING:
    from pathlib import Path

SCHEMA = "l012-import-closure-v1"


def _kernel_sources(repository: Path, source: Path) -> dict[str, str]:
    return (
        {p.relative_to(repository).as_posix(): file_sha256(p) for p in source.parent.glob("*.cu*")}
        if source.name == "kernels.py"
        else {}
    )


def implementation_closure(repository: Path, producer: Path) -> dict[str, str]:
    """Hash whole reachable modules, including imports inside functions.

    Whole modules deliberately over-invalidate. Dynamic contributor loading is
    covered by all recipe Python sources; native dynamic imports are covered by
    all native Python sources. Configuration files are represented by their
    expanded effective values, rather than unrelated stage-file checksums.
    """
    roots = {
        "curator_pretrain": repository / "recipes/pretrain/curator_pretrain",
        "nemo_curator": repository / "nemo_curator",
    }
    pending, found, expanded = [producer], {}, set()
    while pending:
        path = pending.pop().resolve(strict=True)
        relative = path.relative_to(repository).as_posix()
        if relative in found:
            continue
        found[relative] = file_sha256(path)
        found.update(_kernel_sources(repository, path))
        tree = ast.parse(path.read_text(encoding="utf-8"))
        root_name, root = next((name, base) for name, base in roots.items() if path.is_relative_to(base))
        parts = path.relative_to(root).with_suffix("").parts
        package = ".".join((root_name, *parts[:-1]))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                module = (
                    importlib.util.resolve_name("." * node.level + (node.module or ""), package)
                    if node.level
                    else node.module
                )
                modules = [module, *(module + "." + alias.name for alias in node.names)] if module else []
            else:
                continue
            for module in modules:
                name, *tail = module.split(".")
                if name not in roots:
                    continue
                target = roots[name].joinpath(*tail)
                target = target / "__init__.py" if target.is_dir() else target.with_suffix(".py")
                if target.is_file():
                    pending.append(target)
        # Registries load configured Python builders by name; include their
        # complete local implementation namespace, not just static imports.
        if (path.name == "extensions.py" or root_name == "nemo_curator") and root_name not in expanded:
            expanded.add(root_name)
            pending.extend(root.rglob("*.py"))
    return dict(sorted(found.items()))


def effective_configuration(operation: str, config: dict[str, Any]) -> dict[str, Any] | None:
    """Only verified native/CPU L0-L2 families have a narrowed config contract."""
    prefix = operation.split(":", 1)[0]
    families = {
        "ingest",
        "import_l0",
        "normalize",
        "clean",
        "exact",
        "verify",
        "nemo_normalize",
        "normalize_local_exact",
        "normalize_local_select",
        "nemo_normalization_order",
        "nemo_clean_transform",
        "nemo_after_clean",
        "nemo_clean_rules",
        "nemo_clean_mark",
        "nemo_clean_select",
        "nemo_merge_sources",
        "nemo_domain_routes",
        "nemo_domain_view",
        "nemo_global_exact",
        "nemo_global_exact_select",
        "nemo_marin_dedup",
        "nemo_native_dedup",
        "nemo_native_dedup_select",
        "nemo_marin_dedup_select",
        "nemo_substring_map",
        "nemo_marin_decontamination",
        "nemo_marin_decontamination_select",
    }
    if prefix not in families:
        return None
    # Parameters and ordered parent references carry all operation-specific
    # semantic policies. Keep engineering settings until equivalence is proved.
    result = {key: config.get(key) for key in ("limits", "execution", "artifact_io")}
    if "decontamination" in prefix:
        result.update({key: config.get(key) for key in ("eval_catalog_sha256", "eval_manifest_sha256")})
    if prefix in {"nemo_marin_dedup", "nemo_native_dedup", "nemo_substring_map"}:
        result["resolved_processing_profiles"] = config.get("resolved_processing_profiles")
    return result


@lru_cache(maxsize=32)
def _verified_closure(repository: Path, source: Path, _fingerprint: str) -> dict[str, str]:
    return implementation_closure(repository, source)


def semantic_code(repository: Path, source: Path, audit: dict[str, Any], *, verified: bool = False) -> dict[str, Any]:
    # OperationRunner just compared a fresh SHA-256 inventory with the frozen
    # request. Cache only the import graph for exactly those implementation bytes.
    fingerprint = digest((audit["source_files"], audit.get("native_source_files", {})))
    current = (
        dict(_verified_closure(repository, source, fingerprint))
        if verified
        else implementation_closure(repository, source)
    )
    recorded = {**audit["source_files"], **audit.get("native_source_files", {})}
    if any(recorded.get(name) != value for name, value in current.items()):
        msg = "The step implementation closure is absent from or differs from the frozen run"
        raise ContractError(msg)
    return {
        "closure_schema": SCHEMA,
        "source_files": current,
        "dependencies": audit["dependencies"],
        "native_modules_sha256": audit["native_modules_sha256"],
        "python": audit["python"],
        "platform": audit["platform"],
        "runtime_environment": audit.get("runtime_environment"),
    }
