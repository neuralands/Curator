# SPDX-License-Identifier: Apache-2.0
"""One source-local contract shared by planning, execution, DF and reuse."""

from __future__ import annotations

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry.extensions import resolve_component
from curator_pretrain.registry.source_recipes import source_binding

L1_SCHEMA = "ordered-single-primary-v2"


def whitespace(cap: int):
    return resolve_component(
        "cleaner", {"name": "marin_whitespace", "version": "1", "parameters": {"max_whitespace_run_chars": cap}}
    )


def describe_l1(source: dict, profile: dict, components: dict, mode: str, *, pipeline_mode=None, df_view="D0") -> dict:
    recipe = source["resolved_domain_recipe"]
    normalize = profile["policy"]["normalize"]
    ordered = [source_binding(source), *components["cleaner"], *components["after_clean"], *components["rules"]]
    contract = {
        "schema": L1_SCHEMA,
        "source": {
            k: source.get(k) for k in ("source_id", "revision", "id_field", "text_field", "language", "data_types")
        },
        "source_recipe": source["resolved_source_recipe"]["recipe_sha256"],
        **(
            {
                "record_recipes": {
                    name: {k: binding[k] for k in ("version", "sha256", "components")}
                    for name, binding in source["record_recipes"].items()
                },
                "l0_certificates": source["resolved_l0_labels"]["l0_annotation_certificates"],
            }
            if source.get("record_recipes")
            else {}
        ),
        "domain": {k: recipe[k] for k in ("name", "version", "sha256")},
        "reader": source["reader"],
        "sublabel_sha256": (source.get("resolved_l0_labels") or source["resolved_sublabel_profile"])["policy_sha256"],
        "normalize": normalize,
        "layout": mode,
        "exact": profile["policy"]["dedup"].get("implementation", "marin"),
        "keep_fuzzy_duplicates": profile["policy"]["dedup"]["keep_fuzzy_duplicates"],
        "components": [item.describe() for item in ordered],
        "completion": ["nonempty", "final_content_id_and_labels", "source_exact:" + normalize["dedup_mode"], "order"],
    }
    baseline = {
        **contract,
        "components": [contract["components"][0], whitespace(normalize["max_whitespace_run_chars"]).describe()],
    }
    if "record_recipes" in contract:
        baseline["record_recipes"] = {
            name: {**binding, "components": [baseline["components"][1]]}
            for name, binding in contract["record_recipes"].items()
        }
    if pipeline_mode:
        contract.update(schema="logical-l1-v2", membership="all_cleaned_occurrences", mode=pipeline_mode,
            completion=["final_content_id_and_labels","rule_decision","occurrence_inventory","order"])
        if df_view!="D0":
            baseline={**contract,"df_population":"cleaned","sampling_exact":normalize["dedup_mode"]}
    return {"contract": contract, "sha256": digest(contract), "df_baseline_sha256": digest(baseline)}


def require_ordered_source(manifest: dict, expected: dict | None = None, *, df_only: bool = False) -> dict:
    metadata = manifest["metadata"]
    plan = metadata.get("l1_plan", {})
    contract = plan.get("contract", {})
    if (
        metadata.get("processing_role") != "normalization_order"
        or metadata.get("normalization_order_status") != "completed"
        or metadata.get("selection_status") != "completed"
        or metadata.get("l1_usage") != ("df_only" if df_only else "source")
        or contract.get("schema") != L1_SCHEMA
        or not contract.get("l0_certificates")
        or plan.get("sha256") != digest(contract)
        or not metadata.get("raw_parent_artifact_id")
        or metadata.get("source_id") != contract["source"]["source_id"]
        or metadata.get("source_local_exact_status")
        != ("completed" if contract["normalize"]["dedup_mode"] == "exact" else "disabled_by_profile")
        or (expected is not None and plan != expected)
    ):
        msg = "L1 lacks compatible source cleaning, selection or ordering evidence. Rerun --until normalize from the same --from-l0."
        raise ContractError(msg)
    return plan
