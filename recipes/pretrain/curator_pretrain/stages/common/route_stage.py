# SPDX-License-Identifier: Apache-2.0
"""Attach execution routes from certified L0 records only."""

from dataclasses import dataclass

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.shared.arrow import _physical_table


@dataclass
class AssignRoutes(ProcessingStage[DocumentBatch, DocumentBatch]):
    recipes: dict
    name: str = "frozen_domain_assignment"

    def inputs(self):
        return ["data"], ["trace_source_id"]

    def outputs(self):
        return ["data"], ["trace_processing_routes", "processing_domain", "trace_active_domain_recipe_sha256"]

    def process(self, batch):
        table = _physical_table(batch)
        fields = [
            "trace_source_id",
            *(
                k
                for k in (
                    "primary_domain",
                    "trace_route_variant",
                    "trace_l0_certificate_sha256",
                    "trace_processing_routes",
                )
                if k in table.column_names
            ),
        ]
        from curator_pretrain.registry.l0_annotations import routes as certified_routes

        routes, heads = [], []
        for row in table.select(fields).to_pylist():
            if row.get("trace_route_variant"):
                message = "needs_review: legacy routing variant requires upstream resolution"
                raise ContractError(message)
            chosen = certified_routes(row.get("primary_domain"))
            if not row.get("trace_l0_certificate_sha256") or chosen[0] not in self.recipes:
                message = "needs_review: missing L0 binding or route recipe"
                raise ContractError(message)
            if row.get("trace_processing_routes") not in (None, chosen):
                message = "needs_review: routing changed after L0 verification"
                raise ContractError(message)
            routes.append(chosen)
            heads.append(chosen[0])
        for key, arr in (
            ("processing_domain", pa.array(heads, pa.string())),
            ("trace_active_domain_recipe_sha256", pa.array([self.recipes[d]["sha256"] for d in heads], pa.string())),
            ("trace_processing_routes", pa.array(routes, pa.list_(pa.string()))),
        ):
            ix = table.schema.get_field_index(key)
            table = table.set_column(ix, key, arr) if ix >= 0 else table.append_column(key, arr)
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=table, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )


@dataclass
class FilterRoutes(ProcessingStage[DocumentBatch, DocumentBatch]):
    """Select an authenticated domain view without round-tripping the body or its schema."""

    domains: tuple[str, ...]
    mode: str
    name: str = "select_domain_view"
    accepts_empty_schema = True

    @property
    def field(self):
        if self.mode == "comparison_role":
            return "trace_comparison_role"
        return "trace_exact_protection_domains" if self.mode == "protection" else "trace_processing_routes"

    def inputs(self):
        return ["data"], [self.field]

    def outputs(self):
        return ["data"], []

    def process(self, batch):
        table = _physical_table(batch)
        if table.num_rows:
            from curator_pretrain.orchestration.domain_views import matches_domains

            wanted = set(self.domains)
            if self.mode == "routes":
                import pyarrow.compute as pc

                memberships = table[self.field]
                if memberships.null_count or not pc.all(pc.equal(pc.list_value_length(memberships), 1)).as_py():
                    message = "needs_review: non-singleton domain membership"
                    raise ContractError(message)
                heads = pc.list_element(memberships, 0)
                if heads.null_count or not pc.all(pc.equal(heads, table["processing_domain"])).as_py():
                    message = "needs_review: routing and active domain disagree"
                    raise ContractError(message)
                mask = pc.is_in(heads, value_set=pa.array(sorted(wanted), type=heads.type))
            else:
                # Inherited exact protection can legitimately cover several domains.
                mask = pa.array(
                    [matches_domains(v, wanted, self.mode) for v in table[self.field].to_pylist()], type=pa.bool_()
                )
            table = table.filter(mask)
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=table, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )
