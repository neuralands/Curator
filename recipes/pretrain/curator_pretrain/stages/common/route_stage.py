# SPDX-License-Identifier: Apache-2.0
"""Attach execution routes from verified L0 records or an explicit legacy source binding."""

from dataclasses import dataclass

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.shared.arrow import _physical_table


@dataclass
class AssignRoutes(ProcessingStage[DocumentBatch, DocumentBatch]):
    legacy: dict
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
        routes, heads = [], []
        for row in table.select(fields).to_pylist():
            if row.get("primary_domain") is not None:
                domains = row["primary_domain"]
                if not row.get("trace_l0_certificate_sha256") or not domains or set(domains) - self.recipes.keys():
                    msg = "Record routing requires verified L0 domains and pinned processing recipes"
                    raise ContractError(msg)
                chosen = [row["trace_route_variant"]] if row.get("trace_route_variant") else domains
            else:
                chosen = [self.legacy[row["trace_source_id"]]]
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
            memberships = table[self.field].to_pylist()
            mask = [matches_domains(domains, wanted, self.mode) for domains in memberships]
            table = table.filter(pa.array(mask, type=pa.bool_()))
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=table, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )
