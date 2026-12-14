# SPDX-License-Identifier: Apache-2.0
"""Small real publications for artifact/cache integrity tests."""

from pathlib import Path

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ArtifactRef
from curator_pretrain.core.handoffs import publish_control
from curator_pretrain.core.reuse import ReuseCache, ReuseRequest

REPOSITORY = Path(__file__).resolve().parents[4]


def published_control(
    root: Path,
    *,
    store: ArtifactStore | None = None,
    run_id: str | None = None,
    request: ReuseRequest | None = None,
    value: str = "first",
) -> tuple[ArtifactStore, str, ReuseRequest, ArtifactRef]:
    store = store or ArtifactStore(root)
    run_id = run_id or store.create_run({}, REPOSITORY, REPOSITORY / "recipes/pretrain")
    request = request or ReuseRequest({"fixture": "control-publication"}, True, "test")
    app = store.new_application(run_id, "test_control", {}, reuse_identity=request.identity)
    cache = ReuseCache(store)
    cache.record_request(request, app)
    snapshot = store.start_attempt(app)
    metadata = publish_control(snapshot, {"workflow_kind": "pool", "value": value})
    ref = snapshot.commit(metadata)
    return store, run_id, request, ref
