# SPDX-License-Identifier: Apache-2.0
# Standard-library tests also run in the frozen runtime without adding pytest.
# ruff: noqa: PT009, PT027
"""Cache registration validates a producer once and preserves conflict detection."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from curator_pretrain.core import reuse
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.core.reuse import CacheConflictError, ReuseCache

from ._artifact_fixture import published_control


class ReuseRegistrationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.store, self.run_id, self.request, self.ref = published_control(self.root)
        self.cache = ReuseCache(self.store)

    def test_registration_checks_the_producer_contract_once_per_call(self):
        with patch.object(reuse, "validate_cached_artifact", wraps=reuse.validate_cached_artifact) as check:
            self.cache.register(self.request, self.ref)
            self.assertEqual(check.call_count, 1)
            self.cache.register(self.request, self.ref)
            self.assertEqual(check.call_count, 2)
        self.assertEqual(self.cache.lookup(self.request)["state"], "hit")

    def test_a_different_result_for_the_same_request_is_still_rejected(self):
        self.cache.register(self.request, self.ref)
        _, _, _, other = published_control(
            self.root, store=self.store, run_id=self.run_id, request=self.request, value="conflicting"
        )
        with self.assertRaises(CacheConflictError):
            self.cache.register(self.request, other)

    def test_tampering_during_cache_lookup_is_detected_before_registration(self):
        lookup = self.cache._lookup

        def mutate_after_lookup(*args, **kwargs) -> dict:
            result = lookup(*args, **kwargs)
            path = next((self.root / self.ref.relative_path / "reports").glob("*.parquet"))
            path.write_bytes(path.read_bytes() + b"tampered")
            return result

        with (
            patch.object(self.cache, "_lookup", side_effect=mutate_after_lookup),
            self.assertRaisesRegex(ContractError, "payload mismatch"),
        ):
            self.cache.register(self.request, self.ref)


if __name__ == "__main__":
    unittest.main()
