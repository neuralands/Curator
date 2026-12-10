# Third party references

`curator_pretrain/_vendor/marin_cluster.py` is adapted from the Apache-2.0
Marin Authors implementation at commit
`e19b29901a8da95c5898d38973448ecf61509fa2`:

<https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/processing/classification/deduplication/cluster_dedup.py>

The original author and license header is retained. The only kernel adaptation
replaces the dupekit batch XXH3-64 call with the equivalent `xxhash` scalar calls.
Representative order, word shingles, containment, rare-posting index and candidate
limits retain the reference implementation. The repository LICENSE applies.

The optional native MinHash/LSH adapter uses the `dupekit` API in the pinned
Marin checkout, with runtime golden-vector checks from that source. Its
MIT-licensed native code is used as a dependency, not copied. The companion
package versions in that checkout are not assumed available from public PyPI;
native setup follows the Marin checkout's build instructions.

The bounded coordinator in this project is not Marin's distributed scheduler.
Large-component splitting and distributed connected-components equivalence need
Linux integration validation before production use.

`curator_pretrain/_vendor/marin_decon.py` retains the pure feature extraction,
short-record fallback and paragraph/document overlap algorithm from
`lib/marin/src/marin/datakit/decon.py` at the same pinned commit. Heavyweight
Zephyr/storage orchestration imports are omitted; lint-only exception locals
and formatting follow this repository. The Apache-2.0 author header
is retained. NeMo supplies the Stage, Score, Filter and Parquet execution path.

`configs/sources/marin-profiles.json` records the reference normalize, MinHash,
containment and decontamination semantics. The 16 source bindings come from
`experiments/datakit/reference_pipeline.py`; they only change fuzzy-removal
policy. `configs/decontamination-union-catalog.json` is the user's unmaterialized
union inventory, including the pinned Marin reference inventory. It is not an
evaluation dataset or a sealed manifest.

## CUDA Bloom protocol adaptation

`gpu_decontamination/bloom.py` and `helpers.cuh` adapt the pinned Bloom protocol. Upstream notice:

```text
/*
MIT License

Copyright (c) 2023-2025 Kenan Hanke
Copyright (c) 2023-2025 Zachary Dremann
Copyright (c) 2023 Rory McNamara
Copyright (c) 2024 Dan Lenski

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/

use pyo3::exceptions::PyValueError;
```
