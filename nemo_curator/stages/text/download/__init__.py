# Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from importlib import import_module

_LAZY = {
    "DocumentDownloader": (".base.download", "DocumentDownloader"),
    "DocumentDownloadExtractStage": (".base.stage", "DocumentDownloadExtractStage"),
    "DocumentExtractor": (".base.extract", "DocumentExtractor"),
    "DocumentIterator": (".base.iterator", "DocumentIterator"),
    "URLGenerator": (".base.url_generation", "URLGenerator"),
    "ArxivDownloadExtractStage": (".arxiv.stage", "ArxivDownloadExtractStage"),
    "CommonCrawlDownloadExtractStage": (".common_crawl.stage", "CommonCrawlDownloadExtractStage"),
    "WikipediaDownloadExtractStage": (".wikipedia.stage", "WikipediaDownloadExtractStage"),
}

__all__ = list(_LAZY)


def __getattr__(name: str) -> object:
    if name not in _LAZY:
        raise AttributeError(name)
    module, attribute = _LAZY[name]
    value = getattr(import_module(module, __name__), attribute)
    globals()[name] = value
    return value
