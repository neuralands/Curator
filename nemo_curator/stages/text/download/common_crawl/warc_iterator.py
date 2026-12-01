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

from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fsspec.core import url_to_fs
from loguru import logger

# TODO: Consider using fastwarc https://github.com/NVIDIA-NeMo/Curator/issues/778
from warcio.archiveiterator import ArchiveIterator
from warcio.exceptions import ArchiveLoadFailed

from nemo_curator.stages.text.download import DocumentIterator

if TYPE_CHECKING:
    from typing import BinaryIO


class CommonCrawlWarcIterator(DocumentIterator):
    """Processes WARC files from local or fsspec-compatible storage."""

    def __init__(self, storage_options: dict[str, Any] | None = None):
        """Create a WARC iterator.

        Args:
            storage_options: Options forwarded to the fsspec filesystem inferred
                from each input path. For example, S3 credentials, a profile, or
                an endpoint URL can be supplied here.
        """
        self.storage_options = storage_options or {}

    def iterate(self, file_path: str) -> Iterator[dict[str, Any]]:
        """Process a task containing WARC files and extract their contents."""
        file_path_str = str(file_path)
        filename = file_path.name if isinstance(file_path, Path) else file_path_str.rsplit("/", 1)[-1]

        num_records = 0
        fs, fs_path = url_to_fs(file_path_str, **self.storage_options)
        with fs.open(fs_path, "rb") as file_pointer:
            archive_iterator = ArchiveIterator(file_pointer, arc2warc=True)
            while True:
                try:
                    rec = next(archive_iterator)
                    if rec.rec_type == "response":
                        content = rec.content_stream().read()
                        warc_id = rec.rec_headers.get_header("WARC-Record-ID")[10:-1]
                        url = rec.rec_headers.get_header("WARC-Target-URI")
                        yield {"url": url, "warc_id": warc_id, "source_id": filename, "content": content}
                        num_records += 1
                except StopIteration:
                    # End of file reached normally
                    break
                except Exception as e:  # noqa: BLE001
                    # Handle corruption or other errors
                    logger.error(f"Error processing record {num_records} in {filename}: {e!s}")
                    # Try to continue with next record
                    continue

    def output_columns(self) -> list[str]:
        return ["url", "warc_id", "source_id", "content"]

    @staticmethod
    def iterate_records(stream: "BinaryIO", *, max_record_bytes: int) -> Iterator[dict[str, Any]]:
        """Read a caller-owned stream with record positions and fail on corruption.

        Unlike the download convenience iterator, this interface includes
        non-response records so callers can preserve every exclusion decision.
        Offsets refer to the supplied stream, which may already be decoded.
        """
        if type(max_record_bytes) is not int or max_record_bytes < 1:
            msg = "max_record_bytes must be a positive integer"
            raise ValueError(msg)
        records = ArchiveIterator(stream, arc2warc=True)
        try:
            for index, record in enumerate(records):
                content = record.content_stream().read(max_record_bytes + 1)
                if len(content) > max_record_bytes:
                    msg = "WARC record exceeds max_record_bytes; no partial document is returned"
                    raise ValueError(msg)
                records.read_to_end()
                offset = records.get_record_offset()
                if records.err_count:
                    msg = "WARC record boundaries are corrupt; complete coverage cannot be certified"
                    raise ValueError(msg)
                yield {
                    "row_index": index,
                    "stream_offset": offset,
                    "record_type": record.rec_type,
                    "warc_id": record.rec_headers.get_header("WARC-Record-ID"),
                    "url": record.rec_headers.get_header("WARC-Target-URI"),
                    "content_type": record.http_headers.get_header("Content-Type") if record.http_headers else None,
                    "content": content,
                }
        except ArchiveLoadFailed as exc:
            msg = "Corrupt WARC input; complete record coverage cannot be certified"
            raise ValueError(msg) from exc
        finally:
            records.close()
