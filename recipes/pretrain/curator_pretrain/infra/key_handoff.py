# SPDX-License-Identifier: Apache-2.0
"""Allow a baseline key consumer to await the identical clean-key work before acquiring its CPU lane."""

import asyncio
import os
import time


async def wait_for_clean_key(log, reader, block):
    config = log.run.config
    if (
        os.environ.get("CURATOR_P0_KEY_HANDOFF") != "1"
        or config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or config.get("df_view", "D0") != "D0"
        or log.run.resuming
        or log.settings["df_key_algorithm"] != "nemo_md5"
        or reader.layout["dedup_mode"] == "none"
        or {"md5", "md5:" + reader.sid}.intersection(config.get("diagnostic_pauses", {}))
    ):
        return
    with log.lock:
        early = log.prekeys.get((reader.sid, block))
    if early is None or early.done():
        return
    start = time.monotonic()
    try:
        # The underlying future belongs to Exact; a timeout never cancels it.
        await asyncio.wait_for(
            asyncio.shield(asyncio.wrap_future(early)),
            timeout=min(
                30.0 if os.environ.get("CURATOR_P0_EXTENDED_KEY_HANDOFF") == "1" else 5.0,
                log.settings["gpu_timeout_s"],
            ),
        )
        log.count(p0_key_handoff_completed=1)
    except asyncio.CancelledError:
        if not early.cancelled() or asyncio.current_task().cancelling():
            raise
        log.count(p0_key_handoff_failed=1)
    except TimeoutError:
        log.count(p0_key_handoff_timeout=1)
    except Exception:
        # The baseline path retains its original independent computation fallback.
        log.count(p0_key_handoff_failed=1)
    finally:
        log.count(p0_key_handoff_wait_s=time.monotonic() - start)
