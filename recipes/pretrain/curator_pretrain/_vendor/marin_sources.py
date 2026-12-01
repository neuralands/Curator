# Copyright The Marin Authors
# SPDX-License-Identifier: Apache-2.0
"""Pure transcript/repository semantics from Marin e19b2990.

Only record transforms are carried here, without Zephyr IO, downloads, chat/SFT
branches or execution engines. Source counter names become exclusion reasons.
See SOURCE_RECIPES.md for the original files and branch-specific coverage.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
from pathlib import PurePosixPath

SOLVED = "This trajectory solved the task successfully."
FAILED = "This trajectory failed to solve the task."
UNVERIFIED = "This trajectory ended before the task was verified."


def text_document(text: str, source: str) -> dict:
    return {"id": hashlib.sha256(text.encode("utf-8")).hexdigest(), "text": text, "source": source}


def source_text_document(row: dict, parameters: dict) -> tuple[dict, None]:
    return text_document(row[parameters["text_field"]], parameters["source"]), None


def tagged_fields(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    """Project extension for new QA sources; does not inherit Numina validity rules."""
    parts = []
    for field, role in zip(parameters["fields"], parameters["roles"], strict=True):
        value = row.get(field)
        if not isinstance(value, str) or not value.strip():
            return None, "source/missing_tagged_field"
        parts.append(f"<{role}>\n{value.strip()}\n</{role}>")
    return {**row, "text": "\n\n".join(parts)}, None


def render_role_message(msg: dict) -> str:
    role, content = msg.get("role", "unknown"), msg.get("content") or ""
    return f"<{role}>\n{content}\n</{role}>"


def render_tool_call(tool_call: dict) -> str:
    function = tool_call.get("function") or {}
    name, arguments = function.get("name") or "unknown", function.get("arguments")
    if isinstance(arguments, str):
        with contextlib.suppress(json.JSONDecodeError):
            arguments = json.loads(arguments)
    parts = [f"<tool_call:{name}>"]
    if isinstance(arguments, dict):
        parts.extend(f"  {key}: {value}" for key, value in arguments.items())
    elif arguments is not None:
        parts.append(f"  {arguments}")
    parts.append(f"</tool_call:{name}>")
    return "\n".join(parts)


def render_tool_message(msg: dict) -> str:
    role, content = msg.get("role") or "unknown", msg.get("content") or ""
    parts = [f"<{role}>"]
    if content:
        parts.append(content)
    if msg.get("tool_calls"):
        parts.extend(render_tool_call(call) for call in msg["tool_calls"])
    parts.append(f"</{role}>")
    return "\n".join(parts)


def numina_qa(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    question, answer = (row.get(parameters[key]) for key in ("question_field", "solution_field"))
    if not isinstance(question, str) or not isinstance(answer, str) or not question.strip() or not answer.strip():
        return None, "numinamath_v1_5/dropped_empty"
    if any(row.get(key) != value for key, value in parameters["validity_fields"].items()):
        return None, "numinamath_v1_5/dropped_invalid"
    problem, solution = question.strip(), answer.strip()
    text = f"<user>\n{problem}\n</user>\n\n<assistant>\n{solution}\n</assistant>"
    result = {
        **text_document(text, parameters["source"]),
        "problem_hash": hashlib.sha256(problem.encode("utf-8")).hexdigest(),
        "synthetic": row.get("synthetic") is True,
    }
    for output, field in (
        ("numina_source", "source"),
        ("answer", "answer"),
        ("problem_type", "problem_type"),
        ("question_type", "question_type"),
    ):
        value = row.get(field)
        result[output] = value.strip() if isinstance(value, str) else ""
    return result, None


def numina_tir(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    messages = row.get(parameters["messages_field"])
    if not isinstance(messages, list) or not messages:
        return None, "numinamath_tir/dropped"
    parts = []
    for message in messages:
        if (
            not isinstance(message, dict)
            or message.get("role") not in parameters["roles"]
            or not isinstance(message.get("content"), str)
            or not message["content"].strip()
        ):
            return None, "numinamath_tir/dropped"
        parts.append(f"<{message['role']}>\n{message['content'].strip()}\n</{message['role']}>")
    return text_document("\n\n".join(parts), parameters["source"]), None


def role_transcript(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    messages = row.get(parameters["messages_field"])
    if not messages:
        return None, parameters["empty_reason"]
    if parameters["parse_json"] and isinstance(messages, str):
        messages = json.loads(messages)
    if not messages and parameters["drop_empty_after_json"]:
        return None, parameters["empty_reason"]
    if not isinstance(messages, list) or any(not isinstance(message, dict) for message in messages):
        msg = "Transcript input must be a list of message objects"
        raise ValueError(msg)
    rendered = "\n\n".join(
        render_tool_message(message) if parameters["tool_calls"] else render_role_message(message)
        for message in messages
    )
    tag = None
    if parameters["outcome"] == "reward":
        reward = row.get(parameters["outcome_field"])
        tag = "This trajectory has an unknown outcome." if reward is None else SOLVED if reward >= 1.0 else FAILED
    elif parameters["outcome"] == "resolved":
        resolved = row.get(parameters["outcome_field"])
        tag = None if resolved is None else SOLVED if resolved >= 1 else FAILED
    return text_document(f"{tag}\n\n{rendered}" if tag else rendered, parameters["source"]), None


def agenttrove(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    provenance = [(row.get(field) or "").lower() for field in parameters["provenance_fields"]]
    allowed = any(marker in value for value in provenance for marker in parameters["allowed_teacher_markers"])
    if not allowed and any(
        marker in value for value in provenance for marker in parameters["excluded_teacher_markers"]
    ):
        return None, "agenttrove/dropped_teacher"
    messages = row.get("conversations")
    if not messages:
        return None, "agenttrove/dropped"
    result, tag = row.get("result"), None
    if result:
        if result == "success":
            tag = SOLVED
        elif result == "timeout":
            tag = FAILED
        else:
            try:
                reward = float(result)
            except ValueError:
                tag = UNVERIFIED
            else:
                tag = SOLVED if reward >= 1 else FAILED
    rendered = "\n\n".join(render_role_message(message) for message in messages)
    return {
        **text_document(f"{tag}\n\n{rendered}" if tag else rendered, parameters["source"]),
        "teacher": row.get("original_teacher") or "",
        "task_source": row.get("original_source") or "",
    }, None


def _directory_block_dfs(files: list[dict]) -> list[dict]:
    by_directory, children = {}, {}
    for file in files:
        directory = PurePosixPath(file["file_path"]).parts[:-1]
        by_directory.setdefault(directory, []).append(file)
        for depth in range(len(directory)):
            children.setdefault(directory[:depth], set()).add(directory[: depth + 1])
    ordered, pending = [], [()]
    while pending:
        directory = pending.pop()
        ordered.extend(sorted(by_directory.get(directory, []), key=lambda file: PurePosixPath(file["file_path"]).name))
        pending.extend(sorted(children.get(directory, ()), reverse=True))
    return ordered


def stack_repository(row: dict, parameters: dict) -> tuple[dict, None]:
    seen = {}
    for file in row["files"]:
        seen.setdefault((file["file_path"], file["content_id"]), file)
    files = _directory_block_dfs(list(seen.values()))
    sections = [f"Repository: {row['repo_path']}"]
    sections.extend(f"File: {file['file_path'] or '(unknown path)'}\n{file['content']}" for file in files)
    return {
        "text": "\n\n".join(sections),
        "source": parameters["source"],
        "repo_path": row["repo_path"],
        "repo_id": row["repo_id"],
        "commit_id": row["commit_id"],
        "github_metadata": row["github_metadata"],
        "num_files": len(files),
        "file_metadata": [{key: value for key, value in file.items() if key != "content"} for file in files],
        "serialization_format": "natural_headers_directory_block_dfs_v2",
    }, None


def common_corpus(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    if row.get("language") != parameters["language"]:
        return None, "common_corpus/dropped_non_english"
    if row.get("open_type") not in parameters["open_types"]:
        return None, "common_corpus/dropped_wrong_open_type"
    return row, None


def parallel_text(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    import xxhash

    original, translated = row.get("og_full_text") or "", row.get("translated_text") or ""
    if not original and not translated:
        return None, "finetranslations/empty"
    coin = row.get("id") or original
    parts = (translated, original) if xxhash.xxh3_128_intdigest(coin.encode("utf-8")) & 1 else (original, translated)
    return {"text": parameters["separator"].join(part for part in parts if part)}, None


def penfever(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    messages = row.get("conversations")
    if not messages:
        return None, parameters["empty_reason"]
    result, verifier, tag = row.get("result"), row.get("verifier_output"), None
    if result:
        try:
            tag = SOLVED if float(result.strip()) >= 1.0 else FAILED
        except ValueError:
            tag = UNVERIFIED
    elif verifier:
        upper = verifier.upper()
        if "VERIFIER: PASS" in upper or "ALL TESTS PASSED" in upper:
            tag = SOLVED
        elif "VERIFIER: FAIL" in upper or "FAILED" in upper:
            tag = FAILED
    rendered = "\n\n".join(render_role_message(message) for message in messages)
    return {
        **text_document(f"{tag}\n\n{rendered}" if tag else rendered, parameters["source"]),
        "teacher": parameters["teacher"],
        "task_source": parameters["task_source"],
    }, None


def superior_reasoning(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    prompt, response = row.get("input") or "", row.get("output") or ""
    if not prompt or not response:
        return None, "superior_reasoning/dropped"
    response = response.replace("<think>", "").replace("</think>", "").strip()
    if not response:
        return None, "superior_reasoning/dropped"
    return text_document(
        f"<user>\n{prompt}\n</user>\n\n<assistant>\n{response}\n</assistant>", parameters["source"]
    ), None


def gpt_oss_rollouts(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    user, thinking, response = (
        row.get("user_content") or "",
        row.get("assistant_thinking") or "",
        row.get("assistant_content") or "",
    )
    if not user or not response:
        return None, "gpt_oss_rollouts/dropped"
    parts = [f"<user>\n{user}\n</user>"]
    if thinking:
        parts.append(f"<thinking>\n{thinking}\n</thinking>")
    parts.append(f"<assistant>\n{response}\n</assistant>")
    return text_document("\n\n".join(parts), parameters["source"]), None


def synthetic_solution(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    prompt, response = row.get("prompt", ""), row.get("llm_response", "")
    if not prompt or not response:
        return None, "synthetic1/dropped"
    response = response.replace("<think>", "").replace("</think>", "").strip()
    if not response:
        return None, "synthetic1/dropped"
    score = row.get("score")
    tag = (
        "This is an unscored solution."
        if score is None
        else "This is a correct solution."
        if score >= 1.0
        else next(
            (tag for threshold, tag in parameters["score_tags"] if score >= threshold),
            "This is an incorrect solution.",
        )
    )
    return text_document(f"{prompt}\n\n{tag}\n\n{response}", parameters["source"]), None


def institutional_book(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    pages = [page for page in (row.get("text_by_page_gen") or row.get("text_by_page_src") or []) if page]
    return (
        ({"text": parameters["separator"].join(pages), "source": parameters["source"]}, None)
        if pages
        else (None, "institutional_books/dropped")
    )


def molmo_caption(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    merged = row.get("merged_caption") or ""
    if not merged.strip():
        return None, "molmo2_cap/dropped"
    parts = [merged.strip()]
    for timestamp, raw_caption in zip(
        row.get("frame_timestamps") or [], row.get("frame_captions") or [], strict=False
    ):
        caption = (raw_caption or "").strip()
        if caption:
            parts.append(f"[Frame at {timestamp:.2f}s] {caption}")
    return text_document("\n\n".join(parts), parameters["source"]), None


def svg_document(row: dict, parameters: dict) -> tuple[dict | None, str | None]:
    title, svg = row.get("title") or "", row.get("svg_content") or ""
    if not title or not svg:
        return None, "svgfind/cc/dropped"
    tags, data_pack = ", ".join(row.get("tags") or []), row.get("data_pack") or ""
    text = f"Create an SVG which matches the following description.\nTitle: {title}\nData Pack: {data_pack}\nTags: {tags}\n\n{svg}"
    return {"id": row["id"], "text": text, "source": parameters["source"]}, None
