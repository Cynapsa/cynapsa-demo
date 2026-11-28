"""Interactive client for the separate durable service-group demo."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import textwrap
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from typing import Any

from common import GROUP_ORCHESTRATOR, JobFailed, TERMINAL_STATES, connect, submit_and_wait, watch_network_events

QUESTIONS = [
    "Where can Guy get coffee near his home?",
    "Find a dinner spot in Guy's city.",
    "Where can Guy have lunch near home?",
    "Find a park near Guy's home.",
    "Suggest a cafe in the city where Guy lives.",
    "What restaurant could Guy try near home?",
]
CLIENT_WAIT_SECONDS = 60
MAX_QUEUED_JOBS = 32
_OUTPUT_LOCK = threading.Lock()


def _color(value: str, code: str) -> str:
    if sys.stdout.isatty() and "NO_COLOR" not in os.environ:
        return f"\033[{code}m{value}\033[0m"
    return value


def _terminal_width() -> int:
    return min(100, max(48, shutil.get_terminal_size(fallback=(88, 24)).columns))


def _emit(lines: list[str]) -> None:
    """Keep a background result together when several jobs finish at once."""
    output = "\n".join(lines)
    with _OUTPUT_LOCK:
        # prompt_toolkit's patch_stdout deliberately escapes raw ANSI bytes.
        # Give its renderer parsed styling instead, so colors survive while it
        # keeps background results clear of the active input line.
        if "\033[" in output:
            try:
                from prompt_toolkit import print_formatted_text
                from prompt_toolkit.formatted_text import ANSI
                from prompt_toolkit.patch_stdout import StdoutProxy
            except ImportError:
                pass
            else:
                if isinstance(sys.stdout, StdoutProxy):
                    print_formatted_text(ANSI(output), flush=True)
                    return
        print(output, flush=True)


def _section(title: str, lines: list[str], *, color: str = "36") -> list[str]:
    width = _terminal_width()
    heading = f"  {title}  "
    return [
        "",
        _color(heading + "─" * max(4, width - len(heading)), color),
        *lines,
        _color("  " + "─" * (width - 2), "2"),
        "",
    ]


def _wrapped(label: str, value: str, *, indent: str = "  ") -> list[str]:
    width = _terminal_width()
    return textwrap.wrap(
        str(value), width=width, initial_indent=f"{indent}{label}: ",
        subsequent_indent=" " * (len(indent) + len(label) + 2),
        replace_whitespace=False, break_long_words=False, break_on_hyphens=False,
    ) or [f"{indent}{label}: "]


def _answer_lines(result: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    responder = result.get("served_by")
    path = result.get("path")
    if isinstance(responder, str):
        lines += _wrapped("responder", responder)
    if isinstance(path, list) and all(isinstance(part, str) for part in path):
        route = ([responder] if isinstance(responder, str) else []) + path
        lines += _wrapped("path", " -> ".join(route))
    if isinstance(result.get("source"), str):
        lines += _wrapped("files source", result["source"])
    sources = result.get("maps_sources")
    if isinstance(sources, list):
        if sources:
            lines += ["", _color("  places:", "1;36")]
        for index, item in enumerate(sources, 1):
            if not isinstance(item, dict):
                continue
            if isinstance(item.get("name"), str):
                lines += _wrapped(f"place {index}", item["name"])
            if isinstance(item.get("address"), str):
                lines += _wrapped("address", item["address"], indent="    ")
            if isinstance(item.get("google_maps_url"), str):
                lines += _wrapped("map", item["google_maps_url"], indent="    ")
    if isinstance(result.get("text"), str):
        lines += ["", _color("  answer:", "1;36")]
        width = _terminal_width()
        for paragraph in result["text"].splitlines():
            lines.append(textwrap.fill(
                paragraph, width=width, initial_indent="    ",
                subsequent_indent="    ", break_long_words=False,
                break_on_hyphens=False,
            ) if paragraph.strip() else "")
    return lines


def ask(session: Any, conversation_id: str, prompt: str) -> dict[str, Any]:
    """Wait at most 60 seconds locally; a timeout does not cancel the durable job."""
    payload = {"conversation_id": conversation_id, "prompt": prompt}
    return submit_and_wait(
        session, GROUP_ORCHESTRATOR, payload,
        idempotency_key=str(uuid.uuid4()), timeout_s=CLIENT_WAIT_SECONDS,
        sender=f"client#{os.environ.get('LBFT_INSTANCE', '1')}",
    )


def batch(session: Any) -> list[tuple[str, dict[str, Any] | Exception]]:
    """Run six independent questions concurrently, each with its own 60-second wait."""
    def one(question: str) -> tuple[str, dict[str, Any] | Exception]:
        try:
            return question, ask(session, uuid.uuid4().hex, question)
        except Exception as exc:
            return question, exc

    with ThreadPoolExecutor(max_workers=len(QUESTIONS)) as pool:
        return list(pool.map(one, QUESTIONS))


def show_answer(result: dict[str, Any]) -> None:
    _emit(_answer_lines(result))


class BackgroundClient:
    """Submit and poll each prompt independently, without blocking the input loop."""

    def __init__(self, session: Any):
        self.session = session
        self._condition = threading.Condition()
        self._pending = 0
        self._pool = ThreadPoolExecutor(max_workers=MAX_QUEUED_JOBS, thread_name_prefix="lbft-client")

    def submit(self, conversation_id: str, prompt: str) -> bool:
        with self._condition:
            if self._pending >= MAX_QUEUED_JOBS:
                _emit([_color("  Queue full: wait for a result before sending more.", "1;33")])
                return False
            self._pending += 1
            # Print before scheduling: a fast worker must not show its result
            # above the line that announces the request.
            _emit([_color("  → Sending", "36") + f"  {prompt}"])
            self._pool.submit(self._run_job, conversation_id, prompt)
        return True

    def _run_job(self, conversation_id: str, prompt: str) -> None:
        item_id: str | None = None
        try:
            receipt = self.session.submit_job(
                GROUP_ORCHESTRATOR, {"conversation_id": conversation_id, "prompt": prompt},
                idempotency_key=str(uuid.uuid4()),
            )
            item_id = receipt.item_id
            _emit([_color("  ✓ Job submitted", "36") + f"  {item_id}"])
            deadline = time.monotonic() + CLIENT_WAIT_SECONDS
            while True:
                status = self.session.durable_status(item_id=item_id)
                if status.state == "completed":
                    if not status.result_available or status.result is None:
                        raise JobFailed(f"job {item_id} completed without a result")
                    result = json.loads(status.result.body)
                    if not isinstance(result, dict):
                        raise JobFailed(f"job {item_id} returned a non-object result")
                    lines = [f"  Job: {item_id}", *_wrapped("Question", prompt), "", *_answer_lines(result)]
                    _emit(_section("✓ Job complete", lines, color="1;32"))
                    return
                if status.state in TERMINAL_STATES:
                    raise JobFailed(f"job {item_id} ended in {status.state}")
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"job {item_id} is still {status.state}; it may finish later")
                time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
        except Exception as exc:
            timed_out = isinstance(exc, TimeoutError)
            lines = ([f"  Job: {item_id}"] if item_id is not None else []) + [
                *_wrapped("Question", prompt),
                *_wrapped("Error", f"{type(exc).__name__}: {exc}"),
            ]
            if timed_out:
                lines.append("  The durable job may still finish after this local wait.")
            _emit(_section("◷ Wait timed out" if timed_out else "✗ Job failed", lines,
                           color="1;33" if timed_out else "1;31"))
        finally:
            with self._condition:
                self._pending -= 1
                self._condition.notify_all()

    def wait_all(self) -> None:
        with self._condition:
            while self._pending:
                self._condition.wait()

    @property
    def pending_count(self) -> int:
        with self._condition:
            return self._pending

    def close(self) -> None:
        self.wait_all()
        self._pool.shutdown(wait=True)


def interactive(session: Any, conversation_id: str | None = None, *, start_batch: bool = False) -> None:
    conversation_id = conversation_id or uuid.uuid4().hex
    _emit(_section("CYNAPSA  /  LB·FT", [
        f"  Conversation: {conversation_id}",
        "  Ask a question, or type new · wait · quit",
        "  Jobs run concurrently; use wait before a context-dependent follow-up.",
    ], color="1;36"))
    client = BackgroundClient(session)
    try:
        if start_batch:
            for question in QUESTIONS:
                client.submit(uuid.uuid4().hex, question)
        if sys.stdin.isatty():
            try:
                from prompt_toolkit import PromptSession
                from prompt_toolkit.patch_stdout import patch_stdout
            except ImportError:
                read_line, output_context = input, nullcontext()
            else:
                prompt_session = PromptSession()
                from prompt_toolkit.formatted_text import ANSI
                read_line = lambda prompt: prompt_session.prompt(ANSI(prompt))
                output_context = patch_stdout()
        else:
            # Piped input has no person to prompt; avoid printing a stray prompt
            # before an asynchronously completed result.
            read_line, output_context = lambda _prompt: input(""), nullcontext()
        with output_context:
            while True:
                try:
                    line = read_line(_color("cynapsa › ", "1;36")).strip()
                except (EOFError, KeyboardInterrupt):
                    print()
                    break
                if not line:
                    continue
                if line.lower() == "quit":
                    break
                if line.lower() == "wait":
                    pending = client.pending_count
                    if pending:
                        _emit([_color(f"  Waiting for {pending} pending job(s)...", "33")])
                    client.wait_all()
                    _emit([_color("  All pending jobs finished.", "32")])
                    continue
                if line.lower() == "new":
                    conversation_id = uuid.uuid4().hex
                    _emit([_color("  New conversation", "1;36") + f"  {conversation_id}"])
                    continue
                client.submit(conversation_id, line)
    finally:
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Cynapsa durable LB/FT demo client")
    parser.add_argument("--batch", action="store_true", help="run six independent jobs concurrently, then open the prompt")
    parser.add_argument("--enroll-only", action="store_true", help="create/reopen the client installation, then exit")
    parser.add_argument("--conversation-id", help="resume a previously printed conversation ID")
    args = parser.parse_args()
    if args.conversation_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.conversation_id):
        parser.error("--conversation-id must be 1-64 letters, digits, underscores or hyphens")
    session, label = connect("client")
    with session:
        with watch_network_events(session, label):
            print(f"[{label}] ready installation={session.installation_id}", flush=True)
            if not args.enroll_only:
                interactive(session, args.conversation_id, start_batch=args.batch)
