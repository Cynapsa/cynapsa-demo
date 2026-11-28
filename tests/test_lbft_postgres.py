"""Run with LBFT_TEST_DATABASE_URL to verify the real shared-store boundary."""

from __future__ import annotations

import json
import os
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lbft"))

from conversation_store import PostgresConversationStore  # noqa: E402
from agent_orchestrator import make_processor  # noqa: E402


@pytest.mark.skipif(not os.environ.get("LBFT_TEST_DATABASE_URL"), reason="no test PostgreSQL DSN")
def test_turns_survive_instance_replacement_and_concurrent_history_appends():
    dsn = os.environ["LBFT_TEST_DATABASE_URL"]
    first = PostgresConversationStore(dsn)
    first.initialize()
    key = "test-" + uuid.uuid4().hex

    def advance(previous):
        count = len(previous.get("history", [])) // 2 + 1
        return {"count": count}, [
            {"role": "user", "content": f"question {count}"},
            {"role": "assistant", "content": f"answer {count}"},
        ]

    assert first.run_turn(key, "job-" + key + "-1", advance) == {"count": 1}
    replacement = PostgresConversationStore(dsn)
    assert replacement.run_turn(key, "job-" + key + "-1", advance) == {"count": 1}

    both_computing = threading.Barrier(2, timeout=5)

    def concurrent(previous):
        both_computing.wait()
        return {"seen": len(previous["history"])}, [
            {"role": "user", "content": "concurrent question"},
            {"role": "assistant", "content": "concurrent answer"},
        ]

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(PostgresConversationStore(dsn).run_turn, key, f"job-{key}-{i}", concurrent)
            for i in (2, 3)
        ]
        assert [future.result()["seen"] for future in futures] == [2, 2]

    import psycopg
    with psycopg.connect(dsn) as conn:
        state = conn.execute(
            "SELECT state_json FROM lbft_conversations WHERE thread_key = %s", (key,)
        ).fetchone()[0]
    assert len(json.loads(state)["history"]) == 6


@pytest.mark.skipif(not os.environ.get("LBFT_TEST_DATABASE_URL"), reason="no test PostgreSQL DSN")
def test_one_orchestrator_can_process_six_distinct_conversations():
    store = PostgresConversationStore(os.environ["LBFT_TEST_DATABASE_URL"])
    store.initialize()
    barrier = threading.Barrier(6, timeout=5)

    prefix = uuid.uuid4().hex

    def run_one(index):
        key = f"{prefix}-{index}"

        def calculate(_previous):
            barrier.wait()
            return {"job": key}, [
                {"role": "user", "content": "question"},
                {"role": "assistant", "content": "answer"},
            ]

        return store.run_turn(key, f"job-{key}", calculate)

    with ThreadPoolExecutor(max_workers=6) as pool:
        replies = list(pool.map(run_one, range(6)))
    assert len(replies) == 6
    assert len({reply["job"] for reply in replies}) == 6


@pytest.mark.skipif(not os.environ.get("LBFT_TEST_DATABASE_URL"), reason="no test PostgreSQL DSN")
def test_orchestrator_runs_same_conversation_jobs_concurrently():
    dsn = os.environ["LBFT_TEST_DATABASE_URL"]
    store = PostgresConversationStore(dsn)
    store.initialize()
    barrier = threading.Barrier(2, timeout=5)
    seen_histories = []
    seen_lock = threading.Lock()

    class ConcurrentModel:
        def complete(self, messages, *, tools, tool_choice):
            with seen_lock:
                seen_histories.append([item["role"] for item in messages])
            barrier.wait()
            return {"content": f"answer to {messages[-1]['content']}"}

    process = make_processor(object(), store, ConcurrentModel())
    conversation = uuid.uuid4().hex

    def run_one(index):
        delivery = SimpleNamespace(item_id=f"job-{conversation}-{index}", from_agent_id="client@example")
        return process(delivery, {"conversation_id": conversation, "prompt": f"question {index}"})

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run_one, (1, 2)))
    assert {item["text"] for item in results} == {"answer to question 1", "answer to question 2"}
    assert seen_histories == [["developer", "user"], ["developer", "user"]]
