"""Shared, transactional conversation memory for load-balanced orchestrators."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from typing import Any


def conversation_key(mesh_id: str, sender_agent_id: str, conversation_id: str) -> str:
    if not all(isinstance(value, str) and value for value in (mesh_id, sender_agent_id, conversation_id)):
        raise ValueError("mesh, authenticated sender, and conversation ID are required")
    value = json.dumps([mesh_id, sender_agent_id, conversation_id], separators=(",", ":"))
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class PostgresConversationStore:
    """Run turns concurrently; atomically append completed turns to shared history.

    Concurrent turns may read the same initial history and commit in completion
    order. A follow-up that needs an earlier answer must wait for that job.
    """

    MAX_HISTORY_MESSAGES = 16

    def __init__(self, dsn: str):
        if not dsn:
            raise ValueError("LBFT_DATABASE_URL is required for shared memory")
        self.dsn = dsn

    def initialize(self) -> None:
        import psycopg

        with psycopg.connect(self.dsn) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS lbft_conversations (
                    thread_key text PRIMARY KEY,
                    state_json text NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS lbft_turns (
                    job_id text PRIMARY KEY,
                    thread_key text NOT NULL REFERENCES lbft_conversations(thread_key),
                    result_json text NOT NULL
                )
            """)

    def run_turn(
        self,
        thread_key: str,
        job_id: str,
        calculate: Callable[[dict[str, Any]], tuple[dict[str, Any], list[dict[str, str]]]],
    ) -> dict[str, Any]:
        """Compute without a row lock, then commit the result and history together.

        A redelivery after commit returns the saved result. Concurrent retries
        before commit can repeat the model call; only one result is persisted.
        """
        import psycopg

        with psycopg.connect(self.dsn) as conn:
            conn.execute(
                "INSERT INTO lbft_conversations(thread_key, state_json) "
                "VALUES (%s, %s) ON CONFLICT (thread_key) DO NOTHING",
                (thread_key, "{}"),
            )
            saved = conn.execute(
                "SELECT result_json FROM lbft_turns WHERE job_id = %s AND thread_key = %s",
                (job_id, thread_key),
            ).fetchone()
            if saved:
                return json.loads(saved[0])
            row = conn.execute(
                "SELECT state_json FROM lbft_conversations WHERE thread_key = %s",
                (thread_key,),
            ).fetchone()
            state = json.loads(row[0])

        result, appended = calculate(state)
        if not isinstance(result, dict) or not isinstance(appended, list) or len(appended) != 2:
            raise ValueError("a completed turn must return a result and two history entries")
        if any(not isinstance(entry, dict) or set(entry) != {"role", "content"}
               or not isinstance(entry["content"], str) for entry in appended):
            raise ValueError("invalid conversation history entry")

        with psycopg.connect(self.dsn) as conn:
            row = conn.execute(
                "SELECT state_json FROM lbft_conversations WHERE thread_key = %s FOR UPDATE",
                (thread_key,),
            ).fetchone()
            saved = conn.execute(
                "SELECT result_json FROM lbft_turns WHERE job_id = %s AND thread_key = %s",
                (job_id, thread_key),
            ).fetchone()
            if saved:
                return json.loads(saved[0])
            latest = json.loads(row[0])
            history = latest.get("history") or []
            if not isinstance(history, list):
                raise ValueError("invalid stored conversation history")
            latest["history"] = (history + appended)[-self.MAX_HISTORY_MESSAGES:]
            conn.execute(
                "UPDATE lbft_conversations SET state_json = %s WHERE thread_key = %s",
                (json.dumps(latest), thread_key),
            )
            conn.execute(
                "INSERT INTO lbft_turns(job_id, thread_key, result_json) VALUES (%s, %s, %s)",
                (job_id, thread_key, json.dumps(result)),
            )
            return result
