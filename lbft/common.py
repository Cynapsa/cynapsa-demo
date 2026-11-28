"""Native Cynapsa job helpers for the separate LB/FT demo mesh."""

from __future__ import annotations

import json
import os
import queue
import signal
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any

MESH_ID = "lb_and_ft_cynapsa_demo"
GROUP_ORCHESTRATOR = "f02fbb4f-9b12-4127-97f3-5d86c07311e3"
GROUP_FILES = "b52f72f0-bc8c-408c-80aa-fba6c251881a"
GROUP_MAPS = "6980ea3f-c61a-44c7-9912-3b1f2243fa10"
TOKEN_VARIABLES = {
    "client": "LBFT_TOKEN_CLIENT",
    "orchestrator": "LBFT_TOKEN_ORCHESTRATOR",
    "files": "LBFT_TOKEN_FILES",
    "maps": "LBFT_TOKEN_MAPS",
}
TERMINAL_STATES = frozenset({"completed", "failed", "outcome_unknown", "expired", "cancelled"})
GROUP_NAMES = {
    GROUP_ORCHESTRATOR: "orchestrator",
    GROUP_FILES: "files",
    GROUP_MAPS: "maps",
}


class JobFailed(RuntimeError):
    pass


class PermanentJobError(ValueError):
    """Invalid application input; repeating the job cannot repair it."""


def connect(role: str):
    import cynapsa

    instance = os.environ.get("LBFT_INSTANCE", "1")
    if not instance.isascii() or not instance.isalnum() or len(instance) > 32:
        raise ValueError("LBFT_INSTANCE must be 1-32 ASCII letters or digits")
    label = f"{role}#{instance}"
    print(f"[cynapsa] {label} authenticating mesh={MESH_ID}", flush=True)
    try:
        session = cynapsa.connect(
            mesh_id=MESH_ID,
            enrollment_token=os.environ.get(TOKEN_VARIABLES[role]) or None,
            profile_id=f"lbft-{role}-{instance}",
        )
    except Exception as exc:
        print(f"[cynapsa] {label} authentication failed: {type(exc).__name__}: {exc}", flush=True)
        raise
    print(f"[cynapsa] {label} authenticated; mesh access accepted mesh={MESH_ID}", flush=True)
    return session, label


@contextmanager
def watch_network_events(session: Any, label: str):
    """Report only real SDK/Core state and authority events, never inferred peer checks."""
    stop = threading.Event()

    def consume() -> None:
        while not stop.is_set():
            try:
                event = session.next_event(timeout=1)
            except queue.Empty:
                event = None
            except Exception:
                if stop.is_set():
                    return
                stop.wait(0.2)
                continue
            if event is not None:
                name, payload = event.event_name, event.payload
                if name in {"session.state_changed", "connectivity.state_changed"} and payload.previous != payload.current:
                    print(f"[cynapsa] {label} {name}: {payload.previous} -> {payload.current}", flush=True)
                elif name in {"peer.authorized", "peer.rejected", "peer.revoked",
                              "peer.reachable", "peer.unreachable"}:
                    print(f"[cynapsa] {label} {name} peer={payload.peer}", flush=True)
                elif name == "core.error":
                    print(f"[cynapsa] {label} core.error code={payload.error.code} stage={payload.error.stage}", flush=True)

    thread = threading.Thread(target=consume, name=f"lbft-events-{label}", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=2)


def submit_and_wait(
    session: Any,
    group_id: str,
    payload: dict[str, Any],
    *,
    idempotency_key: str,
    timeout_s: float = 180,
    poll_s: float = 0.5,
    sender: str = "orchestrator",
) -> dict[str, Any]:
    """Wait locally for a durable result; timing out does not cancel the job."""
    receipt = session.submit_job(group_id, payload, idempotency_key=idempotency_key)
    destination = GROUP_NAMES.get(group_id, group_id)
    print(f"[cynapsa] {sender} job submitted to {destination} job={receipt.item_id} content={json.dumps(payload, ensure_ascii=False)}", flush=True)
    deadline = time.monotonic() + timeout_s
    while True:
        status = session.durable_status(item_id=receipt.item_id)
        if status.state == "completed":
            if not status.result_available or status.result is None:
                raise JobFailed(f"job {receipt.item_id} completed without a result")
            result = json.loads(status.result.body)
            if not isinstance(result, dict):
                raise JobFailed(f"job {receipt.item_id} returned a non-object result")
            print(f"[cynapsa] {sender} job result received from {result.get('served_by', destination)} job={receipt.item_id} content={json.dumps(result, ensure_ascii=False)}", flush=True)
            return result
        if status.state in TERMINAL_STATES:
            raise JobFailed(f"job {receipt.item_id} ended in {status.state}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"job {receipt.item_id} is still {status.state}; it may finish later")
        time.sleep(min(poll_s, max(0.0, deadline - time.monotonic())))


def serve(
    role: str,
    group_id: str,
    build_processor: Callable[[Any], Callable[[Any, dict[str, Any]], dict[str, Any]]],
    *,
    capacity: int = 1,
) -> None:
    """Keep a worker registered; each delivery must be completed or failed."""
    session, label = connect(role)
    if type(capacity) is not int or not 1 <= capacity <= 32:
        raise ValueError("capacity must be an integer from 1 to 32")
    process = build_processor(session)
    stop = threading.Event()

    def on_job(delivery: Any) -> None:
        try:
            try:
                request = json.loads(delivery.payload.body)
            except (ValueError, UnicodeError) as exc:
                raise PermanentJobError("job payload must be valid JSON") from exc
            if not isinstance(request, dict):
                raise PermanentJobError("job payload must be an object")
            print(f"[cynapsa] {label} job received from {delivery.from_agent_id} job={delivery.item_id} attempt={delivery.attempt} content={json.dumps(request, ensure_ascii=False)}", flush=True)
            result = process(delivery, request)
            if not isinstance(result, dict):
                raise RuntimeError("worker returned a non-object result")
        except PermanentJobError as exc:
            print(f"[{label}] invalid job {delivery.item_id}: {exc}", flush=True)
            delivery.fail("failed")
            return
        except Exception as exc:
            print(f"[{label}] job {delivery.item_id} failed: {type(exc).__name__} code={getattr(exc, 'code', 'n/a')}: {exc}", flush=True)
            # The broker may deliver this same job again to another instance.
            delivery.fail("retry")
            return
        # Completion may have committed even if the response is lost. Do not
        # issue a contradictory fail; the claim lease/retry handles uncertainty.
        try:
            response = {"served_by": label, **result}
            delivery.complete(response)
            print(f"[cynapsa] {label} job result sent to {delivery.from_agent_id} job={delivery.item_id} content={json.dumps(response, ensure_ascii=False)}", flush=True)
        except Exception as exc:
            print(f"[{label}] completion uncertain for {delivery.item_id}: {exc}", flush=True)

    with session:
        with watch_network_events(session, label):
            deadline = time.monotonic() + 30 * 60
            while True:
                try:
                    registration = session.on_job(group_id, on_job, capacity=capacity)
                    break
                except Exception as exc:
                    if time.monotonic() >= deadline:
                        raise
                    print(f"[{label}] registration pending ({type(exc).__name__} code={getattr(exc, 'code', 'n/a')}: {exc}); retrying", flush=True)
                    time.sleep(15)

            def request_stop(_signum: int, _frame: Any) -> None:
                stop.set()

            signal.signal(signal.SIGTERM, request_stop)
            signal.signal(signal.SIGINT, request_stop)
            print(f"[{label}] ready installation={session.installation_id}", flush=True)
            try:
                stop.wait()
            finally:
                registration.close()
