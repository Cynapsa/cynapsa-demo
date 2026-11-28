"""Credential-free tests for the additive durable-job demo."""

from __future__ import annotations

import json
import queue
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lbft"))

from agent_files import make_processor as files_processor  # noqa: E402
from agent_maps import make_processor as maps_processor  # noqa: E402
from agent_orchestrator import make_processor as orchestrator_processor  # noqa: E402
from agent_client import BackgroundClient, QUESTIONS, _color, ask, batch, interactive, show_answer  # noqa: E402
import agent_client  # noqa: E402
from common import GROUP_FILES, GROUP_MAPS, GROUP_ORCHESTRATOR, JobFailed, PermanentJobError, submit_and_wait, watch_network_events  # noqa: E402
from conversation_store import conversation_key  # noqa: E402
from model_client import ModelClient, ModelError  # noqa: E402
from maps.places import GooglePlaces  # noqa: E402


class FakeSession:
    def __init__(self):
        self.submissions = []
        self.statuses = []
        self.status_queries = []

    def submit_job(self, group_id, payload, *, idempotency_key):
        self.submissions.append((group_id, payload, idempotency_key))
        return SimpleNamespace(item_id=f"job-{len(self.submissions)}")

    def durable_status(self, *, item_id):
        self.status_queries.append(item_id)
        return self.statuses.pop(0)


def receipt(state, result=None):
    return SimpleNamespace(
        state=state, attempts=1, result_available=result is not None,
        result=SimpleNamespace(body=json.dumps(result).encode()) if result is not None else None,
    )


def test_submit_waits_for_result_not_only_custody():
    session = FakeSession()
    session.statuses = [receipt("pending"), receipt("claimed"), receipt("completed", {"answer": "yes"})]
    assert submit_and_wait(session, "group", {"x": 1}, idempotency_key="same", poll_s=0) == {"answer": "yes"}
    assert session.submissions == [("group", {"x": 1}, "same")]


def test_submit_reports_terminal_failure():
    session = FakeSession()
    session.statuses = [receipt("failed")]
    with pytest.raises(JobFailed, match="ended in failed"):
        submit_and_wait(session, "group", {}, idempotency_key="same", poll_s=0)


def test_client_timeout_does_not_cancel_job(monkeypatch, capsys):
    session = FakeSession()
    session.statuses = [receipt("pending"), receipt("pending")]
    clock = iter([0.0, 60.0])
    monkeypatch.setattr("common.time.monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError, match="still pending"):
        submit_and_wait(session, GROUP_ORCHESTRATOR, {"wish": "coffee"},
                        idempotency_key="same", timeout_s=60, poll_s=0)
    assert session.status_queries == ["job-1"]
    assert not hasattr(session, "cancel_job")


def test_job_logs_real_submission_and_completed_result(capsys):
    session = FakeSession()
    session.statuses = [receipt("completed", {"served_by": "maps#2", "venue": "demo cafe"})]
    submit_and_wait(session, GROUP_MAPS, {"wish": "coffee"}, idempotency_key="same",
                    sender="orchestrator#1", poll_s=0)
    output = capsys.readouterr().out
    assert "job submitted to maps job=job-1" in output
    assert 'content={"wish": "coffee"}' in output
    assert "job result received from maps#2 job=job-1" in output
    assert "peer.authorized" not in output


def test_client_job_log_uses_selected_installation(monkeypatch, capsys):
    monkeypatch.setenv("LBFT_INSTANCE", "2")
    session = FakeSession()
    session.statuses = [receipt("completed", {"served_by": "orchestrator#1", "text": "ok"})]
    result = ask(session, "chat", "hello")
    assert result["text"] == "ok"
    assert "[cynapsa] client#2 job submitted" in capsys.readouterr().out


def test_files_and_maps_graphs():
    model = ScriptedModel(
        {"content": "Guy lives in Fort Lauderdale, Florida (file1.txt:4)."},
        {"content": "The file does not contain that information."},
    )
    files = files_processor(model=model)
    assert files(None, {"question": "Where does Guy live?"}) == {
        "answer": "Guy lives in Fort Lauderdale, Florida (file1.txt:4).", "source": "file1.txt"
    }
    assert files(None, {"question": "What is in another file?"})["answer"] == (
        "The file does not contain that information.")
    assert len(model.requests) == 2
    assert model.requests[0][1:] == (None, None)
    assert "only data source" in model.requests[0][0][0]["content"]
    assert "file1.txt:5: Guy's dog is named Pixel." in model.requests[0][0][1]["content"]
    with pytest.raises(PermanentJobError, match="question"):
        files(None, {"user": "Guy"})


def test_maps_searches_real_places_for_unrestricted_activity():
    class FakePlaces:
        def __init__(self):
            self.queries = []

        def search(self, query):
            self.queries.append(query)
            return {"places": [{"id": "place-1", "name": "iFLY Miami Indoor Skydiving",
                                "address": "Miami, FL", "google_maps_url": "https://maps.example/ifly"}]}

    places = FakePlaces()
    model = ScriptedModel(
        {"content": None, "tool_calls": [tool_call("search_places", {"query": "indoor skydiving in Miami"}, "search-1")]},
        {"content": "Try iFLY Miami Indoor Skydiving: https://maps.example/ifly"},
    )
    maps = maps_processor(delay_s=0, model=model, places=places)
    result = maps(None, {"question": "Where can I do indoor skydiving in Miami?"})
    assert places.queries == ["indoor skydiving in Miami"]
    assert result["answer"].startswith("Try iFLY")
    assert result["sources"][0]["google_maps_url"] == "https://maps.example/ifly"
    with pytest.raises(PermanentJobError, match="question"):
        maps(None, {"location": "Miami", "wish": "skiing"})


def test_maps_worker_can_process_three_jobs_at_once():
    barrier = threading.Barrier(3, timeout=5)

    class ConcurrentModel:
        def complete(self, messages, *, tools, tool_choice):
            if tool_choice == "required":
                barrier.wait()
                return {"content": None, "tool_calls": [tool_call(
                    "search_places", {"query": messages[1]["content"]},
                    threading.current_thread().name,
                )]}
            return {"content": "A place was found."}

    class FakePlaces:
        def search(self, query):
            return {"places": [{"id": query, "name": query,
                                "google_maps_url": "https://maps.example/place"}]}

    worker = maps_processor(delay_s=0, model=ConcurrentModel(), places=FakePlaces())
    with ThreadPoolExecutor(max_workers=3) as pool:
        answers = list(pool.map(lambda index: worker(None, {"question": f"place {index}"}), range(3)))
    assert [answer["answer"] for answer in answers] == ["A place was found."] * 3


def test_files_worker_reads_changed_txt_file_each_job(tmp_path):
    database = tmp_path / "people.txt"
    database.write_text("Guy lives in Miami, Florida.\n", encoding="utf-8")
    model = ScriptedModel(
        {"content": "Guy lives in Miami, Florida (people.txt:1)."},
        {"content": "Guy lives in Orlando, Florida (people.txt:1)."},
    )
    worker = files_processor(database, model=model)
    assert worker(None, {"question": "Where does Guy live?"}) == {
        "answer": "Guy lives in Miami, Florida (people.txt:1).", "source": "people.txt"}
    database.write_text("Guy lives in Orlando, Florida.\n", encoding="utf-8")
    assert worker(None, {"question": "Where does Guy live?"}) == {
        "answer": "Guy lives in Orlando, Florida (people.txt:1).", "source": "people.txt"}
    assert "Miami, Florida" in model.requests[0][0][1]["content"]
    assert "Orlando, Florida" in model.requests[1][0][1]["content"]


def test_files_worker_answers_general_file_questions_and_requires_model_text():
    model = ScriptedModel(
        {"content": "Guy's dog is Pixel (file1.txt:5)."},
        {"content": "The file says he prefers meetings before 11 AM (file1.txt:8)."},
        {"content": None},
    )
    worker = files_processor(model=model)
    assert "Pixel" in worker(None, {"question": "What is Guy's dog's name?"})["answer"]
    assert "11 AM" in worker(None, {"question": "When does Guy prefer meetings?"})["answer"]
    with pytest.raises(RuntimeError, match="no answer"):
        worker(None, {"question": "Where does Guy live?"})


def test_client_asks_and_waits_up_to_60_seconds(monkeypatch):
    session = FakeSession()
    session.statuses = [receipt("completed", {"text": "answer", "served_by": "orchestrator#2"})]
    assert ask(session, "chat", "Where can Guy get coffee?")["text"] == "answer"
    assert session.submissions[0][:2] == (GROUP_ORCHESTRATOR, {
        "conversation_id": "chat", "prompt": "Where can Guy get coffee?",
    })
    assert session.status_queries == ["job-1"]


def test_answer_shows_worker_path(capsys):
    show_answer({
        "served_by": "orchestrator#1", "path": ["files#1", "maps#2"],
        "source": "file1.txt:4", "text": "guy can have dinner",
    })
    output = capsys.readouterr().out
    assert "orchestrator#1 -> files#1 -> maps#2" in output
    assert "files source: file1.txt:4" in output
    assert "answer:\n    guy can have dinner" in output


def test_client_result_is_a_separate_readable_block(capsys):
    session = FakeSession()
    session.statuses = [receipt("completed", {
        "served_by": "orchestrator#2", "path": ["files#1", "maps#3"],
        "source": "file1.txt:4", "text": "Try a cafe in Fort Lauderdale.",
    })]
    client = BackgroundClient(session)
    try:
        assert client.submit("chat", "Find coffee near Guy")
        client.wait_all()
    finally:
        client.close()
    output = capsys.readouterr().out
    assert output.index("Sending") < output.index("Job submitted") < output.index("Job complete")
    assert "  ✓ Job complete" in output
    assert "  Question: Find coffee near Guy" in output
    assert "orchestrator#2 -> files#1 -> maps#3" in output
    assert "answer:\n    Try a cafe in Fort Lauderdale." in output
    assert output.count("─") >= 20


def test_client_timeout_says_durable_job_may_continue(monkeypatch, capsys):
    monkeypatch.setattr("agent_client.CLIENT_WAIT_SECONDS", 0)
    session = FakeSession()
    session.statuses = [receipt("pending")]
    client = BackgroundClient(session)
    try:
        assert client.submit("chat", "Where is Guy?")
        client.wait_all()
    finally:
        client.close()
    output = capsys.readouterr().out
    assert "Wait timed out" in output
    assert "Job: job-1" in output
    assert "durable job may still finish" in output
    assert not hasattr(session, "cancel_job")


def test_terminal_colors_respect_no_color(monkeypatch):
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
    monkeypatch.delenv("NO_COLOR", raising=False)
    assert _color("Job complete", "1;32") == "\033[1;32mJob complete\033[0m"
    monkeypatch.setenv("NO_COLOR", "1")
    assert _color("Job complete", "1;32") == "Job complete"


def test_colored_background_output_uses_prompt_toolkit_renderer(monkeypatch):
    class StdoutProxy:
        pass

    rendered = []
    toolkit = ModuleType("prompt_toolkit")
    toolkit.print_formatted_text = lambda value, *, flush: rendered.append((value, flush))
    formatted = ModuleType("prompt_toolkit.formatted_text")
    formatted.ANSI = lambda value: value
    patch_stdout = ModuleType("prompt_toolkit.patch_stdout")
    patch_stdout.StdoutProxy = StdoutProxy
    monkeypatch.setitem(sys.modules, "prompt_toolkit", toolkit)
    monkeypatch.setitem(sys.modules, "prompt_toolkit.formatted_text", formatted)
    monkeypatch.setitem(sys.modules, "prompt_toolkit.patch_stdout", patch_stdout)
    monkeypatch.setattr(agent_client, "sys", SimpleNamespace(stdout=StdoutProxy()))

    agent_client._emit(["\033[1;32mJob complete\033[0m", "answer: ready"])

    assert rendered == [("\033[1;32mJob complete\033[0m\nanswer: ready", True)]


def test_interactive_dispatches_followups_without_waiting(monkeypatch, capsys):
    session = FakeSession()
    completed = receipt("completed", {
        "served_by": "orchestrator#1", "path": ["files#1", "maps#1"],
        "source": "file1.txt:4", "text": "answer",
    })
    session.statuses = [completed, completed]
    commands = iter(["Where can Guy get coffee?", "What about dinner?", "quit"])
    monkeypatch.setattr("builtins.input", lambda _prompt: next(commands))
    interactive(session)
    assert len(session.submissions) == 2
    assert {item[1]["prompt"] for item in session.submissions} == {
        "Where can Guy get coffee?", "What about dinner?",
    }
    assert session.submissions[0][1]["conversation_id"] == session.submissions[1][1]["conversation_id"]
    assert sorted(session.status_queries) == ["job-1", "job-2"]
    assert "answer:\n    answer" in capsys.readouterr().out


def test_background_client_accepts_followup_before_first_result(capsys):
    first_polling = threading.Event()
    second_submitted = threading.Event()
    release_first = threading.Event()

    class SlowSession(FakeSession):
        def submit_job(self, group_id, payload, *, idempotency_key):
            result = super().submit_job(group_id, payload, idempotency_key=idempotency_key)
            if payload["prompt"] == "second":
                second_submitted.set()
            return result

        def durable_status(self, *, item_id):
            if item_id == "job-1":
                first_polling.set()
                assert release_first.wait(2)
            return receipt("completed", {"text": item_id, "served_by": "orchestrator#1"})

    session = SlowSession()
    client = BackgroundClient(session)
    try:
        assert client.submit("chat", "first")
        assert first_polling.wait(2)
        assert client.submit("chat", "second")
        assert second_submitted.wait(2)
        assert [item[1]["prompt"] for item in session.submissions] == ["first", "second"]
        release_first.set()
        client.wait_all()
        assert "Job complete" in capsys.readouterr().out
    finally:
        release_first.set()
        client.close()


def test_background_client_runs_new_conversation_while_first_is_pending():
    first_polling = threading.Event()
    second_submitted = threading.Event()
    release_first = threading.Event()

    class ParallelSession(FakeSession):
        def submit_job(self, group_id, payload, *, idempotency_key):
            with self._lock:
                result = super().submit_job(group_id, payload, idempotency_key=idempotency_key)
            if payload["conversation_id"] == "new":
                second_submitted.set()
            return result

        def durable_status(self, *, item_id):
            if item_id == "job-1":
                first_polling.set()
                assert release_first.wait(2)
            return receipt("completed", {"text": "ok"})

        def __init__(self):
            super().__init__()
            self._lock = threading.Lock()

    session = ParallelSession()
    client = BackgroundClient(session)
    try:
        client.submit("old", "first")
        assert first_polling.wait(2)
        client.submit("new", "second")
        assert second_submitted.wait(2)
    finally:
        release_first.set()
        client.close()


def test_background_client_failure_does_not_cancel_other_jobs(capsys):
    first_polling = threading.Event()
    release_first = threading.Event()

    class FailedSession(FakeSession):
        def durable_status(self, *, item_id):
            if item_id == "job-1":
                first_polling.set()
                assert release_first.wait(2)
                return receipt("failed")
            return receipt("completed", {"text": "follow-up finished"})

    session = FailedSession()
    client = BackgroundClient(session)
    try:
        client.submit("chat", "first")
        assert first_polling.wait(2)
        client.submit("chat", "follow-up")
        release_first.set()
        client.wait_all()
        assert len(session.submissions) == 2
        output = capsys.readouterr().out
        assert "Job failed" in output
        assert "Job complete" in output
        assert "follow-up finished" in output
    finally:
        release_first.set()
        client.close()


def test_client_batch_waits_concurrently_for_six_jobs(monkeypatch):
    lock = threading.Lock()
    active = peak = 0
    seen = []

    def fake_ask(_session, conversation_id, prompt):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            seen.append((conversation_id, prompt))
        time.sleep(0.02)
        with lock:
            active -= 1
        return {"text": prompt, "conversation_id": conversation_id}

    monkeypatch.setattr("agent_client.ask", fake_ask)
    saved = batch(object())
    assert len(saved) == len(QUESTIONS)
    assert all(isinstance(result, dict) for _, result in saved)
    assert len(seen) == len(QUESTIONS) == 6
    assert len({conversation_id for conversation_id, _ in seen}) == 6
    assert peak >= 3


class FakeSharedStore:
    def __init__(self):
        self.states = {}
        self.turns = {}

    def run_turn(self, key, item_id, calculate):
        if item_id in self.turns:
            return self.turns[item_id]
        result, appended = calculate(self.states.get(key, {}))
        history = self.states.get(key, {}).get("history", [])
        self.states[key] = {"history": (history + appended)[-16:]}
        self.turns[item_id] = result
        return result


def tool_call(name, arguments, call_id):
    return {"id": call_id, "type": "function", "function": {
        "name": name, "arguments": json.dumps(arguments),
    }}


class ScriptedModel:
    def __init__(self, *answers):
        self.answers = list(answers)
        self.requests = []

    def complete(self, messages, *, tools=None, tool_choice=None):
        self.requests.append((messages, tools, tool_choice))
        return self.answers.pop(0)


def test_model_routes_files_then_maps_and_shares_conversation_across_instances(monkeypatch):
    monkeypatch.setenv("LBFT_INSTANCE", "1")
    store = FakeSharedStore()
    calls = []

    def fake_submit(_session, group, payload, *, idempotency_key, timeout_s, sender):
        calls.append((group, payload, idempotency_key))
        if group == GROUP_FILES:
            return {"answer": "Guy lives in Fort Lauderdale, Florida (file1.txt:4).",
                    "source": "file1.txt", "served_by": "files#1"}
        if group == GROUP_MAPS:
            return {"answer": "Try a cafe near Las Olas Boulevard.", "sources": [], "served_by": "maps#2"}
        raise AssertionError("wrong group")

    monkeypatch.setattr("agent_orchestrator.submit_and_wait", fake_submit)
    first_model = ScriptedModel(
        {"content": None, "tool_calls": [tool_call("ask_files_agent", {
            "question": "Where does Guy live?"}, "call-files")]},
        {"content": None, "tool_calls": [tool_call("ask_maps_agent", {
            "question": "Find a cafe near Guy's home in Fort Lauderdale, Florida",
        }, "call-maps")]},
        {"content": "Guy lives in Fort Lauderdale, Florida (file1.txt:4). Try a cafe near Las Olas Boulevard."},
    )
    first = orchestrator_processor(object(), store, first_model)
    delivery1 = SimpleNamespace(item_id="job-1", from_agent_id="client@example")
    answer1 = first(delivery1, {"conversation_id": "chat-a", "prompt": "Find a cafe near Guy's home"})
    assert "Fort Lauderdale" in answer1["text"]
    assert answer1["source"] == "file1.txt"
    assert answer1["served_by"] == "orchestrator#1"
    assert answer1["path"] == ["files#1", "maps#2"]
    assert [group for group, _, _ in calls] == [GROUP_FILES, GROUP_MAPS]
    assert calls[0][1] == {"question": "Where does Guy live?"}
    assert first_model.requests[1][0][-1]["role"] == "tool"
    assert "Fort Lauderdale" in first_model.requests[1][0][-1]["content"]

    # A different worker receives the next turn and uses shared conversation history.
    monkeypatch.setenv("LBFT_INSTANCE", "2")
    second_model = ScriptedModel(
        {"content": None, "tool_calls": [tool_call("ask_maps_agent", {
            "question": "Find dinner in Fort Lauderdale, Florida",
        }, "call-dinner")]},
        {"content": "For dinner in Fort Lauderdale, try a restaurant near downtown."},
    )
    second = orchestrator_processor(object(), store, second_model)
    delivery2 = SimpleNamespace(item_id="job-2", from_agent_id="client@example")
    answer2 = second(delivery2, {"conversation_id": "chat-a", "prompt": "What about dinner?"})
    assert "Fort Lauderdale" in answer2["text"]
    assert answer2["served_by"] == "orchestrator#2"
    assert answer2["path"] == ["maps#2"]
    assert second_model.requests[0][0][-2]["content"] == answer1["text"]
    before = len(calls)
    monkeypatch.setenv("LBFT_INSTANCE", "3")
    retry_on_another_instance = orchestrator_processor(object(), store, ScriptedModel())
    assert retry_on_another_instance(delivery2, {"conversation_id": "chat-a", "prompt": "What about dinner?"}) == answer2
    assert len(calls) == before
    assert calls[-1][2].startswith("job-2:0:")


def test_indoor_skydiving_goes_to_maps_and_returns_source(monkeypatch, capsys):
    calls = []
    place = {"id": "place-1", "name": "iFLY Miami Indoor Skydiving",
             "google_maps_url": "https://maps.example/ifly"}

    def fake_submit(_session, group, payload, **_kwargs):
        calls.append((group, payload))
        return {"answer": "Try iFLY Miami Indoor Skydiving", "sources": [place],
                "attribution": "Google Maps", "served_by": "maps#3"}

    monkeypatch.setattr("agent_orchestrator.submit_and_wait", fake_submit)
    model = ScriptedModel(
        {"content": None, "tool_calls": [tool_call("ask_maps_agent", {
            "question": "Find indoor skydiving in Miami",
        }, "skydiving-search")]},
        {"content": "You can try iFLY Miami Indoor Skydiving."},
    )
    worker = orchestrator_processor(object(), FakeSharedStore(), model)
    result = worker(SimpleNamespace(item_id="job-skydiving", from_agent_id="client@example"), {
        "conversation_id": "skydiving", "prompt": "Where can I do indoor skydiving in Miami?",
    })
    assert calls == [(GROUP_MAPS, {"question": "Find indoor skydiving in Miami"})]
    assert result["path"] == ["maps#3"]
    assert result["maps_sources"] == [place]
    show_answer(result)
    output = capsys.readouterr().out
    assert "place 1: iFLY Miami Indoor Skydiving" in output
    assert "map: https://maps.example/ifly" in output


def test_model_can_answer_directly_or_call_only_files(monkeypatch):
    store = FakeSharedStore()
    called = []

    def fake_submit(_session, group, payload, **_kwargs):
        called.append(group)
        assert payload == {"question": "What is Guy's dog's name?"}
        return {"answer": "Guy's dog is named Pixel (file1.txt:5).",
                "source": "file1.txt", "served_by": "files#1"}

    monkeypatch.setattr("agent_orchestrator.submit_and_wait", fake_submit)
    direct = orchestrator_processor(object(), store, ScriptedModel({"content": "I help route demo questions."}))
    delivery = SimpleNamespace(item_id="job-direct", from_agent_id="client@example")
    assert direct(delivery, {"conversation_id": "direct", "prompt": "What is your job?"})["path"] == []
    assert called == []

    files_model = ScriptedModel(
        {"content": None, "tool_calls": [tool_call("ask_files_agent", {
            "question": "What is Guy's dog's name?"}, "files-only")]},
        {"content": "Guy's dog is named Pixel (file1.txt:5)."},
    )
    files = orchestrator_processor(object(), store, files_model)
    answer = files(SimpleNamespace(item_id="job-files", from_agent_id="client@example"),
                   {"conversation_id": "files", "prompt": "What is Guy's dog's name?"})
    assert answer["path"] == ["files#1"]
    assert "Pixel" in answer["text"]
    assert called == [GROUP_FILES]


def test_model_tool_arguments_are_validated_before_remote_job(monkeypatch):
    called = []
    monkeypatch.setattr("agent_orchestrator.submit_and_wait", lambda *_args, **_kwargs: called.append(1))
    model = ScriptedModel({"content": None, "tool_calls": [
        tool_call("ask_maps_agent", {"question": ["coffee"]}, "bad"),
    ]})
    worker = orchestrator_processor(object(), FakeSharedStore(), model)
    with pytest.raises(RuntimeError, match="invalid tool arguments"):
        worker(SimpleNamespace(item_id="job-bad", from_agent_id="client@example"),
               {"conversation_id": "bad", "prompt": "Find coffee near Guy"})
    assert called == []


def test_conversation_identity_separates_senders_and_meshes():
    assert conversation_key("mesh1", "alice", "chat") != conversation_key("mesh1", "bob", "chat")
    assert conversation_key("mesh1", "alice", "chat") != conversation_key("mesh2", "alice", "chat")


def test_model_client_sends_tool_schema_and_hides_upstream_error():
    observed = []

    def respond(request):
        observed.append(request)
        return httpx.Response(200, json={"choices": [{"message": {"content": "Hello."}}]})

    client = ModelClient("test-key\n", base_url="https://api.example.test", model="demo-model",
                         transport=httpx.MockTransport(respond))
    assert client.complete([{"role": "user", "content": "hi"}], tools=[], tool_choice="auto") == {
        "content": "Hello.",
    }
    assert observed[0].url == "https://api.example.test/v1/chat/completions"
    assert observed[0].headers["authorization"] == "Bearer test-key"
    assert json.loads(observed[0].content)["tool_choice"] == "auto"
    assert json.loads(observed[0].content)["parallel_tool_calls"] is False
    assert client.complete([{"role": "user", "content": "another question"}]) == {"content": "Hello."}
    assert "tools" not in json.loads(observed[1].content)
    assert "tool_choice" not in json.loads(observed[1].content)
    assert "parallel_tool_calls" not in json.loads(observed[1].content)

    denied = ModelClient("test-key", base_url="https://api.example.test", model="demo-model",
                         transport=httpx.MockTransport(lambda _request: httpx.Response(401, text="private detail")))
    with pytest.raises(ModelError, match="HTTP 401") as error:
        denied.complete([], tools=[], tool_choice="auto")
    assert "private detail" not in str(error.value)


def test_places_key_strips_secret_manager_newline():
    places = GooglePlaces("test-places-key\n")
    try:
        assert places._headers("places.id")["X-Goog-Api-Key"] == "test-places-key"
    finally:
        places.close()
    with pytest.raises(ValueError, match="API key is required"):
        GooglePlaces(" \n")
