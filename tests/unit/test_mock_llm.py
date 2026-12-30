"""Mock LLM: determinism, deterministic faults, fault control plane, drop-after-N (no network)."""

from __future__ import annotations

import asyncio
import json
import math
import time
from typing import Any

import httpx
import pytest
from starlette.types import Message

from llmgw.mock_llm.app import StreamDropError, create_mock_app
from llmgw.mock_llm.content import completion_text, split_chunks
from llmgw.mock_llm.faults import fault_roll, is_selected
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens

BODY = {"model": "mock-fast", "messages": [{"role": "user", "content": "hello"}]}


def make_client(name: str = "mock-x") -> tuple[httpx.AsyncClient, Any]:
    app = create_mock_app(name)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://mock")
    return client, app


async def test_same_prompt_same_bytes_different_prompt_different_text() -> None:
    client, _ = make_client()
    async with client:
        a = await client.post("/v1/chat/completions", json=BODY)
        b = await client.post("/v1/chat/completions", json=BODY)
        other = await client.post(
            "/v1/chat/completions",
            json={**BODY, "messages": [{"role": "user", "content": "something else"}]},
        )
    assert a.content == b.content
    assert a.headers["x-mock-provider"] == "mock-x"
    assert (
        a.json()["choices"][0]["message"]["content"]
        != other.json()["choices"][0]["message"]["content"]
    )


async def test_completion_depends_only_on_last_user_message() -> None:
    client, _ = make_client()
    async with client:
        a = await client.post(
            "/v1/chat/completions",
            json={
                "model": "m",
                "messages": [{"role": "system", "content": "A"}, *BODY["messages"]],
            },
        )
        b = await client.post(
            "/v1/chat/completions",
            json={
                "model": "m",
                "messages": [{"role": "system", "content": "B"}, *BODY["messages"]],
            },
        )
    assert a.json()["choices"] == b.json()["choices"]


async def test_usage_uses_ceil_len_over_4_for_prompt_and_completion() -> None:
    client, _ = make_client()
    messages = [
        {"role": "system", "content": "abcde"},  # 5
        {"role": "user", "content": [{"type": "text", "text": "fghij"}, {"type": "image"}]},  # 5
        {"role": "user", "content": "klm"},  # 3 -> 13 chars total
    ]
    async with client:
        resp = await client.post("/v1/chat/completions", json={"model": "m", "messages": messages})
    data = resp.json()
    text = data["choices"][0]["message"]["content"]
    assert data["usage"]["prompt_tokens"] == math.ceil(13 / 4) == estimate_prompt_tokens(messages)
    assert data["usage"]["completion_tokens"] == math.ceil(len(text) / 4) == estimate_tokens(text)
    assert (
        data["usage"]["total_tokens"]
        == data["usage"]["prompt_tokens"] + data["usage"]["completion_tokens"]
    )


@pytest.mark.parametrize("n", [0, 1, 7, 50])
async def test_fixed_completion_tokens_is_exact(n: int) -> None:
    client, _ = make_client()
    async with client:
        await client.put("/__faults", json={"fixed_completion_tokens": n})
        resp = await client.post("/v1/chat/completions", json=BODY)
    assert resp.json()["usage"]["completion_tokens"] == n
    assert estimate_tokens(completion_text("hello", n)) == n


def test_split_chunks_rejoin_to_original() -> None:
    text = completion_text("hello")
    assert "".join(split_chunks(text)) == text


async def test_fault_decisions_are_deterministic_for_a_seed() -> None:
    client, _ = make_client()
    seed, rate, n = 7, 0.4, 60
    expected = [500 if is_selected(seed, i, rate) else 200 for i in range(n)]
    assert 0 < expected.count(500) < n  # the seed actually exercises both branches

    async def run() -> list[int]:
        return [
            (await client.post("/v1/chat/completions", json=BODY)).status_code for _ in range(n)
        ]

    async with client:
        await client.put("/__faults", json={"mode": "error", "rate": rate, "seed": seed})
        first = await run()
        await client.post("/__faults/reset")
        await client.put("/__faults", json={"mode": "error", "rate": rate, "seed": seed})
        second = await run()
    assert first == second == expected
    assert fault_roll(1, 0) == fault_roll(1, 0)


async def test_error_mode_sets_retry_after_and_openai_envelope() -> None:
    client, _ = make_client()
    async with client:
        await client.put(
            "/__faults", json={"mode": "error", "rate": 1.0, "status": 429, "retry_after_s": 3}
        )
        resp = await client.post("/v1/chat/completions", json=BODY)
        await client.put("/__faults", json={"mode": "error", "status": 500})
        plain = await client.post("/v1/chat/completions", json=BODY)
    assert resp.status_code == 429 and resp.headers["retry-after"] == "3"
    assert resp.json()["error"]["type"] == "upstream_error"
    assert plain.status_code == 500 and "retry-after" not in plain.headers


async def test_fail_next_n_counts_down_then_recovers() -> None:
    client, _ = make_client()
    async with client:
        await client.put("/__faults", json={"fail_next_n": 2, "status": 503})
        codes = [
            (await client.post("/v1/chat/completions", json=BODY)).status_code for _ in range(3)
        ]
        faults = (await client.get("/__faults")).json()
    assert codes == [503, 503, 200]
    assert faults["fail_next_n"] == 0


async def test_latency_and_ttft_delay_the_response() -> None:
    client, _ = make_client()
    async with client:
        await client.put("/__faults", json={"mode": "latency", "latency_ms": 120})
        t0 = time.perf_counter()
        await client.post("/v1/chat/completions", json=BODY)
        assert time.perf_counter() - t0 >= 0.11
        await client.put("/__faults", json={"ttft_ms": 120})
        t0 = time.perf_counter()
        await client.post("/v1/chat/completions", json=BODY)
        assert time.perf_counter() - t0 >= 0.11


async def test_timeout_mode_hangs_until_caller_gives_up() -> None:
    client, _ = make_client()
    async with client:
        await client.put("/__faults", json={"mode": "timeout"})
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(client.post("/v1/chat/completions", json=BODY), 0.3)
        stats = (await client.get("/__stats")).json()
    assert stats["hangs"] == 1 and stats["requests"] == 1


def parse_sse(raw: str) -> list[str]:
    return [line[6:] for line in raw.split("\n") if line.startswith("data: ")]


async def test_stream_wire_format_matches_nonstream_text() -> None:
    client, _ = make_client()
    async with client:
        await client.put("/__faults", json={"tokens_per_s": 0})
        plain = (await client.post("/v1/chat/completions", json=BODY)).json()
        stream = await client.post(
            "/v1/chat/completions",
            json={**BODY, "stream": True, "stream_options": {"include_usage": True}},
        )
        no_usage = await client.post("/v1/chat/completions", json={**BODY, "stream": True})
    assert stream.headers["content-type"].startswith("text/event-stream")
    payloads = parse_sse(stream.text)
    assert payloads[-1] == "[DONE]"
    chunks = [json.loads(p) for p in payloads[:-1]]
    assert chunks[0]["choices"][0]["delta"] == {"role": "assistant", "content": ""}
    content = "".join(
        c["choices"][0]["delta"].get("content", "") for c in chunks[1:] if c["choices"]
    )
    assert content == plain["choices"][0]["message"]["content"]
    finish = [c for c in chunks if c["choices"] and c["choices"][0]["finish_reason"]]
    assert len(finish) == 1 and finish[0]["choices"][0]["finish_reason"] == "stop"
    assert chunks[-1]["choices"] == [] and chunks[-1]["usage"] == plain["usage"]
    assert not any("usage" in json.loads(p) for p in parse_sse(no_usage.text)[:-1])


async def drive_raw(app: Any, body: dict[str, Any]) -> tuple[list[Message], BaseException | None]:
    payload = json.dumps(body).encode()
    sent_request = False

    async def receive() -> Message:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": payload, "more_body": False}
        await asyncio.Event().wait()
        raise AssertionError

    messages: list[Message] = []

    async def send(message: Message) -> None:
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "path": "/v1/chat/completions",
        "raw_path": b"/v1/chat/completions",
        "query_string": b"",
        "root_path": "",
        "scheme": "http",
        "headers": [(b"content-type", b"application/json")],
        "client": ("127.0.0.1", 1),
        "server": ("mock", 80),
    }
    try:
        await app(scope, receive, send)
    except BaseException as exc:  # noqa: BLE001 - we want to inspect exactly what escaped
        return messages, exc
    return messages, None


def has_drop(exc: BaseException) -> bool:
    if isinstance(exc, StreamDropError):
        return True
    return isinstance(exc, BaseExceptionGroup) and any(has_drop(e) for e in exc.exceptions)


async def test_stream_drop_after_n_chunks_closes_without_terminating_chunk() -> None:
    client, app = make_client()
    async with client:
        await client.put(
            "/__faults",
            json={
                "mode": "stream_drop",
                "drop_after_chunks": 3,
                "fixed_completion_tokens": 20,
                "tokens_per_s": 0,
            },
        )
        messages, exc = await drive_raw(app, {**BODY, "stream": True})
        stats = (await client.get("/__stats")).json()

    assert exc is not None and has_drop(exc)
    bodies = [m for m in messages if m["type"] == "http.response.body"]
    payloads = [p for m in bodies for p in parse_sse(m["body"].decode())]
    content_chunks = [
        p for p in payloads if p != "[DONE]" and json.loads(p)["choices"][0]["delta"].get("content")
    ]
    assert len(content_chunks) == 3
    assert "[DONE]" not in payloads
    assert not any(m.get("more_body") is False for m in bodies)  # response never terminated
    assert stats["dropped"] == 1 and stats["cancelled"] == 0


async def test_control_plane_validation_stats_and_reset() -> None:
    client, _ = make_client()
    async with client:
        assert (await client.put("/__faults", json={"mode": "bogus"})).status_code == 422
        assert (await client.put("/__faults", json={"rate": 2})).status_code == 422
        await client.post("/v1/chat/completions", json=BODY)
        assert (await client.get("/__stats")).json()["requests"] == 1
        assert (await client.post("/v1/chat/completions", json={"model": "m"})).status_code == 400
        await client.put("/__faults", json={"mode": "error"})
        await client.post("/__faults/reset")
        assert (await client.get("/__faults")).json()["mode"] == "none"
        assert (await client.get("/__stats")).json()["requests"] == 0
        assert (await client.get("/healthz")).json()["provider"] == "mock-x"
        assert (await client.get("/v1/models")).json()["data"][0]["id"] == "mock-fast"


def test_token_estimator_is_ceil_len_over_4() -> None:
    assert [estimate_tokens("x" * n) for n in (0, 1, 4, 5, 8, 9)] == [0, 1, 1, 2, 2, 3]
