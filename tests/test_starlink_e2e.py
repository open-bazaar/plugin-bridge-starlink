"""Real end-to-end acceptance tests for plugin-bridge-starlink against a real
Bazaar Compute server and a real `bcn run` process."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import zipfile
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
from bazaar_contrib_http import HTTP
from bazaar_contrib_server import SERVER
from bazaar_contrib_server_computer import COMPUTERS, REPORTED, Reported
from bazaar_contrib_sidecar import RemoteError
from bazaar_core import Context, Contrib, ContribEntry, ContribHub, ContribSpec, load
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

PLUGIN_ROOT = Path(__file__).resolve().parent.parent

SERVER_ENTRIES = (
    ("timer-wheel", {}),
    ("server-database", {}),
    ("server-migrations", {}),
    ("server", {}),
    ("server-theme-night", {}),
    ("server-theme-day", {}),
    ("server-access", {}),
    ("server-overview", {}),
    ("server-relay-memory", {}),
    ("server-computer", {}),
)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def resolve_bcn_bin() -> str:
    found = os.environ.get("BCN_BIN") or shutil.which("bcn")
    assert found, "BCN_BIN env var or `bcn` in PATH is required"
    return found


def package_plugin(dest: Path) -> Path:
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path in sorted(PLUGIN_ROOT.iterdir()):
            if path.is_file() and (path.name == "plugin.toml" or path.suffix == ".lua"):
                zf.write(path, path.name)
    return dest


@dataclass
class Served:
    url: str
    password: str
    reported: list[Reported] = field(default_factory=list)


@asynccontextmanager
async def serving(port: int = 0) -> AsyncIterator[Served]:
    found: dict[str, Any] = {}
    printed: list[str] = []

    class Printed(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            printed.append(record.getMessage())

    @asynccontextmanager
    async def look(ctx: Context) -> AsyncIterator[None]:
        found["url"] = ctx.accept(HTTP).url
        yield

    @asynccontextmanager
    async def caller(ctx: Context) -> AsyncIterator[None]:
        """Calls any remote service/method on a connected computer."""
        server = ctx.accept(SERVER)
        computers = ctx.accept(COMPUTERS)

        async def ask(request: Request) -> Response:
            ids = await server.refs.values([request.path_params["ref"]])
            assert ids is not None
            payload = json.loads(await request.body())
            args = payload.get("args", [])
            kwargs = payload.get("kwargs", {})
            try:
                value = await computers.call(
                    ids[0],
                    request.path_params["service"],
                    request.path_params["method"],
                    *args,
                    **kwargs,
                )
            except TimeoutError:
                return JSONResponse({"silent": True}, status_code=504)
            except RemoteError as error:
                return JSONResponse(
                    {"failed": error.type, "message": error.message}, status_code=502
                )
            return JSONResponse({"value": value})

        async with server.module(
            "caller",
            ui=Starlette(
                routes=[Route("/{ref}/{service}/{method}", ask, methods=["POST"])]
            ),
        ):
            yield

    reported: list[Reported] = []

    async def heard(ctx: Context, value: Reported) -> None:
        del ctx
        reported.append(value)

    composition = await asyncio.to_thread(
        load,
        [
            ContribSpec(contrib="http", config={"listen": f"127.0.0.1:{port}"}),
            *(
                ContribSpec(contrib=name, config=config)
                for name, config in SERVER_ENTRIES
            ),
        ],
    )
    composition = composition.model_copy(
        update={
            "entries": (
                *composition.entries,
                ContribEntry(
                    name="caller",
                    definition=Contrib(
                        accepts=[SERVER, COMPUTERS],
                        lifespan=caller,
                        listen={REPORTED: heard},
                    ),
                ),
                ContribEntry(
                    name="look", definition=Contrib(accepts=[HTTP], lifespan=look)
                ),
            )
        }
    )
    logger = logging.getLogger("bazaar_contrib_server_access")
    handler = Printed()
    logger.addHandler(handler)
    try:
        async with ContribHub() as hub, hub.enable(composition):
            password = next(
                (
                    created.group(1)
                    for message in printed
                    if (created := re.search(r"with password (\S+);", message))
                ),
                "",
            )
            yield Served(found["url"], password, reported)
    finally:
        logger.removeHandler(handler)


@asynccontextmanager
async def http_client() -> AsyncIterator[httpx.AsyncClient]:
    async with await asyncio.to_thread(httpx.AsyncClient, timeout=90) as session:
        yield session


async def admin_login(served: Served, session: httpx.AsyncClient) -> None:
    res = await session.post(
        f"{served.url}/login/", data={"name": "admin", "password": served.password}
    )
    assert res.status_code in (200, 204, 302, 303), (res.status_code, res.text[:500])


async def enrol(
    served: Served, session: httpx.AsyncClient, name: str
) -> tuple[str, str]:
    page = await session.post(f"{served.url}/ui/computers/", data={"name": name})
    assert page.status_code == 200, (page.status_code, page.text[:3000])
    token = re.search(r"--option token=([^\"&\s]+)\"", page.text)
    ref = re.search(r'hx-get="/ui/computers/(\d+)"', page.text)
    assert token is not None and ref is not None
    return ref.group(1), token.group(1)


async def call_node(
    served: Served,
    session: httpx.AsyncClient,
    ref: str,
    service: str,
    method: str,
    args: list[Any] | None = None,
    kwargs: dict[str, Any] | None = None,
) -> httpx.Response:
    return await session.post(
        f"{served.url}/ui/caller/{ref}/{service}/{method}",
        content=json.dumps({"args": args or [], "kwargs": kwargs or {}}),
    )


async def until(check: Callable[[], bool], seconds: float = 60) -> None:
    for _ in range(int(seconds * 10)):
        if check():
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"condition not met within {seconds} seconds")


def reported_payloads(served: Served, name: str) -> list[dict[str, Any]]:
    return [
        report.event.payload
        for report in served.reported
        if report.event.event_name == name and isinstance(report.event.payload, dict)
    ]


def reported_requests(served: Served, name: str) -> list[Any]:
    return [payload.get("request") for payload in reported_payloads(served, name)]


@dataclass
class RunningNode:
    home: Path
    proc: subprocess.Popen[str]
    log_path: Path

    def log_text(self) -> str:
        return self.log_path.read_text(encoding="utf-8", errors="replace")


@asynccontextmanager
async def bcn_node(
    tmp_path: Path,
    starlink_cfg: dict[str, Any],
    *,
    env: dict[str, str] | None = None,
) -> AsyncIterator[RunningNode]:
    bcn_bin = resolve_bcn_bin()
    # Keep home path short so Unix domain socket paths stay under macOS's 104-byte sun_path limit.
    with tempfile.TemporaryDirectory(prefix="bcn-") as home_dir:
        home = Path(home_dir)
        zip_path = package_plugin(tmp_path / f"starlink-{time.time_ns()}.zip")
        install = subprocess.run(
            [bcn_bin, "--home", str(home), "plugin", "install", "--approve", str(zip_path)],
            check=False,
            capture_output=True,
            text=True,
        )
        assert install.returncode == 0, (install.stdout, install.stderr)

        lines = ['version = "6"', "", "[logging]", 'level = "info"', "", "[starlink]", 'kind = "starlink"']
        for k, v in starlink_cfg.items():
            lines.append(f"{k} = {json.dumps(v)}")
        (home / "config.toml").write_text("\n".join(lines) + "\n", encoding="utf-8")

        proc_env = os.environ.copy()
        if env:
            proc_env.update(env)
        log_path = home / "bcn.log"
        log_file = log_path.open("w+", encoding="utf-8")
        proc = subprocess.Popen(
            [bcn_bin, "--home", str(home), "run"],
            env=proc_env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            text=True,
        )
        running = RunningNode(home=home, proc=proc, log_path=log_path)
        try:
            # Wait until live IPC socket is listening and responds.
            deadline = time.monotonic() + 30
            while True:
                assert proc.poll() is None, f"bcn exited early:\n{running.log_text()}"
                sock_ready = sys.platform == "win32" or (home / "bcn.sock").exists()
                if sock_ready:
                    probe = subprocess.run(
                        [bcn_bin, "--home", str(home), "agent", "list"],
                        check=False,
                        capture_output=True,
                        text=True,
                    )
                    if probe.returncode == 0:
                        break
                assert time.monotonic() < deadline, f"bcn did not become ready:\n{running.log_text()}"
                await asyncio.sleep(0.1)
            yield running
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    await asyncio.to_thread(proc.wait, 10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    await asyncio.to_thread(proc.wait, 5)
            log_file.close()


def seed_conversation_data(home: Path, agent_id: str) -> dict[str, Any]:
    """Insert real conversation, messages (including an oversized >1 MiB one),
    attachment file, and reminder into bcn's node.sqlite3."""
    db_path = home / "node.sqlite3"
    att_id = "01900000-0000-7000-8000-000000000001"
    att_bytes = b"BCN-STARLINK-E2E-PAYLOAD-" * 30_000  # ~750 KiB (> 1 segment)
    att_dir = home / "workspaces" / agent_id / "attachments"
    att_dir.mkdir(parents=True, exist_ok=True)
    (att_dir / f"{att_id}.bin").write_bytes(att_bytes)

    con = sqlite3.connect(db_path)
    try:
        cur = con.cursor()
        cur.execute(
            """INSERT INTO channel_sessions
            (id, agent_id, channel, provider_thread_id, target_kind, following,
             created_at_ms, updated_at_ms, last_inbound_at_ms, target_handle,
             target_handle_key, channel_identity, review)
            VALUES (?, ?, 'telegram', 'chat-hanchin', 'dm', 1, 1000, 2000, 2000,
                    'hanchin', 'hanchin', 'bot-1', 'approved')""",
            ("sess-dm", agent_id),
        )
        cur.execute(
            """INSERT INTO threads
            (id, agent_id, channel_session_id, workspace_id, created_at_ms,
             updated_at_ms, last_activity_at_ms, metadata_json)
            VALUES (?, ?, 'sess-dm', ?, 1000, 2000, 2000, '{}')""",
            ("thread-dm", agent_id, agent_id),
        )
        cur.execute(
            """INSERT INTO messages
            (message_id, seq, direction, agent_id, thread_id, channel_session_id,
             channel, provider_thread_id, provider_message_id, provider_time_ms,
             received_at_ms, sender, sender_id, sender_display_name, message_type,
             target, target_kind, body, mentions_agent, notifies_runtime,
             metadata_json, edit_version)
            VALUES ('msg-1', 1, 'inbound', ?, 'thread-dm', 'sess-dm', 'telegram',
                    'chat-hanchin', 'pm-1', 1500, 1500, 'hanchin', 'u-1', 'Hanchin',
                    'text', 'dm:sess-dm', 'dm', '周五下午开评审会，记得带排期表。',
                    0, 0, '{"sender_kind":"human"}', '')""",
            (agent_id,),
        )
        cur.execute(
            """INSERT INTO inbound_attachments
            (attachment_id, message_id, ordinal, name, kind, state, media_type,
             relative_path, size_bytes)
            VALUES (?, 'msg-1', 0, 'checks.bin', 'file', 'ready',
                    'application/octet-stream', ?, ?)""",
            (att_id, f"attachments/{att_id}.bin", len(att_bytes)),
        )
        cur.execute(
            """INSERT INTO reminders
            (reminder_id, agent_id, owner_thread_id, anchor_message_id, title,
             state, next_fire_at_ms, repeat_rule, timezone, revision,
             created_at_ms, updated_at_ms)
            VALUES ('rem-1', ?, 'thread-dm', 'msg-1', '跟进评审会', 'scheduled',
                    9999999999999, NULL, 'UTC', 1, 1600, 1600)""",
            (agent_id,),
        )
        # Second thread holding a >1 MiB message to exercise ResultTooLarge
        cur.execute(
            """INSERT INTO channel_sessions
            (id, agent_id, channel, provider_thread_id, target_kind, following,
             created_at_ms, updated_at_ms, last_inbound_at_ms, target_display_name,
             channel_identity, review)
            VALUES ('sess-big', ?, 'telegram', 'chat-big', 'group', 1, 3000, 3000,
                    3000, 'Big room', 'bot-1', 'approved')""",
            (agent_id,),
        )
        cur.execute(
            """INSERT INTO threads
            (id, agent_id, channel_session_id, workspace_id, created_at_ms,
             updated_at_ms, last_activity_at_ms, metadata_json)
            VALUES ('thread-big', ?, 'sess-big', ?, 3000, 3000, 3000, '{}')""",
            (agent_id, agent_id),
        )
        cur.execute(
            """INSERT INTO messages
            (message_id, seq, direction, agent_id, thread_id, channel_session_id,
             channel, provider_thread_id, provider_message_id, provider_time_ms,
             received_at_ms, sender, sender_id, sender_display_name, message_type,
             target, target_kind, body, mentions_agent, notifies_runtime,
             metadata_json, edit_version)
            VALUES ('msg-big', 2, 'inbound', ?, 'thread-big', 'sess-big', 'telegram',
                    'chat-big', 'pm-big', 3000, 3000, 'hanchin', 'u-1', 'Hanchin',
                    'text', 'group:sess-big', 'group', ?, 0, 0,
                    '{"sender_kind":"human"}', '')""",
            (agent_id, "x" * (1_200_000)),
        )
        con.commit()
    finally:
        con.close()
    return {"attachment_id": att_id, "attachment_bytes": att_bytes}


async def test_server_calls_exposed_services_conversation_and_size_limit(tmp_path: Path):
    async with serving() as served, http_client() as boss:
        await admin_login(served, boss)
        ref, token = await enrol(served, boss, "kana-e2e")
        async with bcn_node(tmp_path, {"server": served.url, "token": token}) as running:
            seeded = seed_conversation_data(running.home, "agent-e2e")

            # 1. Supervisor remote: agent-configuration.list -> []
            listed = await call_node(served, boss, ref, "agent-configuration", "list")
            assert listed.status_code == 200, listed.text
            assert listed.json() == {"value": []}

            # 2. Unknown methods on both supervisor and Go remote -> LookupError
            kept_sup = await call_node(served, boss, ref, "agent-configuration", "kept")
            assert kept_sup.json()["failed"] == "LookupError"
            kept_go = await call_node(served, boss, ref, "plugins", "kept")
            assert kept_go.json()["failed"] == "LookupError"

            # 3. Conversation queries over starlink (all 7 endpoints)
            page = (
                await call_node(
                    served, boss, ref, "conversation", "conversations", ["agent-e2e", "approved"]
                )
            ).json()["value"]
            assert page["total"] == 2 and len(page["conversations"]) == 2

            detail = (
                await call_node(
                    served, boss, ref, "conversation", "conversation", ["agent-e2e", "thread-dm"]
                )
            ).json()["value"]
            assert detail["message_count"] == 1 and detail["conversation"]["name"] == "Hanchin"

            hist = (
                await call_node(
                    served, boss, ref, "conversation", "history", ["agent-e2e", "thread-dm"]
                )
            ).json()["value"]
            assert len(hist["messages"]) == 1 and hist["messages"][0]["message_id"] == "msg-1"

            timeline = (
                await call_node(
                    served,
                    boss,
                    ref,
                    "conversation",
                    "timeline",
                    ["agent-e2e", "thread-dm"],
                    {"limit": 10},
                )
            ).json()["value"]
            assert len(timeline["messages"]) == 1 and timeline["messages"][0]["message_id"] == "msg-1"

            found = (
                await call_node(
                    served,
                    boss,
                    ref,
                    "conversation",
                    "search",
                    ["agent-e2e", "排期表", "relevance"],
                )
            ).json()["value"]
            assert found["total"] == 1
            assert any(matched for _, matched in found["messages"][0]["parts"])

            # Multi-segment attachment download
            assembled = bytearray()
            while True:
                seg = (
                    await call_node(
                        served,
                        boss,
                        ref,
                        "conversation",
                        "attachment",
                        ["agent-e2e", seeded["attachment_id"], len(assembled)],
                    )
                ).json()["value"]
                assembled.extend(base64.b64decode(seg["data"]))
                if len(assembled) >= seg["size_bytes"]:
                    break
            assert bytes(assembled) == seeded["attachment_bytes"]

            rems = (
                await call_node(served, boss, ref, "conversation", "reminders", ["agent-e2e"])
            ).json()["value"]
            assert len(rems) == 1 and rems[0]["title"] == "跟进评审会"

            # 4. Answer > 1 MiB -> ResultTooLarge
            oversized = await call_node(
                served, boss, ref, "conversation", "history", ["agent-e2e", "thread-big"]
            )
            assert oversized.json()["failed"] == "ResultTooLarge"


async def test_events_wait_while_server_is_away_and_arrive_once(tmp_path: Path):
    port = free_port()
    async with http_client() as boss, serving(port) as served:
        await admin_login(served, boss)
        _, token = await enrol(served, boss, "kana-away")
        server_url = served.url

    # Server is down when bcn starts; starlink records starlink.failed and queues it.
    async with bcn_node(tmp_path, {"server": server_url, "token": token}) as running:
        await until(lambda: '"starlink.failed"' in running.log_text())
        async with serving(port) as back:
            await until(
                lambda: "listen" in reported_requests(back, "starlink.failed")
                and "listen" in reported_requests(back, "starlink.recovered")
            )
            failed = reported_requests(back, "starlink.failed")
            recovered = reported_requests(back, "starlink.recovered")
            assert failed.count("listen") == 1
            assert recovered.count("listen") == 1


async def test_token_env_401_rejection_and_prompt_shutdown(tmp_path: Path):
    async with serving() as served, http_client() as boss:
        await admin_login(served, boss)
        ref, token = await enrol(served, boss, "kana-env")

        # 1. token_env resolves from environment and shuts down promptly during long-poll
        t0 = 0.0
        async with bcn_node(
            tmp_path,
            {"server": served.url, "token_env": "STARLINK_E2E_TOKEN"},
            env={"STARLINK_E2E_TOKEN": token},
        ):
            listed = await call_node(served, boss, ref, "agent-configuration", "list")
            assert listed.json() == {"value": []}
            # Give listen a moment to re-enter the 25s long-poll before SIGTERM.
            await asyncio.sleep(0.3)
            t0 = time.monotonic()
        elapsed = time.monotonic() - t0
        assert elapsed < 5.0, f"bcn shutdown blocked on long-poll ({elapsed:.2f}s)"

        # 2. Invalid token receives 401 -> starlink stops cleanly while node stays alive
        async with bcn_node(tmp_path, {"server": served.url, "token": "bad:token"}) as running:
            await until(lambda: '"starlink.rejected"' in running.log_text())
            probe = subprocess.run(
                [resolve_bcn_bin(), "--home", str(running.home), "agent", "list"],
                check=False,
                capture_output=True,
                text=True,
            )
            assert probe.returncode == 0, (probe.stdout, probe.stderr)
