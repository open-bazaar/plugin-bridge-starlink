"""Real end-to-end Starlink acceptance tests against the real Bazaar Compute Server
(bazaar-contrib-server-computer) and real 0.4 `bcn` binary + `bridge-starlink` Lua plugin.

Zero mock servers, zero fake hosts. Mirrors 0.3 `contrib-starlink/tests/test_starlink.py`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import signal
import socket
import subprocess
import sys
import zipfile
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import tomli_w
from bazaar_contrib_http import HTTP
from bazaar_contrib_server import SERVER
from bazaar_contrib_server_computer import COMPUTERS, REPORTED, Reported
from bazaar_contrib_sidecar import RemoteError
from bazaar_core import (
    Context,
    Contrib,
    ContribEntry,
    ContribHub,
    ContribSpec,
    load,
)
from pydantic import JsonValue
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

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

REPO_ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def package_starlink_plugin(dest_zip: Path) -> Path:
    with zipfile.ZipFile(dest_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name in ("plugin.toml", "index.lua"):
            src = REPO_ROOT / name
            assert src.is_file(), f"missing plugin file: {src}"
            zf.write(src, arcname=name)
    return dest_zip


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
    async def probe(ctx: Context) -> AsyncIterator[None]:
        server = ctx.accept(SERVER)
        computers = ctx.accept(COMPUTERS)

        async def ask_handler(request: Request) -> Response:
            ids = await server.refs.values([request.path_params["ref"]])
            assert ids is not None
            body_raw = await request.body()
            payload = json.loads(body_raw) if body_raw else {}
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
            "probe",
            ui=Starlette(
                routes=[Route("/{ref}/{service}/{method}", ask_handler, methods=["POST"])]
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
                    name="probe",
                    definition=Contrib(
                        accepts=[SERVER, COMPUTERS],
                        lifespan=probe,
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
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with await asyncio.to_thread(httpx.AsyncClient, timeout=90) as session:
        yield session


async def admin(served: Served, session: httpx.AsyncClient) -> None:
    resp = await session.post(
        f"{served.url}/login/", data={"name": "admin", "password": served.password}
    )
    assert resp.status_code in (200, 204, 302, 303), (resp.status_code, resp.text[:500])


async def enrol(
    served: Served, session: httpx.AsyncClient, name: str
) -> tuple[str, str]:
    page = await session.post(f"{served.url}/ui/computers/", data={"name": name})
    assert page.status_code == 200, (page.status_code, page.text[:3000])
    token = re.search(r"--option token=([^\"&\s]+)\"", page.text)
    ref = re.search(r'hx-get="/ui/computers/(\d+)"', page.text)
    assert token is not None and ref is not None, page.text[:3000]
    return ref.group(1), token.group(1)


async def ask(
    served: Served,
    session: httpx.AsyncClient,
    ref: str,
    service: str,
    method: str,
    *,
    args: list[object] | None = None,
    kwargs: dict[str, object] | None = None,
) -> httpx.Response:
    return await session.post(
        f"{served.url}/ui/probe/{ref}/{service}/{method}",
        content=json.dumps({"args": args or [], "kwargs": kwargs or {}}),
    )


def reported(served: Served, name: str) -> list[dict[str, JsonValue]]:
    return [
        report.event.payload
        for report in served.reported
        if report.event.event_name == name and isinstance(report.event.payload, dict)
    ]


def requests_of(served: Served, name: str) -> list[JsonValue]:
    return [payload.get("request") for payload in reported(served, name)]


async def until(check: Callable[[], bool], seconds: float = 60.0) -> None:
    for _ in range(int(seconds * 10)):
        if check():
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"condition not satisfied after {seconds}s")


@dataclass
class BCNNodeProcess:
    proc: asyncio.subprocess.Process
    home: Path
    log_path: Path

    def log_text(self) -> str:
        parts: list[str] = []
        if self.log_path.is_file():
            parts.append(self.log_path.read_text(encoding="utf-8", errors="replace"))
        logs_dir = self.home / "logs"
        if logs_dir.is_dir():
            for p in sorted(logs_dir.glob("*.log*")):
                if p.is_file():
                    parts.append(p.read_text(encoding="utf-8", errors="replace"))
        return "\n".join(parts)

    async def stop(self) -> int:
        if self.proc.returncode is None:
            if sys.platform == "win32":
                self.proc.terminate()
            else:
                self.proc.send_signal(signal.SIGTERM)
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=20.0)
            except TimeoutError:
                self.proc.kill()
                await self.proc.wait()
        return self.proc.returncode if self.proc.returncode is not None else -1


@asynccontextmanager
async def bcn_node(
    tmp_path: Path,
    *links: dict[str, Any],
    extra_env: dict[str, str] | None = None,
    label: str = "node",
) -> AsyncIterator[BCNNodeProcess]:
    bcn_bin = os.environ.get("BCN_BIN", "bcn")
    node_root = tmp_path / f"bcn-{label}-{free_port()}"
    node_home = node_root / ".bcn"
    node_home.mkdir(parents=True, exist_ok=True)
    zip_path = node_root / "bridge-starlink.zip"
    package_starlink_plugin(zip_path)

    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("BCN_", "BCC_", "STARLINK_"))
    }
    env["BCN_HOME"] = str(node_root)
    if extra_env:
        env.update(extra_env)

    # Inspect and install bridge-starlink through the real bcn CLI.
    insp = await asyncio.to_thread(
        subprocess.run,
        [bcn_bin, "--home", str(node_home), "plugin", "inspect", "--dry-run", str(zip_path)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    m = re.search(r"Approval Hash:\s*([0-9a-fA-F]{64})", insp.stdout)
    assert m is not None, f"missing Approval Hash in inspect output:\n{insp.stdout}"
    approval_hash = m.group(1)

    await asyncio.to_thread(
        subprocess.run,
        [
            bcn_bin,
            "--home",
            str(node_home),
            "plugin",
            "install",
            str(zip_path),
            "--approve-hash",
            approval_hash,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )

    # Allow loopback 127.0.0.1 / localhost in receipts.json overrides for local real server E2E.
    receipts_path = node_home / "plugins" / "receipts.json"
    receipts_doc = json.loads(receipts_path.read_text(encoding="utf-8"))
    receipts_doc["receipts"]["bridge-starlink"]["overrides"] = {
        "privateHosts": ["127.0.0.1", "localhost"],
    }
    receipts_path.write_text(json.dumps(receipts_doc, indent=2) + "\n", encoding="utf-8")

    bridges = []
    for idx, link in enumerate(links):
        bridges.append(
            {
                "id": f"starlink-{idx + 1}",
                "plugin": "bridge-starlink",
                "options": dict(link),
            }
        )
    cfg = {
        "version": 1,
        "version_check": False,
        "bridges": bridges,
    }
    (node_home / "config.toml").write_text(tomli_w.dumps(cfg), encoding="utf-8")

    log_path = node_root / "bcn.log"
    log_file = log_path.open("w+", encoding="utf-8")
    proc = await asyncio.create_subprocess_exec(
        bcn_bin,
        "--home",
        str(node_home),
        "run",
        env=env,
        stdout=log_file,
        stderr=asyncio.subprocess.STDOUT,
    )
    handle = BCNNodeProcess(proc=proc, home=node_home, log_path=log_path)
    try:
        # Wait until bcn prints ready or exits early.
        async def ready_or_dead() -> bool:
            return proc.returncode is not None or "ready" in handle.log_text().lower()

        await until(lambda: proc.returncode is not None or "ready" in handle.log_text().lower(), seconds=30.0)
        assert proc.returncode is None, f"bcn exited early ({proc.returncode}):\n{handle.log_text()}"
        yield handle
    finally:
        await handle.stop()
        log_file.close()


@pytest.fixture(autouse=True)
def isolated_server_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    srv_home = tmp_path / "server-home"
    srv_home.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("BCN_HOME", str(srv_home))
    monkeypatch.setenv("HOME", str(srv_home))
    monkeypatch.setenv("USERPROFILE", str(srv_home))
    return srv_home


@pytest.mark.asyncio
async def test_server_calls_exposed_and_rejects_unexposed(tmp_path: Path):
    async with serving() as served, client() as boss:
        await admin(served, boss)
        ref, token = await enrol(served, boss, "kana-vm")
        async with bcn_node(tmp_path, {"server": served.url, "token": token}, label="calls"):
            await until(lambda: len(served.reported) > 0, seconds=30.0)
            info_resp = await ask(served, boss, ref, "node", "info")
            assert info_resp.status_code == 200, info_resp.text
            info = info_resp.json()["value"]
            assert isinstance(info, dict) and info.get("runId"), info

            agents_resp = await ask(served, boss, ref, "agents", "list")
            assert agents_resp.status_code == 200, agents_resp.text
            agents_val = agents_resp.json()["value"]
            assert isinstance(agents_val, dict) and isinstance(agents_val.get("agents"), list), agents_val

            # Unpermitted / unknown service must be rejected as LookupError.
            kept = await ask(served, boss, ref, "secret", "kept")
            assert kept.status_code == 502, kept.text
            assert kept.json()["failed"] == "LookupError", kept.json()


@pytest.mark.asyncio
async def test_events_wait_while_server_away_and_arrive_once(tmp_path: Path):
    port = free_port()
    async with client() as boss, serving(port) as served:
        await admin(served, boss)
        _, token = await enrol(served, boss, "kana-vm")

    # Node starts while server is down and accumulates events + starlink.failed.
    async with bcn_node(tmp_path, {"server": served.url, "token": token}, label="away") as node:
        await until(lambda: "starlink.failed" in node.log_text() or "starlink listen" in node.log_text(), seconds=30.0)
        await asyncio.sleep(1.5)
        async with serving(port) as back:
            await until(
                lambda: "listen" in requests_of(back, "starlink.recovered")
                and any(r.event.event_name == "node.started" for r in back.reported),
                seconds=45.0,
            )
            assert "listen" in requests_of(back, "starlink.failed"), [
                (r.event.event_name, r.event.payload) for r in back.reported
            ]
            seen_keys = [(r.event.run_id, r.event.sequence) for r in back.reported]
            assert len(seen_keys) == len(set(seen_keys)), f"duplicate events delivered: {seen_keys}"


@pytest.mark.asyncio
async def test_node_links_to_multiple_servers(tmp_path: Path):
    port2 = free_port()
    async with client() as boss, serving() as first:
        await admin(first, boss)
        ref, token = await enrol(first, boss, "kana-vm")
        async with bcn_node(
            tmp_path,
            {"server": first.url, "token": token},
            {"server": f"http://127.0.0.1:{port2}", "token": token},
            label="multi",
        ):
            await until(lambda: len(first.reported) > 0, seconds=30.0)
            r1 = await ask(first, boss, ref, "node", "info")
            assert r1.status_code == 200 and r1.json()["value"].get("runId"), r1.text

            # Second server shares the same database and comes up later.
            async with serving(port2) as other:
                await until(lambda: len(other.reported) > 0, seconds=45.0)
                r2 = await ask(other, boss, ref, "node", "info")
                assert r2.status_code == 200 and r2.json()["value"].get("runId"), r2.text


@pytest.mark.asyncio
async def test_token_comes_from_env_unless_given(tmp_path: Path):
    async with serving() as served, client() as boss:
        await admin(served, boss)
        ref, token = await enrol(served, boss, "kana-vm")

        async with bcn_node(
            tmp_path,
            {"server": served.url, "tokenEnv": "STARLINK_TOKEN"},
            extra_env={"STARLINK_TOKEN": token},
            label="env-only",
        ):
            await until(lambda: len(served.reported) > 0, seconds=30.0)
            r1 = await ask(served, boss, ref, "node", "info")
            assert r1.status_code == 200 and r1.json()["value"].get("runId"), r1.text

        async with bcn_node(
            tmp_path,
            {"server": served.url, "token": token, "tokenEnv": "STARLINK_TOKEN"},
            extra_env={"STARLINK_TOKEN": "not-the-token"},
            label="explicit-over-env",
        ):
            r2 = await ask(served, boss, ref, "node", "info")
            assert r2.status_code == 200 and r2.json()["value"].get("runId"), r2.text


@pytest.mark.asyncio
async def test_invalid_and_missing_token_fail_cleanly(tmp_path: Path):
    async with serving() as served:
        async with bcn_node(
            tmp_path,
            {"server": served.url, "token": "x:y"},
            label="bad-token",
        ) as node:
            await until(
                lambda: "rejected token" in node.log_text().lower()
                or "starlink" in node.log_text().lower() and "401" in node.log_text().lower(),
                seconds=30.0,
            )

    async with bcn_node(
        tmp_path,
        {"server": f"http://127.0.0.1:{free_port()}"},
        label="no-token",
    ) as node:
        await until(
            lambda: "token" in node.log_text().lower(),
            seconds=20.0,
        )


@pytest.mark.asyncio
async def test_graceful_stop_flushes_and_exits_cleanly(tmp_path: Path):
    async with serving() as served, client() as boss:
        await admin(served, boss)
        ref, token = await enrol(served, boss, "kana-vm")
        async with bcn_node(
            tmp_path,
            {"server": served.url, "token": token},
            label="graceful-stop",
        ) as node:
            await until(lambda: len(served.reported) > 0, seconds=30.0)
            r = await ask(served, boss, ref, "node", "info")
            assert r.status_code == 200, r.text
            exit_code = await node.stop()
            assert exit_code == 0, f"expected clean exit 0 on SIGTERM, got {exit_code}\n{node.log_text()}"
        await until(
            lambda: any(r.event.event_name == "node.stopped" for r in served.reported),
            seconds=10.0,
        )
