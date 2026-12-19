"""Opt-in integration gate: an isolated melt binary and official MCP client."""

import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import time
import uuid

import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


ROOT = Path(__file__).resolve().parents[2]
ACCEPT = "application/json, text/event-stream"
VERSION = "2025-11-25"
ORIGIN = "https://trusted.example.test"
REQUEST_SECRET = "fixture-mcp-request-secret"
CREDENTIAL_REF = "MCP_FIXTURE_CREDENTIAL_REF"
REMOTE_SECRET = "fixture-mcp-upstream-secret"
CARD_SECRET = "fixturemcpsecretcard"
FILE_SECRET = "fixture-mcp-private-file-path"
JOB_SECRET = "fixture-mcp-job-error"


def rpc(method, params=None, request_id=1):
    request = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        request["params"] = params
    return request


def headers(token=None):
    result = {"Accept": ACCEPT, "MCP-Protocol-Version": VERSION}
    if token is not None:
        result["Authorization"] = f"Bearer {token}"
    return result


def init(version=VERSION):
    return rpc("initialize", {
        "protocolVersion": version,
        "capabilities": {},
        "clientInfo": {"name": "fixture", "version": "0"},
    }, request_id="initialize-id")


class Server:
    def __init__(self, tmp, enabled):
        self.binary = (ROOT / os.environ.get("MELT_BIN", "target/debug/melt")).resolve()
        assert self.binary.is_file() and os.access(self.binary, os.X_OK), f"Missing melt binary: {self.binary}"
        self.tmp = tmp
        self.data = tmp / "data"
        self.log = tmp / "server.log"
        self.tokens = {}
        self.http = None
        self.process = None
        self.env = {
            "PATH": os.environ["PATH"], "HOME": str(tmp), "XDG_CONFIG_HOME": str(tmp / "config"),
            "TMPDIR": str(tmp), "NO_COLOR": "1", "RUST_LOG": "info,tower_http=debug,melt=debug",
            "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
            # No inherited database path, upstream credentials, or proxy settings.
            CREDENTIAL_REF: REMOTE_SECRET,
        }
        if enabled:
            self.env["MELT_MCP_ENABLED"] = "true"
            self.env["MELT_MCP_ALLOWED_ORIGINS"] = json.dumps([ORIGIN])

    def db(self, sql, params=()):
        with sqlite3.connect(self.data / "meltingface.db", timeout=10) as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            return conn.execute(sql, params).fetchall()

    def post(self, message, token=None, *, extra=None, suffix=""):
        return self.http.post(self.endpoint + "/mcp" + suffix, json=message,
                              headers={**headers(token), **(extra or {})})

    def tool(self, name, args, token="reader"):
        response = self.post(rpc("tools/call", {"name": name, "arguments": args}), self.tokens[token])
        assert response.status_code == 200
        return response.json()["result"]

    def repo_tool(self, name, repo_id, token="reader", repo_type="model"):
        return self.tool(name, {"repo_type": repo_type, "repo_id": repo_id}, token)

    def cli(self, *args):
        return subprocess.run([self.binary, *args, "--data-dir", self.data], cwd=self.tmp,
                              env=self.env, capture_output=True, text=True, timeout=15, check=True)

    def seed(self, tripwire):
        users = {}
        for name, admin, disabled in [("reader", 0, 0), ("owner", 0, 0), ("admin", 1, 0), ("disabled", 0, 1)]:
            (user_id,), = self.db(
                "INSERT INTO users (username, is_admin, disabled, created_at) VALUES (?, ?, ?, 1) RETURNING id",
                (name, admin, disabled),
            )
            self.db("INSERT INTO namespaces VALUES (?, 'user', ?, 1)", (name, user_id))
            users[name] = user_id
        for name, user, scope, expiry in [
            ("reader", "reader", "read", None), ("owner", "owner", "read", None),
            ("admin", "admin", "read", None), ("write", "admin", "write", None),
            ("disabled", "disabled", "read", None), ("expired", "reader", "read", 1),
            ("revoke", "reader", "read", None),
        ]:
            token = "melt_" + secrets.token_hex(21) + "a"
            self.tokens[name] = token
            self.db(
                "INSERT INTO tokens (user_id, name, token_hash, scope, created_at, expires_at) VALUES (?, ?, ?, ?, 1, ?)",
                (users[user], name, hashlib.sha256(token.encode()).hexdigest(), scope, expiry),
            )

        (org_id,), = self.db("INSERT INTO orgs (name, created_at) VALUES ('team', 1) RETURNING id")
        self.db("INSERT INTO namespaces VALUES ('team', 'org', ?, 1)", (org_id,))
        self.db("INSERT INTO org_members VALUES (?, ?, 'read')", (org_id, users["reader"]))

        ids = {}
        for ns, name, kind, private, gated, disabled, updated in [
            ("owner", "tiny-public", "model", 0, 0, 0, 30),
            ("owner", "tiny-private", "model", 1, 0, 0, 40),
            ("owner", "tiny-gated", "model", 0, 1, 0, 50),
            ("owner", "tiny-granted", "model", 0, 1, 0, 20),
            ("owner", "tiny-disabled", "model", 0, 0, 1, 60),
            ("team", "tiny-dataset", "dataset", 1, 1, 0, 10),
        ] + [("owner", f"many-{i}", "dataset", 0, 0, 0, 1) for i in range(30)]:
            ids[name] = str(uuid.uuid4())
            self.db(
                """INSERT INTO repos (id, namespace, name, "type", private, gated, disabled, created_at, updated_at, card_data)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)""",
                (ids[name], ns, name, kind, private, gated, disabled, updated, json.dumps({"secret": CARD_SECRET})),
            )
        self.db("INSERT INTO repo_collaborators VALUES (?, ?, 'read')", (ids["tiny-granted"], users["reader"]))

        # Local Git fixture only. No clone, LFS, upstream or production data.
        source = self.tmp / "source"

        def git(*args):
            return subprocess.check_output(["git", "-C", source, *args], env=self.env, text=True, timeout=10).strip()

        source.mkdir()
        git("init", "--initial-branch=main")
        (source / FILE_SECRET).write_text("private contents\n")
        git("add", ".")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-m", "fixture")
        self.sha = git("rev-parse", "HEAD")
        # A valid but misleading branch name must not shadow the published default branch.
        git("switch", "-c", "refs/heads/main")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--allow-empty", "-m", "shadow")
        git("switch", "main")
        for name in ("tiny-public", "tiny-granted", "tiny-dataset", "tiny-private", "tiny-disabled"):
            git("clone", "--bare", "--local", ".", self.data / "repos" / f"{ids[name]}.git")

        self.upstream_url = f"http://fixture:{REMOTE_SECRET}@127.0.0.1:{tripwire}/secret-upstream-path"
        (mirror_id,), = self.db(
            """INSERT INTO mirrors (repo_id, upstream_endpoint, upstream_repo, upstream_type,
                                    include_globs, token_ref, state, created_at, last_sync_at)
               VALUES (?, ?, 'remote/private-source', 'model', ?, ?, 'ready', 1, 42) RETURNING id""",
            (ids["tiny-public"], self.upstream_url, json.dumps([FILE_SECRET]), CREDENTIAL_REF),
        )
        self.db("UPDATE repos SET mirror_id = ? WHERE id = ?", (mirror_id, ids["tiny-public"]))
        self.db(
            "INSERT INTO jobs (kind, state, payload, error, mirror_id, created_at) VALUES ('mirror.sync', 'failed', ?, ?, ?, 1)",
            (json.dumps({"secret": REMOTE_SECRET}), f"{JOB_SECRET} {self.tmp / FILE_SECRET}", mirror_id),
        )

    def start(self):
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{port.getsockname()[1]}"
        self.endpoint = f"http://{address}"
        self.http = httpx.Client(timeout=12, trust_env=False)
        with self.log.open("wb") as log:
            self.process = subprocess.Popen(
                [self.binary, "serve", "--listen", address, "--data-dir", self.data],
                cwd=self.tmp, env=self.env, stdout=log, stderr=subprocess.STDOUT,
            )
        deadline = time.monotonic() + 20
        while self.process.poll() is None and time.monotonic() < deadline:
            try:
                if self.http.get(self.endpoint + "/healthz", timeout=0.25).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            time.sleep(0.05)
        pytest.fail(f"Server did not start; see {self.log}")

    def stop(self):
        if self.http is not None:
            self.http.close()
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)


@pytest.fixture
def server(tmp_path):
    instance = Server(tmp_path, enabled=True)
    with socket.socket() as upstream:
        upstream.bind(("127.0.0.1", 0))
        upstream.listen()
        upstream.setblocking(False)
        try:
            instance.start()
            instance.seed(upstream.getsockname()[1])
            yield instance
            with pytest.raises(BlockingIOError):
                upstream.accept()
        finally:
            instance.stop()


def unpack(result):
    assert not result["isError"], result
    content, = result["content"]
    assert content["type"] == "text"
    return json.loads(content["text"])


def test_endpoint_is_off_by_default(tmp_path):
    server = Server(tmp_path, enabled=False)
    try:
        server.start()
        assert server.post(init()).status_code == 404
        assert server.http.get(server.endpoint + "/mcp").status_code == 404
        assert server.db("SELECT count(*) FROM audit_log WHERE action = 'mcp.request'") == [(0,)]
    finally:
        server.stop()


def test_streamable_http_protocol_and_limits(server):
    token = server.tokens["reader"]
    for version in ["2025-03-26", "2025-06-18", VERSION, "1900-01-01"]:
        response = server.post(init(version), token, extra={"Origin": ORIGIN})
        assert response.status_code == 200
        assert response.headers["content-type"] == "application/json"
        assert response.headers["cache-control"] == "private, no-store"
        assert "Mcp-Session-Id" not in response.headers
        assert response.json()["id"] == "initialize-id"
        assert response.json()["result"]["protocolVersion"] == (VERSION if version.startswith("1900") else version)

    notified = server.post({"jsonrpc": "2.0", "method": "notifications/initialized"}, token)
    assert notified.status_code == 202 and not notified.content
    for method in ("get", "delete", "options"):
        request = server.http.request(method, server.endpoint + "/mcp", headers=headers(token))
        assert request.status_code == 405 and request.headers["allow"] == "POST"
    assert server.http.get(server.endpoint + "/mcp").status_code == 401
    unsupported_version = server.post(rpc("ping"), token, extra={"MCP-Protocol-Version": "bogus"})
    assert unsupported_version.status_code == 400
    no_version = server.http.post(server.endpoint + "/mcp", json=rpc("ping"),
                                  headers={"Accept": ACCEPT, "Authorization": f"Bearer {token}"})
    assert no_version.json()["result"] == {}
    assert server.post(rpc("ping"), token, extra={"Accept": "application/json"}).status_code == 406
    assert server.post(rpc("ping"), token, extra={"Content-Type": "text/plain"}).status_code == 415
    assert server.post([rpc("ping")], token).json()["error"]["code"] == -32600
    assert server.post(rpc("ping", request_id=None), token).json()["error"]["code"] == -32600
    assert server.post({"jsonrpc": "2.0", "method": "tools/call"}, token).status_code == 400

    bad = server.http.post(server.endpoint + "/mcp", content=b"{ malformed",
                           headers={**headers(token), "Content-Type": "application/json"})
    assert bad.status_code == 400 and bad.json()["error"]["code"] == -32700
    body = json.dumps(rpc("ping")).encode().ljust(16 * 1024, b" ")
    content_headers = {**headers(token), "Content-Type": "application/json"}
    assert server.http.post(server.endpoint + "/mcp", content=body, headers=content_headers).status_code == 200
    assert server.http.post(server.endpoint + "/mcp", content=iter((body, b" ")),
                            headers=content_headers).status_code == 413
    for args in ({"query": "a" * 257}, {"query": "é" * 129}, {"query": "tiny", "limit": 26}):
        assert server.tool("local_search", args)["isError"]
    assert server.post(rpc("ping", request_id="a" * 129), token).json()["error"]["code"] == -32600
    mutation = rpc("tools/call", {"name": "mirror_sync", "arguments": {}})
    assert server.post(mutation, token).json()["error"]["code"] == -32602
    assert len(unpack(server.tool("local_search", {"query": "many", "limit": 25}))["repositories"]) == 25


def test_sdk_and_visibility(server):
    async def exercise_client():
        requests = []

        async def record(request):
            if request.method == "POST":
                requests.append((json.loads(request.content)["method"],
                                 request.headers.get("MCP-Protocol-Version")))

        # Configure only credentials. The official SDK must handle transport and version headers.
        authorization = {"Authorization": f"Bearer {server.tokens['reader']}"}
        async with httpx.AsyncClient(headers=authorization, trust_env=False,
                                     event_hooks={"request": [record]}) as http:
            async with streamable_http_client(server.endpoint + "/mcp", http_client=http) as (read, write, session_id):
                async with ClientSession(read, write) as session:
                    negotiated = await session.initialize()
                    assert negotiated.protocolVersion == VERSION
                    assert session_id() is None
                    tools = (await session.list_tools()).tools
                    assert {tool.name for tool in tools} == {"local_search", "repo_inspect", "mirror_status"}
                    assert all(tool.annotations.readOnlyHint and not tool.annotations.openWorldHint for tool in tools)
                    search = await session.call_tool("local_search", {"query": "tiny", "limit": 1})
                    assert [r["repo_id"] for r in unpack(search.model_dump())["repositories"]] == ["owner/tiny-public"]
                    args = {"repo_id": "owner/tiny-public", "repo_type": "model"}
                    inspected = unpack((await session.call_tool("repo_inspect", args)).model_dump())
                    assert inspected["sha"] == server.sha
                    assert FILE_SECRET not in json.dumps(inspected)
                    mirrored = unpack((await session.call_tool("mirror_status", args)).model_dump())
                    assert mirrored == {"repo_id": "owner/tiny-public", "repo_type": "model",
                                        "mirror": {"state": "ready", "last_sync_at": 42}}
        assert requests[0] == ("initialize", None)
        assert set(requests[1:]) == {
            ("notifications/initialized", VERSION), ("tools/list", VERSION), ("tools/call", VERSION),
        }

    asyncio.run(asyncio.wait_for(exercise_client(), timeout=25))
    visible = unpack(server.tool("local_search", {"query": "tiny"}))["repositories"]
    assert {repo["repo_id"] for repo in visible} == {"owner/tiny-public", "owner/tiny-granted", "team/tiny-dataset"}
    assert unpack(server.tool("local_search", {"query": CARD_SECRET}))["repositories"] == []
    for tool in ("repo_inspect", "mirror_status"):
        private = server.repo_tool(tool, "owner/tiny-private")
        missing = server.repo_tool(tool, "owner/tiny-absent")
        assert private == missing and private["isError"]
        for name in ("tiny-gated", "tiny-disabled"):
            assert server.repo_tool(tool, f"owner/{name}")["isError"]
    assert unpack(server.repo_tool("repo_inspect", "owner/tiny-private", "owner"))["private"]
    assert unpack(server.repo_tool("repo_inspect", "owner/tiny-disabled", "admin"))["disabled"]
    assert unpack(server.repo_tool("repo_inspect", "owner/tiny-granted"))["gated"]
    assert unpack(server.repo_tool("repo_inspect", "team/tiny-dataset", repo_type="dataset"))["gated"]
    assert unpack(server.repo_tool("mirror_status", "owner/tiny-granted"))["mirror"] is None


def test_live_repo_grant_and_account_changes(server):
    token = server.tokens["reader"]
    assert not server.repo_tool("repo_inspect", "owner/tiny-granted")["isError"]
    assert not server.repo_tool("mirror_status", "team/tiny-dataset", repo_type="dataset")["isError"]
    server.db("DELETE FROM repo_collaborators")
    server.db("DELETE FROM org_members")
    assert server.repo_tool("repo_inspect", "owner/tiny-granted")["isError"]
    assert server.repo_tool("mirror_status", "team/tiny-dataset", repo_type="dataset")["isError"]
    visible = unpack(server.tool("local_search", {"query": "tiny"}))["repositories"]
    assert [repo["repo_id"] for repo in visible] == ["owner/tiny-public"]
    server.db("UPDATE users SET disabled = 1 WHERE username = 'reader'")
    assert server.post(rpc("tools/list"), token).status_code == 401


def test_only_audit_state_changes(server):
    tables = ("users", "tokens", "repos", "mirrors", "jobs")
    before = {table: server.db(f"SELECT * FROM {table} ORDER BY id") for table in tables}
    [(count,)] = server.db("SELECT count(*) FROM audit_log WHERE action = 'mcp.request'")
    bare = server.data / "repos"
    before_git = {file.relative_to(bare): file.read_bytes() for file in bare.rglob("*") if file.is_file()}
    assert server.post(init(), server.tokens["reader"]).status_code == 200
    assert not server.tool("local_search", {"query": "tiny"})["isError"]
    assert not server.repo_tool("repo_inspect", "owner/tiny-public")["isError"]
    assert not server.repo_tool("mirror_status", "owner/tiny-public")["isError"]
    assert server.post(init(), server.tokens["write"]).status_code == 403
    assert {table: server.db(f"SELECT * FROM {table} ORDER BY id") for table in tables} == before
    assert {file.relative_to(bare): file.read_bytes() for file in bare.rglob("*") if file.is_file()} == before_git
    assert server.db("SELECT count(*) FROM audit_log WHERE action = 'mcp.request'") == [(count + 5,)]


def test_auth_revocation_and_secret_safe_audit(server):
    token = server.tokens["reader"]
    basic = base64.b64encode(f"reader:{token}".encode()).decode()
    for extra in ({}, {"Cookie": f"melt_session={REQUEST_SECRET}"}, {"Authorization": f"Basic {basic}"},
                  {"Authorization": f"Bearer {REQUEST_SECRET}"}):
        denied = server.post(init(), extra=extra)
        assert denied.status_code == 401 and denied.headers["www-authenticate"] == "Bearer"
    for name in ("expired", "disabled"):
        assert server.post(init(), server.tokens[name]).status_code == 401
    assert server.post(init(), server.tokens["write"]).status_code == 403
    assert server.post(init(), suffix=f"?token={token}").status_code == 401
    duplicated = server.http.post(server.endpoint + "/mcp", json=init(), headers=[
        *headers(token).items(), ("Authorization", f"Bearer {token}"),
    ])
    assert duplicated.status_code == 401
    for origin in ("null", f"https://{REQUEST_SECRET}.test", ORIGIN + ".other.test"):
        assert server.post(init(), token, extra={"Origin": origin}).status_code == 403
    mixed = server.http.post(server.endpoint + "/mcp", json=init(), headers=[
        *headers(token).items(), ("Origin", ORIGIN), ("Origin", ORIGIN),
    ])
    assert mixed.status_code == 403

    revocable = server.tokens["revoke"]
    assert server.post(init(), revocable).status_code == 200
    server.cli("admin", "token", "revoke", "--username", "reader", "--name", "revoke")
    assert server.post(rpc("tools/list"), revocable).status_code == 401

    denied = server.repo_tool("repo_inspect", "owner/tiny-private")
    assert denied["isError"]
    assert "tiny-private" not in json.dumps(denied)
    malicious = server.post(rpc(REQUEST_SECRET, {"value": REQUEST_SECRET}, request_id=REQUEST_SECRET), token,
                            extra={"X-Request-Id": REQUEST_SECRET})
    assert malicious.json()["error"]["code"] == -32601  # only the RPC correlation ID is echoed
    assert server.post(rpc("ping"), token, suffix=f"?token={REQUEST_SECRET}").status_code == 400
    assert unpack(server.tool("local_search", {"query": REQUEST_SECRET}))["repositories"] == []
    reply = server.repo_tool("mirror_status", "owner/tiny-public")
    assert not reply["isError"]
    # A missing local Git directory may contain a sensitive path in the underlying error.
    failure = server.repo_tool("repo_inspect", "owner/many-0", repo_type="dataset")
    assert failure["isError"] and failure["content"][0]["text"] == "Local metadata unavailable."
    rows = server.db("SELECT actor, target, details FROM audit_log WHERE action = 'mcp.request'")
    assert all(row[1] == "/mcp" for row in rows)
    events = [json.loads(row[2]) for row in rows]
    assert {"unauthorized", "scope_denied", "origin_denied", "not_found", "ok", "internal"} <= {
        event["outcome"] for event in events
    }
    assert any(row[0] and row[0].startswith("user-id:") for row in rows)
    captured = json.dumps([rows, reply, failure]) + server.log.read_text()
    [(missing_repo,)] = server.db("SELECT id FROM repos WHERE name = 'many-0'")
    for secret in [*server.tokens.values(), basic, REQUEST_SECRET, REMOTE_SECRET, CREDENTIAL_REF,
                   FILE_SECRET, JOB_SECRET, CARD_SECRET, "remote/private-source", "secret-upstream-path"]:
        assert secret not in captured
    assert str(server.data) not in json.dumps([reply, failure])
    assert str(server.data / "repos" / f"{missing_repo}.git") not in captured
    assert server.db("SELECT count(*) FROM jobs") == [(1,)]

    server.db(f"""CREATE TRIGGER fail_mcp_audit BEFORE INSERT ON audit_log
                  WHEN NEW.action = 'mcp.request'
                  BEGIN SELECT RAISE(ABORT, '{REQUEST_SECRET}'); END""")
    not_audited = server.post(rpc("tools/list"), token)
    assert not_audited.status_code == 503
    assert not not_audited.content
    assert "MCP audit write failed" in server.log.read_text()
    assert REQUEST_SECRET not in server.log.read_text()
