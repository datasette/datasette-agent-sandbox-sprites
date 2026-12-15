"""Exercise both installed Datasette entry points against a simulated Fly API."""

import json

import httpx2
import pytest
from datasette.app import Datasette
from datasette_agent.schema import ensure_tables
from datasette_agent.tools import execute_agent_tool, get_agent_tools
from datasette_agent_sandbox.manager import get_backend
from datasette_secrets import get_secrets

from datasette_agent_sandbox_sprites import SpritesBackend
from datasette_agent_sandbox_sprites.client import API

ENV = "DATASETTE_SECRETS_SPRITES_API_KEY"
ENABLE = "request_internet_access"
DISABLE = "disable_internet_access"


async def sandbox_tools(ds):
    tools = await get_agent_tools(ds)
    return [
        tool for tool in tools if tool.required_permission == "datasette-agent-sandbox"
    ]


@pytest.mark.parametrize("explicit", [False, True])
async def test_sprites_registration_after_configuration(
    monkeypatch, explicit, httpx2_mock
):
    monkeypatch.delenv(ENV, raising=False)
    ds = Datasette(
        memory=True,
        config={
            "plugins": {
                "datasette-agent-sandbox": {"backend": "sprites"} if explicit else {},
                "datasette-agent-sandbox-sprites": {"cwd": "/home/sprite"},
            }
        },
    )
    await ds.invoke_startup()
    try:
        assert "SPRITES_API_KEY" in {s.name for s in await get_secrets(ds)}
        assert await sandbox_tools(ds) == []
        monkeypatch.setenv(ENV, "test-token")
        registered = await sandbox_tools(ds)
        tools = {tool.name: tool for tool in registered}
        assert len(tools) == len(registered) == 12
        assert {
            "sandbox_bash",
            "exec_with_datasette",
            "send_database_to_sandbox",
            "mount_sandbox_database",
            ENABLE,
            DISABLE,
        } <= tools.keys()
        enable = tools[ENABLE].input_schema
        assert enable["required"] == []
        assert set(enable["properties"]) == {"hosts"}
        assert enable["properties"]["hosts"]["minItems"] == 1
        assert tools[DISABLE].input_schema["properties"] == {}
        backend = await get_backend(ds)
        assert isinstance(backend, SpritesBackend)
        assert backend.cwd == "/home/sprite"
        assert backend.network_policies == {"offline", "hosts", "unrestricted"}
        assert not httpx2_mock.get_requests()
    finally:
        await ds.invoke_shutdown()


async def test_agent_controls_sprite_network(monkeypatch, httpx2_mock):
    monkeypatch.setenv(ENV, "test-token")
    ds = Datasette(memory=True)
    ds.root_enabled = True
    await ds.invoke_startup()
    try:
        db = ds.get_internal_database()
        await ensure_tables(db)
        await db.execute_write(
            "INSERT INTO agent_conversations (id, actor_id, created_at, updated_at) "
            "VALUES ('c1', 'root', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        )
        tools = {tool.name: tool for tool in await sandbox_tools(ds)}
        questions = []

        async def call(tool, arguments=None, approve=True):
            def ask(question):
                questions.append(question)
                return approve

            result = await execute_agent_tool(
                tools[tool],
                ds,
                {"id": "root"},
                conversation_id="c1",
                arguments=arguments or {},
                ask_user_callback=ask,
            )
            return json.loads(result)

        # Invalid scopes and declines never provision a Sprite.
        assert "error" in await call(ENABLE, {"hosts": []})
        assert not questions
        assert "error" in await call(ENABLE, approve=False)
        assert not httpx2_mock.get_requests()

        sprite = {"id": "sp-42"}
        changes = []

        def fly(request):
            assert request.headers["Authorization"] == "Bearer test-token"
            url = str(request.url)
            if request.method == "POST" and url == API:
                sprite["name"] = json.loads(request.content)["name"]
                return httpx2.Response(201, json=sprite)
            path = f"{API}/{sprite['name']}"
            if request.method == "GET" and url == path:
                return httpx2.Response(200, json=sprite)
            assert url == path + "/policy/network"
            if request.method == "GET":
                return httpx2.Response(200, json={"rules": changes[-1]})
            if request.method == "DELETE":
                changes.append([])
                return httpx2.Response(200, json={"ok": True})
            assert request.method == "POST"
            rules = json.loads(request.content)["rules"]
            assert rules
            changes.append(rules)
            return httpx2.Response(200, json={"rules": rules})

        httpx2_mock.add_callback(fly, is_reusable=True)
        hosts = ["www.example.com", "api.example.com"]
        restricted = await call(ENABLE, {"hosts": hosts})
        assert restricted["network_policy"] == {"mode": "hosts", "hosts": hosts}
        assert all(host in questions[-1]["text"] for host in hosts)
        assert (await call("sandbox_info"))["network_policy"] == restricted[
            "network_policy"
        ]
        assert (await call(ENABLE))["network_policy"] == {"mode": "unrestricted"}
        assert "unrestricted" in questions[-1]["prompt"].lower()
        assert (await call(DISABLE))["internet_access"] is False
        assert (await call("sandbox_info"))["network_policy"] == {"mode": "offline"}
        assert [q["tool_name"] for q in questions] == [ENABLE, ENABLE, ENABLE]
        deny = [{"domain": "*", "action": "deny"}]
        assert changes == [
            deny,
            [{"domain": host, "action": "allow"} for host in hosts],
            [],
            deny,
        ]
    finally:
        await ds.invoke_shutdown()
