"""The generic sandbox interface exercised against mocked Sprites 2 HTTP calls."""

import json
from unittest.mock import AsyncMock, Mock

import httpx2
import pytest
from datasette_agent_sandbox import SandboxError, SandboxGone

from datasette_agent_sandbox_sprites import SpritesBackend
from datasette_agent_sandbox_sprites import backend as sprites
from datasette_agent_sandbox_sprites.client import API

DETAILS = {"id": "sp-42", "name": "dev", "status": "cold"}
POLICY = f"{API}/dev/policy/network"
OFFLINE = [{"domain": "*", "action": "deny"}]
HOSTS = [
    {"domain": "example.org", "action": "allow"},
    {"domain": "api.example.com", "action": "allow"},
]


@pytest.fixture
def backend():
    return SpritesBackend("test-token", {})


@pytest.mark.parametrize("fork", [False, True])
async def test_create_then_policy_then_command(httpx2_mock, monkeypatch, fork):
    if fork:
        config = {"template": {"sprite": "seed", "checkpoint": "checkpoint-1"}}
        httpx2_mock.add_response(
            method="POST",
            url=f"{API}/seed/fork",
            match_json={"id": "checkpoint-1", "new_sprite_name": "dev"},
            json={"type": "fork", "sprite": DETAILS},
        )
    else:
        config = {"image_url": "ubuntu:24.04"}
        httpx2_mock.add_response(
            method="POST",
            url=API,
            match_json={"name": "dev", "start": False, "config": config},
            json=DETAILS,
        )
    sleep = AsyncMock()
    monkeypatch.setattr(sprites, "asyncio", Mock(sleep=sleep))
    httpx2_mock.add_response(
        method="POST", url=POLICY, status_code=503, json={"error": "sprite_unavailable"}
    )
    httpx2_mock.add_response(
        method="POST", url=POLICY, match_json={"rules": OFFLINE}, status_code=204
    )
    httpx2_mock.add_response(method="GET", url=POLICY, json={"rules": OFFLINE})
    backend = SpritesBackend("test-token", config)
    sprite = await backend.create("dev")
    assert sprite.id == DETAILS["id"]
    assert sprite.cwd == "/tmp"
    sleep.assert_awaited_once_with(1)
    assert [r.method for r in httpx2_mock.get_requests()] == [
        "POST",
        "POST",
        "POST",
        "GET",
    ]
    assert all(r.url == POLICY for r in httpx2_mock.get_requests()[1:])
    httpx2_mock.add_response(
        method="POST",
        url=f"{API}/dev/exec",
        match_json={
            "argv": ["bash", "-lc", "echo hello"],
            "cwd": "/tmp",
            "stream": False,
            "timeout_ms": 30000,
            "max_output_bytes": 65536,
        },
        text='{"type":"exec_status"}\n{"type":"exec","exit_status":0,"stdout":"hello"}\n',
    )
    assert await sprite.exec(["bash", "-lc", "echo hello"]) == {
        "stdout": "hello",
        "stderr": "",
        "exit_code": 0,
    }
    # Persistent guests are not destroyed on Datasette shutdown.
    await backend.shutdown()


async def test_not_returned_until_offline_verified(backend, httpx2_mock):
    httpx2_mock.add_response(method="POST", url=API, json=DETAILS)
    httpx2_mock.add_response(method="POST", url=POLICY, status_code=204)
    httpx2_mock.add_response(method="GET", url=POLICY, json={"rules": []})
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    httpx2_mock.add_response(method="DELETE", url=f"{API}/dev", status_code=204)
    with pytest.raises(SandboxError, match="did not confirm"):
        await backend.create("dev")
    assert [r.method for r in httpx2_mock.get_requests()] == [
        "POST",
        "POST",
        "GET",
        "GET",
        "DELETE",
    ]


async def test_cleanup_preserves_failure_and_reports_orphan(
    backend, httpx2_mock, caplog
):
    httpx2_mock.add_response(method="POST", url=API, json=DETAILS)
    httpx2_mock.add_response(
        method="POST", url=POLICY, status_code=403, json={"error": "Policy denied"}
    )
    httpx2_mock.add_response(
        method="GET", url=f"{API}/dev", json={**DETAILS, "id": "new"}
    )
    with pytest.raises(SandboxError, match="Policy denied"):
        await backend.create("dev")
    assert "dev (sp-42)" in caplog.text
    assert not httpx2_mock.get_requests(method="DELETE")


@pytest.mark.parametrize("cwd", ["relative/path", 123, "/tmp/\0"])
async def test_absolute_cwd_required(cwd):
    with pytest.raises(SandboxError, match="absolute"):
        SpritesBackend("test-token", {"cwd": cwd})


@pytest.mark.parametrize("token", ["", "FlyV1 bad", "invalid token", "invalid\n"])
async def test_bad_credentials_rejected_locally(token, httpx2_mock):
    with pytest.raises(SandboxError, match="SPRITES_API_KEY"):
        await SpritesBackend(token, {}).create("dev")
    assert not httpx2_mock.get_requests()


@pytest.mark.parametrize("template", ["default", {}, {"sprite": "test"}])
async def test_template_requires_checkpoint(template, httpx2_mock):
    with pytest.raises(SandboxError, match="checkpoint"):
        await SpritesBackend("test-token", {"template": template}).create("dev")
    assert not httpx2_mock.get_requests()


async def test_missing_id(backend, httpx2_mock):
    httpx2_mock.add_response(method="POST", url=API, json={"name": "dev"})
    with pytest.raises(SandboxError, match="ID"):
        await backend.create("dev")
    assert len(httpx2_mock.get_requests()) == 1


@pytest.mark.parametrize("method", ["get", "destroy"])
async def test_never_touch_replacement(backend, httpx2_mock, method):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    with pytest.raises(SandboxError, match="replacement") as caught:
        await getattr(backend, method)("dev", "sp-previous")
    assert not isinstance(caught.value, SandboxGone)
    assert len(httpx2_mock.get_requests()) == 1


async def test_missing_is_gone_and_already_clean(backend, httpx2_mock):
    httpx2_mock.add_response(
        method="GET", url=f"{API}/dev", status_code=404, is_reusable=True
    )
    with pytest.raises(SandboxGone):
        await backend.get("dev", DETAILS["id"])
    await backend.destroy("dev", DETAILS["id"])
    assert not httpx2_mock.get_requests(method="DELETE")


@pytest.mark.parametrize(
    "policy,rules",
    [
        ({"mode": "offline"}, OFFLINE),
        ({"mode": "hosts", "hosts": ["example.org", "api.example.com"]}, HOSTS),
        ({"mode": "unrestricted"}, []),
    ],
)
async def test_apply_and_verify_network_rules(backend, httpx2_mock, policy, rules):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    sprite = await backend.get("dev", DETAILS["id"])
    httpx2_mock.add_response(
        method="POST" if rules else "DELETE", url=POLICY, status_code=204
    )
    httpx2_mock.add_response(method="GET", url=POLICY, json={"rules": rules})
    await sprite.set_network_policy(policy)
    if rules:
        assert json.loads(httpx2_mock.get_request(method="POST").content) == {
            "rules": rules
        }
    httpx2_mock.add_response(
        method="GET", url=POLICY, json={"rules": HOSTS if not rules else []}
    )
    assert not await sprite.network_matches(policy)


@pytest.mark.parametrize(
    "policy",
    [
        {"mode": "origins", "origins": ["https://example.org"]},
        {"mode": "unrestricted", "hosts": []},
        {"mode": "hosts"},
        {"mode": "hosts", "hosts": []},
        {"mode": "hosts", "hosts": None},
        {"mode": "hosts", "hosts": "example.org"},
        {"mode": "hosts", "hosts": ["example.org", "*"]},
        {"mode": "hosts", "hosts": ["*.example.org"]},
        {"mode": "hosts", "hosts": ["https://example.org"]},
        {"mode": "hosts", "hosts": ["example.org"], "paths": ["/foo"]},
    ],
)
async def test_bad_policy_never_grants_internet(backend, httpx2_mock, policy):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    sprite = await backend.get("dev", DETAILS["id"])
    with pytest.raises(SandboxError):
        await sprite.set_network_policy(policy)
    assert len(httpx2_mock.get_requests()) == 1


@pytest.mark.parametrize(
    "reported",
    [
        [],
        [{"action": "allow", "domain": "*.example.org"}],
        HOSTS,
    ],
)
async def test_expanded_host_access_fails_verification(backend, httpx2_mock, reported):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    sprite = await backend.get("dev", DETAILS["id"])
    httpx2_mock.add_response(
        method="POST", url=POLICY, match_json={"rules": HOSTS[:1]}, status_code=204
    )
    httpx2_mock.add_response(method="GET", url=POLICY, json={"rules": reported})
    with pytest.raises(SandboxError, match="did not confirm"):
        await sprite.set_network_policy({"mode": "hosts", "hosts": ["example.org"]})


async def test_policy_unavailable_is_not_a_missing_sprite(backend, httpx2_mock):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    sprite = await backend.get("dev", DETAILS["id"])
    httpx2_mock.add_response(method="GET", url=POLICY, status_code=404)
    with pytest.raises(SandboxError) as caught:
        await sprite.network_matches({"mode": "offline"})
    assert not isinstance(caught.value, SandboxGone)


async def test_info_and_overrides(httpx2_mock):
    backend = SpritesBackend("test-token", {"cwd": "/home/sprite"})
    httpx2_mock.add_response(
        method="GET",
        url=f"{API}/dev",
        json={
            **DETAILS,
            "services": {
                "http": {
                    "public_url": "https://example.org/",
                    "process": {"shell": "private"},
                }
            },
        },
    )
    sprite = await backend.get("dev", DETAILS["id"])
    info = await sprite.info()
    assert info["cwd"] == "/home/sprite"
    assert info["services"]["http"] == {"public_url": "https://example.org/"}
    httpx2_mock.add_response(
        method="POST",
        url=f"{API}/dev/exec",
        match_json={
            "argv": ["pwd"],
            "cwd": "/tmp",
            "stream": False,
            "timeout_ms": 600_000,
            "max_output_bytes": 10,
        },
        json={"type": "exec", "exit_status": 2, "stderr": "failed", "truncated": True},
    )
    result = await sprite.exec(
        ["pwd"], cwd="/tmp", timeout_ms=600_000, max_output_bytes=10
    )
    assert result == {
        "stdout": "",
        "stderr": "failed",
        "exit_code": 2,
        "truncated": True,
    }


@pytest.mark.parametrize(
    "event",
    [{"type": "exec_status"}, {"type": "error", "error": {"message": "Timed out"}}],
)
async def test_incomplete_exec(backend, httpx2_mock, event):
    httpx2_mock.add_response(method="GET", url=f"{API}/dev", json=DETAILS)
    sprite = await backend.get("dev", DETAILS["id"])
    httpx2_mock.add_response(method="POST", url=f"{API}/dev/exec", json=event)
    with pytest.raises(SandboxError):
        await sprite.exec(["pwd"])


async def test_http_failure_does_not_echo_private_error(backend, httpx2_mock):
    httpx2_mock.add_exception(httpx2.ReadError("private details"))
    with pytest.raises(SandboxError) as caught:
        await backend.get("dev", DETAILS["id"])
    assert "private" not in str(caught.value)
