import json

import pytest
from datasette_agent_sandbox import SandboxError, SandboxGone

from datasette_agent_sandbox_sprites.client import SpritesClient

pytestmark = pytest.mark.asyncio
API = "https://api.sprites.dev/v1/sprites"
FORK = f"{API}/template/fork"
CHILD = {"id": "sprite-123", "name": "child", "status": "cold"}


@pytest.fixture
def client():
    return SpritesClient("test-token")


async def test_fork_durable_sprite(client, httpx2_mock):
    httpx2_mock.add_response(
        method="POST",
        url=FORK,
        headers={"content-type": "application/x-ndjson"},
        text=json.dumps({"type": "fork", "sprite_name": "child", "sprite": CHILD})
        + "\n",
    )
    result = await client.fork_sprite("template", "data-ready", "child")
    assert CHILD.items() <= result.items()
    request = httpx2_mock.get_request()
    assert request.headers["Sprites-Api-Version"] == "2026-12-01"
    assert request.headers["Authorization"] == "Bearer test-token"
    assert json.loads(request.content) == {
        "id": "data-ready",
        "new_sprite_name": "child",
    }


@pytest.mark.parametrize("extra", [{}, {"sprite": {"name": "child"}}])
async def test_fork_fetches_missing_id(client, httpx2_mock, extra):
    httpx2_mock.add_response(
        method="POST", url=FORK, json={"type": "fork", "sprite_name": "child", **extra}
    )
    httpx2_mock.add_response(method="GET", url=f"{API}/child", json=CHILD)
    result = await client.fork_sprite("template", "v1", "child")
    assert result["id"] == "sprite-123"


async def test_fork_requires_identity(client, httpx2_mock):
    httpx2_mock.add_response(method="POST", url=FORK, json={"type": "fork"})
    httpx2_mock.add_response(method="GET", url=f"{API}/child", json={"name": "child"})
    with pytest.raises(SandboxError, match="Missing Sprite ID"):
        await client.fork_sprite("template", "v1", "child")


@pytest.mark.parametrize(
    "event",
    [
        {"type": "sprite_status"},
        {"type": "fork", "sprite_name": "other", "sprite": CHILD},
        {"type": "fork", "sprite_name": "child", "sprite": {"name": "other"}},
    ],
)
async def test_fork_rejects_unexpected_result(client, httpx2_mock, event):
    httpx2_mock.add_response(method="POST", url=FORK, json=event)
    with pytest.raises(SandboxError):
        await client.fork_sprite("template", "v1", "child")


async def test_fork_stream_error(client, httpx2_mock):
    httpx2_mock.add_response(
        method="POST",
        url=FORK,
        text='{"type":"sprite_status"}\n'
        '{"type":"error","error":{"code":"ephemeral_disk","message":"Cannot fork"}}\n',
    )
    with pytest.raises(SandboxError, match="ephemeral_disk"):
        await client.fork_sprite("template", "v1", "child")


async def test_create_preserves_id(client, httpx2_mock):
    httpx2_mock.add_response(method="POST", url=API, status_code=201, json=CHILD)
    result = await client.create_sprite("child")
    assert result["id"] == "sprite-123"


async def test_get_checks_identity(client, httpx2_mock):
    httpx2_mock.add_response(method="GET", url=f"{API}/other", json=CHILD)
    with pytest.raises(SandboxError, match="unexpected Sprite name"):
        await client.get_sprite("other")


@pytest.mark.parametrize("method", ["get_sprite", "delete_sprite"])
async def test_sprite_not_found(client, httpx2_mock, method):
    httpx2_mock.add_response(
        url=f"{API}/child", status_code=404, json={"error": "Gone"}
    )
    with pytest.raises(SandboxGone, match="Gone"):
        await getattr(client, method)("child")


async def test_permission_denied_is_not_absence(client, httpx2_mock):
    httpx2_mock.add_response(
        url=f"{API}/child", status_code=403, json={"error": "Denied"}
    )
    with pytest.raises(SandboxError, match="Denied") as caught:
        await client.get_sprite("child")
    assert not isinstance(caught.value, SandboxGone)
