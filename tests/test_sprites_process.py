"""Exercise the raw Sprites exec stream independently of the ds protocol."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import pytest
from datasette_agent_sandbox import SandboxError, bridge

from datasette_agent_sandbox_sprites import Sprite, process
from datasette_agent_sandbox_sprites.client import SpritesClient

SESSION = json.dumps({"type": "session_info", "session_id": "123", "tty": False})
EXIT = b"\x03\x00"
EOF = b"\x04"
ARGV = ["python3", "-I", "/tmp/file + one.py"]


class Socket:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.outgoing = []
        self.on_eof = [EXIT]
        self.close = AsyncMock()

    def feed(self, *frames):
        for frame in frames:
            self.incoming.put_nowait(frame)

    async def recv(self):
        frame = await self.incoming.get()
        if isinstance(frame, Exception):
            raise frame
        return frame

    async def send(self, data):
        self.outgoing.append(data)
        if data == EOF:
            self.feed(*self.on_eof)


@pytest.fixture
def socket(monkeypatch):
    socket = Socket()
    monkeypatch.setattr(process, "connect", AsyncMock(return_value=socket))
    monkeypatch.setattr(process, "STOP_TIMEOUT", 0.05)
    return socket


@pytest.fixture
def sprite():
    client = SpritesClient("test-token")
    client._request = AsyncMock()
    return Sprite(client, {"id": "sp-1", "name": "dev"}, "/tmp")


async def test_read_write_binary_stdout_only(sprite, socket):
    socket.feed(SESSION, b"\x01", b"\x02private", b"\x01\xff\x00", b"\x01\x04\x03")
    async with sprite.open_process(ARGV) as child:
        assert await child.read() == b"\xff\x00"
        assert await child.read() == b"\x04\x03"
        await child.write(b"\xff\x00")
        socket.feed(EXIT)
        assert await child.read() == b""
        assert await child.read() == b""
        with pytest.raises(SandboxError):
            await child.write(b"more")
    assert socket.outgoing == [b"\x00\xff\x00"]
    socket.close.assert_awaited_once()
    sprite.client._request.assert_not_called()
    args, kwargs = process.connect.await_args
    url = urlsplit(args[0])
    assert (url.scheme, url.netloc, url.path) == (
        "wss",
        "api.sprites.dev",
        "/v1/sprites/dev/exec",
    )
    assert parse_qs(url.query) == {"cmd": ARGV, "tty": ["false"]}
    assert kwargs["additional_headers"] == sprite.client.headers


@pytest.mark.parametrize(
    "first",
    [
        b"bad handshake",
        "[]",
        "{}",
        SESSION.replace("false", "true"),
        SESSION.replace("123", ".."),
    ],
)
async def test_reject_bad_session(sprite, socket, first):
    socket.feed(first)
    with pytest.raises(SandboxError, match="did not start"):
        async with sprite.open_process(ARGV):
            pytest.fail("Started before a valid handshake")
    socket.close.assert_awaited_once()


@pytest.mark.parametrize(
    "failure", [b"\x03\x01", b"\x05", b"", "private", OSError("private")]
)
async def test_reject_invalid_frames_and_disconnect(sprite, socket, failure):
    socket.feed(SESSION, failure)
    with pytest.raises(SandboxError) as error:
        async with sprite.open_process(ARGV) as child:
            await child.read()
    assert "private" not in str(error.value)
    process.connect.assert_awaited_once()
    socket.close.assert_awaited_once()


async def test_stalled_exit_signals_session(sprite, socket):
    socket.feed(SESSION)
    socket.on_eof = []
    async with sprite.open_process(ARGV):
        pass
    assert socket.outgoing == [EOF]
    sprite.client._request.assert_awaited_once_with(
        "POST", "/dev/exec/123/kill", json={"signal": "TERM"}
    )
    socket.close.assert_awaited_once()


async def test_caller_error_is_preserved(sprite, socket):
    socket.feed(SESSION)
    socket.on_eof = [b"\x01unused", EXIT]
    with pytest.raises(ValueError, match="command failed"):
        async with sprite.open_process(ARGV):
            raise ValueError("command failed")
    assert socket.outgoing == [EOF]
    sprite.client._request.assert_not_called()
    socket.close.assert_awaited_once()


async def test_caller_cancellation_stops_process(sprite, socket):
    socket.feed(SESSION)
    active = asyncio.Event()

    async def command():
        async with sprite.open_process(ARGV) as child:
            active.set()
            await child.read()

    task = asyncio.create_task(command())
    await asyncio.wait_for(active.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert socket.outgoing == [EOF]
    socket.close.assert_awaited_once()


async def test_bounded_handshake_timeout(sprite, socket, monkeypatch):
    monkeypatch.setattr(process, "START_TIMEOUT", 0.01)
    with pytest.raises(SandboxError, match="did not start"):
        async with sprite.open_process(ARGV):
            pytest.fail("Missing handshake")
    socket.close.assert_awaited_once()


async def test_connection_error_sanitized(sprite, socket):
    process.connect.side_effect = OSError("private-key")
    with pytest.raises(SandboxError) as error:
        async with sprite.open_process(ARGV):
            pytest.fail("No connection")
    assert "private-key" not in str(error.value)


@pytest.mark.parametrize("disconnect", [True, False])
async def test_bridge_uses_separate_process(sprite, socket, disconnect):
    """The command and the helper have independent stdin and stdout streams."""
    socket.feed(SESSION, b'\x01{"ready":', b"\x01true}\n")
    replied = asyncio.Event()
    grant = Mock(command_seconds=300, request_count=1, read_count=1, insert_count=0)
    grant.write_warning.return_value = None
    grant.handle = AsyncMock(return_value={"ok": True, "rows": [{"name": "a"}]})

    async def exec_or_upload(method, path, **kwargs):
        if method == "PUT":
            assert path == "/dev/fs/write"
            assert kwargs["content"] == bridge._CLI.read_bytes()
            return {"size": len(kwargs["content"])}
        assert (method, path) == ("POST", "/dev/exec")
        argv = kwargs["json"]["argv"]
        response = {"type": "exec", "exit_status": 0}
        if argv[0] == "bash":
            assert argv[-1].endswith("ds rows db t")
            socket.feed(
                b'\x02{"op":"insert"}\n',
                b'\x01{"op":"rows","database":"db","table":"t"}\n',
            )
            await asyncio.wait_for(replied.wait(), 1)
            if disconnect:
                await asyncio.sleep(2)
                pytest.fail("The helper disconnected without cancelling the command")
            response["stdout"] = "rows from command"
        return response

    async def send(data):
        if data == EOF:
            socket.feed(EXIT)
            return
        assert data == b'\x00{"ok":true,"rows":[{"name":"a"}]}\n'
        if disconnect:
            socket.feed(OSError("internal details"))
        replied.set()

    socket.send = send
    sprite.client._request.side_effect = exec_or_upload
    result = await bridge.run_command(sprite, "ds rows db t", grant)
    grant.handle.assert_awaited_once_with(
        {"op": "rows", "database": "db", "table": "t"}
    )
    if disconnect:
        assert "disconnected" in result["error"] and "internal" not in result["error"]
        assert result["retryable"] is False
    else:
        assert result["stdout"] == "rows from command"
    assert result["internet_access"] is False
    assert result["datasette"]["rows_read"] == 1
    socket.close.assert_awaited_once()
