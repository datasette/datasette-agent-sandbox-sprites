"""A non-TTY Sprites 2 exec session with separate stdin and stdout."""

import asyncio
import json
from contextlib import asynccontextmanager, suppress
from urllib.parse import quote, urlencode

from datasette_agent_sandbox import SandboxError
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .client import API, COLD_START_SECONDS, _validate_name

START_TIMEOUT = 30
STOP_TIMEOUT = 3


class SpriteProcess:
    def __init__(self, socket):
        self.socket = socket
        self.exited = False

    async def read(self):
        while not self.exited:
            try:
                frame = await self.socket.recv()
            except (OSError, WebSocketException):
                raise SandboxError("The Sprite process disconnected.") from None
            if not isinstance(frame, bytes) or not frame:
                raise SandboxError("Invalid Sprite process output.")
            if frame[0] == 1:
                if len(frame) > 1:
                    return frame[1:]
            elif frame[0] == 2:
                continue  # Never mix stderr into the caller's data stream.
            elif frame[0] == 3 and len(frame) == 2:
                self.exited = True
                if frame[1]:
                    raise SandboxError(f"Sprite process exited with status {frame[1]}.")
            else:
                raise SandboxError("Unexpected Sprite process frame.")
        return b""

    async def write(self, data):
        if self.exited:
            raise SandboxError("The Sprite process has exited.")
        try:
            await self.socket.send(b"\x00" + data)
        except (OSError, WebSocketException):
            raise SandboxError("Could not write to the Sprite process.") from None

    async def finish(self):
        if not self.exited:
            await self.socket.send(b"\x04")  # EOF
            while await self.read():
                pass


@asynccontextmanager
async def open_process(client, name, argv):
    if client.token_problem:
        raise SandboxError(client.token_problem)
    path = f"/{_validate_name(name)}/exec"
    query = urlencode({"cmd": argv, "tty": "false"}, doseq=True)
    try:
        socket = await connect(
            f"{API.replace('https://', 'wss://')}{path}?{query}",
            additional_headers=client.headers,
            max_queue=4,
            max_size=1024 * 1024 + 2,
            open_timeout=COLD_START_SECONDS,
            close_timeout=STOP_TIMEOUT,
        )
    except (OSError, WebSocketException):
        raise SandboxError("Could not connect to the Sprite process.") from None

    process = SpriteProcess(socket)
    session_id = None
    try:
        try:
            first = await asyncio.wait_for(socket.recv(), START_TIMEOUT)
            info = json.loads(first) if isinstance(first, str) else {}
            sid = info.get("session_id") if isinstance(info, dict) else None
            if (
                not isinstance(sid, str)
                or sid in ("", ".", "..")
                or info.get("type") != "session_info"
            ):
                raise ValueError
            session_id = quote(sid, safe="")
            if info.get("tty", False) is not False:
                raise ValueError
        except (OSError, WebSocketException, ValueError, RecursionError):
            raise SandboxError("The Sprite process did not start.") from None
        yield process
    finally:
        if session_id and not process.exited:
            with suppress(Exception):
                await asyncio.wait_for(process.finish(), STOP_TIMEOUT)
            # Closing the WebSocket alone leaves the exec session alive on Fly.
            if not process.exited:
                with suppress(SandboxError, asyncio.TimeoutError):
                    await asyncio.wait_for(
                        client._request(
                            "POST", f"{path}/{session_id}/kill", json={"signal": "TERM"}
                        ),
                        STOP_TIMEOUT,
                    )
        with suppress(Exception):
            await asyncio.wait_for(socket.close(), STOP_TIMEOUT)
