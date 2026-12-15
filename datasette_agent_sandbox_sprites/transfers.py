"""Bounded-memory transfers of standalone files over the Sprites 2 control plane."""

import asyncio
import hashlib
import json
import os
import re
import secrets
import struct
import tempfile
from contextlib import suppress
from pathlib import Path, PurePosixPath

import httpx2
from datasette_agent_sandbox import SandboxError

from .client import API, COLD_START_SECONDS, _validate_name

PART_BYTES = 4 * 1024 * 1024
TIMEOUT_MS = 600_000

# Run fixed programs on the Sprite. Paths and metadata are always argv elements.
_ASSEMBLE = """
import hashlib, os, pathlib, sys
stage = pathlib.Path(sys.argv[1])
target, parts, size, expected = sys.argv[2:]
digest = hashlib.sha256()
with (stage / "complete").open("xb") as out:
    os.fchmod(out.fileno(), 0o600)
    for index in range(int(parts)):
        part = stage / str(index)
        with part.open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
                out.write(block)
        part.unlink()
    if out.tell() != int(size) or digest.hexdigest() != expected:
        sys.exit(1)
os.replace(stage / "complete", target)
stage.rmdir()
"""

_FINGERPRINT = """
import hashlib, json, os, stat, sys
path, limit = sys.argv[1:]
info = os.stat(path)
if not stat.S_ISREG(info.st_mode):
    sys.exit(1)
if info.st_size > int(limit):
    sys.exit(2)
digest = hashlib.sha256()
with open(path, "rb") as source:
    for block in iter(lambda: source.read(1024 * 1024), b""):
        digest.update(block)
print(json.dumps(dict(size=info.st_size, sha256=digest.hexdigest())))
"""


def _validate_path(remote):
    if not isinstance(remote, str) or not remote.startswith("/") or "\0" in remote:
        raise SandboxError("An absolute file path on the Sprite is required")
    if remote.rsplit("/", 1)[-1] in ("", ".", ".."):
        raise SandboxError("Expected a file on the Sprite")


async def upload(client, name, local: Path, remote: str):
    """PUT distinct parts, then verify and publish on the same remote filesystem."""
    _validate_name(name)
    _validate_path(remote)
    stage = str(PurePosixPath(remote).parent / (".ds-upload-" + secrets.token_hex(16)))
    digest = hashlib.sha256()
    size = parts = 0
    # Fly writes as root but executes as the image user. Keep readable
    # chunks inside a private directory owned by that user.
    created = await client.exec(name, ["mkdir", "-m", "0700", "--", stage])
    if created["exit_code"]:
        raise SandboxError("Could not prepare a private directory on the Sprite.")
    staged = True
    try:
        with local.open("rb") as source:
            while True:
                block = await asyncio.to_thread(source.read, PART_BYTES)
                if not block and parts:
                    break
                result = await client._request(
                    "PUT",
                    f"/{name}/fs/write",
                    params={
                        "path": f"{stage}/{parts}",
                        "mkdirParents": False,
                        "mode": "0644",
                    },
                    headers={"Content-Type": "application/octet-stream"},
                    content=block,
                    timeout=COLD_START_SECONDS + 90,
                )
                if (
                    not result
                    or type(result.get("size")) is not int
                    or result["size"] != len(block)
                ):
                    raise SandboxError("Sprite did not confirm the upload size")
                digest.update(block)
                size += len(block)
                parts += 1
        result = await client.exec(
            name,
            [
                "python3",
                "-I",
                "-c",
                _ASSEMBLE,
                stage,
                remote,
                str(parts),
                str(size),
                digest.hexdigest(),
            ],
            timeout_ms=TIMEOUT_MS,
        )
        if result["exit_code"]:
            raise SandboxError("Could not verify and publish the uploaded file")
        staged = False
        return {"size": size, "sha256": digest.hexdigest()}
    except OSError:
        raise SandboxError("Could not read the local file for upload") from None
    finally:
        if staged:
            # A failed PUT can leave a partial file. Only remove this upload's staging directory.
            with suppress(SandboxError):
                await client.exec(name, ["rm", "-rf", "--", stage])


async def _receive(response, target, size, digest):
    """A transport chunk can split any header or contain several exec frames."""
    if response.status_code != 200:
        raise SandboxError(f"Sprite download failed (HTTP {response.status_code})")
    if response.headers.get("Sprites-Exec-Frames") != "length":
        raise SandboxError("Sprite did not confirm length-framed output")
    buffer = bytearray()
    remaining = 0
    done = False
    async for chunk in response.aiter_bytes():
        buffer.extend(chunk)
        while buffer:
            if done:
                raise SandboxError("Unexpected output after Sprite download exit")
            if not remaining:
                if len(buffer) < 5:
                    break
                stream, remaining = struct.unpack_from(">BI", buffer)
                del buffer[:5]
                if stream == 1:
                    if remaining > size:
                        raise SandboxError("Sprite sent more bytes than expected")
                    size -= remaining
                elif stream != 3 or remaining != 1:
                    # A nonempty stderr stream from cat also indicates a failure.
                    raise SandboxError("Unexpected output from Sprite download")
                if not remaining or not buffer:
                    continue
            count = min(remaining, len(buffer))
            if stream == 3:
                if buffer[0]:
                    raise SandboxError("Sprite download command failed")
                done = True
            else:
                data = buffer[:count]
                digest.update(data)
                await asyncio.to_thread(target.write, data)
            del buffer[:count]
            remaining -= count
    if not done or size:
        raise SandboxError("Incomplete Sprite download")


async def download(client, name, remote: str, local: Path, max_bytes: int):
    """Verify a bounded binary stream before replacing the destination."""
    _validate_name(name)
    _validate_path(remote)
    if type(max_bytes) is not int or max_bytes < 0:
        raise SandboxError("Invalid download size limit")
    result = await client.exec(
        name,
        ["python3", "-I", "-c", _FINGERPRINT, remote, str(max_bytes)],
        timeout_ms=TIMEOUT_MS,
        max_output_bytes=1024,
    )
    if result["exit_code"] == 2:
        raise SandboxError("Sprite file exceeds the download size limit")
    if result["exit_code"] or result.get("truncated"):
        raise SandboxError("Could not fingerprint the Sprite file")
    try:
        metadata = json.loads(result["stdout"])
        size, checksum = metadata["size"], metadata["sha256"]
    except (ValueError, TypeError, KeyError):
        raise SandboxError("Invalid Sprite file metadata") from None
    if type(size) is not int or not 0 <= size <= max_bytes:
        raise SandboxError("Invalid or excessive Sprite file size")
    if not isinstance(checksum, str) or not re.fullmatch("[a-f0-9]{64}", checksum):
        raise SandboxError("Invalid Sprite file checksum")

    digest = hashlib.sha256()
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=local.parent, delete=False) as target:
            temporary = Path(target.name)
            async with httpx2.AsyncClient(
                headers=client.headers,
                timeout=httpx2.Timeout(
                    TIMEOUT_MS / 1000 + COLD_START_SECONDS, connect=10
                ),
            ) as http:
                # Fly rejects large max_output_bytes values. Read a frozen
                # snapshot in bounded ranges, verifying one digest for all parts.
                for offset in range(0, max(1, size), PART_BYTES):
                    length = min(PART_BYTES, size - offset)
                    cmd = (
                        ["cat", "--", remote]
                        if size <= PART_BYTES
                        else [
                            "dd",
                            "if=" + remote,
                            "bs=1048576",
                            "iflag=skip_bytes,count_bytes",
                            f"skip={offset}",
                            f"count={length}",
                            "status=none",
                        ]
                    )
                    async with http.stream(
                        "POST",
                        f"{API}/{name}/exec",
                        params={
                            "cmd": cmd,
                            "frames": "length",
                            "max_output_bytes": length + 1,
                            "timeout_ms": TIMEOUT_MS,
                        },
                        headers={
                            "Content-Type": "application/octet-stream",
                            "Accept-Encoding": "identity",
                        },
                    ) as response:
                        await _receive(response, target, length, digest)
        if digest.hexdigest() != checksum:
            raise SandboxError("Sprite download checksum mismatch")
        os.replace(temporary, local)
        temporary = None
        return {"size": size, "sha256": checksum}
    except httpx2.RequestError as ex:
        raise SandboxError(f"Sprite download failed ({type(ex).__name__})") from None
    except OSError:
        raise SandboxError("Could not save the downloaded file") from None
    finally:
        if temporary:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
