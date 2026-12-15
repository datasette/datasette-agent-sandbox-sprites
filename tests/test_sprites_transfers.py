import hashlib
import json
import struct
import sys
from pathlib import Path

import httpx2
import pytest
from datasette_agent_sandbox import SandboxError
from pytest_httpx2 import IteratorStream

from datasette_agent_sandbox_sprites import transfers
from datasette_agent_sandbox_sprites.client import SpritesClient

pytestmark = pytest.mark.asyncio
EXEC = "https://api.sprites.dev/v1/sprites/dev/exec"
REMOTE = "/tmp/data ' & $(x).db"
FRAMES = {"Sprites-Exec-Frames": "length"}


@pytest.fixture
def client():
    return SpritesClient("dummy-token")


def fingerprint(data):
    return {"size": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def frame(stream, data):
    return struct.pack(">BI", stream, len(data)) + data


EXIT = frame(3, b"\x00")


def mock_metadata(httpx2_mock, data):
    httpx2_mock.add_response(
        method="POST",
        url=EXEC,
        json={
            "type": "exec",
            "exit_status": 0,
            "stdout": json.dumps(fingerprint(data)),
        },
    )


async def test_remote_programs_detect_changed_file(tmp_path, monkeypatch, capsys):
    original = tmp_path / "snapshot"
    original.write_bytes(b"abc")
    monkeypatch.setattr(sys, "argv", ["-c", str(original), "10"])
    exec(transfers._FINGERPRINT, {})  # noqa: S102 - fixed guest program
    info = json.loads(capsys.readouterr().out)
    assert info == fingerprint(b"abc")
    stage = tmp_path / "staging"
    stage.mkdir()
    (stage / "0").write_bytes(b"xyz")
    monkeypatch.setattr(
        sys, "argv", ["-c", str(stage), str(original), "1", "3", info["sha256"]]
    )
    with pytest.raises(SystemExit) as caught:
        exec(transfers._ASSEMBLE, {})  # noqa: S102 - fixed guest program
    assert caught.value.code != 0
    assert original.read_bytes() == b"abc"


@pytest.mark.parametrize("data", [b"", bytes(range(256))])
async def test_upload_in_parts(client, httpx2_mock, monkeypatch, tmp_path, data):
    monkeypatch.setattr(transfers, "PART_BYTES", 100)
    source = tmp_path / "data"
    source.write_bytes(data)
    destination = tmp_path / "remote ' $(x).db"

    def put_part(request):
        assert request.url.path == "/v1/sprites/dev/fs/write"
        assert request.headers["Content-Type"] == "application/octet-stream"
        assert request.url.params["mkdirParents"] == "false"
        assert request.url.params["mode"] == "0644"
        path = Path(request.url.params["path"])
        assert path.parent.parent == tmp_path
        assert path.parent.stat().st_mode & 0o777 == 0o700
        path.write_bytes(request.content)
        return httpx2.Response(200, json={"size": len(request.content)})

    def assemble(request):
        # Exercise the fixed remote assembly program against the staged test files.
        argv = json.loads(request.content)["argv"]
        if argv[0] == "mkdir":
            assert argv[1:4] == ["-m", "0700", "--"]
            Path(argv[4]).mkdir(mode=0o700)
            return httpx2.Response(200, json={"type": "exec", "exit_status": 0})
        assert argv[:4] == ["python3", "-I", "-c", transfers._ASSEMBLE]
        assert argv[5] == str(destination)
        with monkeypatch.context() as patch:
            patch.setattr(sys, "argv", ["-c", *argv[4:]])
            exec(transfers._ASSEMBLE, {})  # noqa: S102 - fixed guest program
        return httpx2.Response(200, json={"type": "exec", "exit_status": 0})

    httpx2_mock.add_callback(put_part, method="PUT", is_reusable=True)
    httpx2_mock.add_callback(assemble, method="POST", url=EXEC, is_reusable=True)
    result = await transfers.upload(client, "dev", source, str(destination))
    assert result == fingerprint(data)
    assert destination.read_bytes() == data
    assert not list(tmp_path.glob(".ds-upload-*"))
    assert len(httpx2_mock.get_requests(method="PUT")) == (3 if data else 1)


async def test_short_upload_cleans_up_only_staging(client, httpx2_mock, tmp_path):
    source = tmp_path / "data"
    source.write_bytes(b"abc")
    httpx2_mock.add_response(method="PUT", json={"size": 2})
    httpx2_mock.add_response(
        method="POST",
        url=EXEC,
        json={"type": "exec", "exit_status": 0},
        is_reusable=True,
    )
    with pytest.raises(SandboxError, match="upload size"):
        await transfers.upload(client, "dev", source, REMOTE)
    mkdir, put, cleanup = httpx2_mock.get_requests()
    stage = put.url.params["path"].rsplit("/", 1)[0]
    assert stage.startswith("/tmp/.ds-upload-")
    assert json.loads(mkdir.content)["argv"][-1] == stage
    assert json.loads(cleanup.content)["argv"] == ["rm", "-rf", "--", stage]


@pytest.mark.parametrize("chunk_size", [1, 7, 1024])
async def test_download_frames(client, httpx2_mock, tmp_path, chunk_size):
    data = bytes(range(256))
    mock_metadata(httpx2_mock, data)
    content = frame(1, data[:17]) + frame(1, data[17:]) + EXIT
    chunks = [content[i : i + chunk_size] for i in range(0, len(content), chunk_size)]
    httpx2_mock.add_response(
        method="POST", headers=FRAMES, stream=IteratorStream(chunks)
    )
    target = tmp_path / "snapshot.db"
    assert await transfers.download(client, "dev", REMOTE, target, 256) == fingerprint(
        data
    )
    assert target.read_bytes() == data
    check, download = httpx2_mock.get_requests()
    assert json.loads(check.content)["argv"][-2:] == [REMOTE, "256"]
    assert download.headers["Sprites-Api-Version"] == "2026-12-01"
    assert download.headers["Authorization"] == "Bearer dummy-token"
    assert download.url.params.get_list("cmd") == ["cat", "--", REMOTE]
    assert download.url.params["frames"] == "length"


@pytest.mark.parametrize(
    "content",
    [
        frame(1, b"abc"),
        frame(1, b"abc") + EXIT[:-1],
        frame(1, b"abc") + frame(3, b"\x01"),
        frame(1, b"abc") + EXIT + b"extra",
        frame(1, b"abc") + frame(3, b""),
        frame(1, b"abc") + frame(2, b"failed") + EXIT,
        frame(1, b"abc") + frame(9, b"x") + EXIT,
        frame(1, b"abc")[:4],
        frame(1, b"abcd") + EXIT,
        frame(1, b"ab") + EXIT,
        frame(1, b"xyz") + EXIT,
        struct.pack(">BI", 1, 2**32 - 1),
    ],
)
async def test_download_rejects_partial_or_invalid_data(
    client, httpx2_mock, tmp_path, content
):
    mock_metadata(httpx2_mock, b"abc")
    httpx2_mock.add_response(method="POST", headers=FRAMES, content=content)
    target = tmp_path / "existing.db"
    target.write_bytes(b"original")
    with pytest.raises(SandboxError):
        await transfers.download(client, "dev", REMOTE, target, 3)
    assert target.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [target]


async def test_download_refuses_unframed_response(client, httpx2_mock, tmp_path):
    mock_metadata(httpx2_mock, b"")
    httpx2_mock.add_response(method="POST", content=EXIT)
    with pytest.raises(SandboxError, match="length-framed"):
        await transfers.download(client, "dev", REMOTE, tmp_path / "out", 5)
    assert not list(tmp_path.iterdir())


async def test_size_check_before_download(client, httpx2_mock, tmp_path):
    mock_metadata(httpx2_mock, b"toolarge")
    with pytest.raises(SandboxError, match="size"):
        await transfers.download(client, "dev", REMOTE, tmp_path / "out", 5)
    assert not list(tmp_path.iterdir())
    assert len(httpx2_mock.get_requests()) == 1


async def test_network_error_cleanup(client, httpx2_mock, tmp_path):
    mock_metadata(httpx2_mock, b"abc")
    httpx2_mock.add_exception(httpx2.ReadError("private details"))
    with pytest.raises(SandboxError) as caught:
        await transfers.download(client, "dev", REMOTE, tmp_path / "out", 5)
    assert "private details" not in str(caught.value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("corrupt", [True, False])
async def test_large_download_is_bounded_and_verified_across_ranges(
    client, httpx2_mock, tmp_path, monkeypatch, corrupt
):
    monkeypatch.setattr(transfers, "PART_BYTES", 4)
    data = b"0123456789"
    mock_metadata(httpx2_mock, data)
    offsets = []

    def part(request):
        cmd = request.url.params.get_list("cmd")
        assert cmd[:2] == ["dd", "if=" + REMOTE]
        assert "iflag=skip_bytes,count_bytes" in cmd
        offset = int(next(v[5:] for v in cmd if v.startswith("skip=")))
        size = int(next(v[6:] for v in cmd if v.startswith("count=")))
        assert 0 < size <= 4
        assert int(request.url.params["max_output_bytes"]) <= 5
        offsets.append(offset)
        block = data[offset : offset + size]
        if corrupt and offset == 4:
            block = b"xxxx"
        return httpx2.Response(200, headers=FRAMES, content=frame(1, block) + EXIT)

    httpx2_mock.add_callback(part, method="POST", is_reusable=True)
    target = tmp_path / "db"
    if corrupt:
        with pytest.raises(SandboxError, match="checksum"):
            await transfers.download(client, "dev", REMOTE, target, len(data))
        assert not target.exists()
    else:
        info = await transfers.download(client, "dev", REMOTE, target, len(data))
        assert info == fingerprint(data)
        assert target.read_bytes() == data
    assert offsets == [0, 4, 8]
