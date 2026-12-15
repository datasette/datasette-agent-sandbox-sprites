"""Async client for the Sprites 2 HTTP API used by the agent tools."""

import json
import re

import httpx2
from datasette_agent_sandbox import SandboxError, SandboxGone

API = "https://api.sprites.dev/v1/sprites"
API_VERSION = "2026-12-01"
# Starting a new image can take several minutes before the command even runs.
COLD_START_SECONDS = 300


def token_problem(token):
    if not isinstance(token, str) or not token:
        return "Set SPRITES_API_KEY to a Sprites 2 organization token."
    if token.lower().startswith("flyv1 "):
        return (
            "SPRITES_API_KEY contains a FlyV1 account token. Open your Sprites 2 "
            "organization in the Fly.io dashboard and create a token on its Sprites page."
        )
    if not token.isprintable() or " " in token or not token.isascii():
        return "Set SPRITES_API_KEY to just the Sprites token, without spaces or an authorization header."
    return None


def _validate_name(name):
    if not (
        isinstance(name, str)
        and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", name)
        and "--" not in name
    ):
        raise SandboxError(
            "Invalid Sprite name. Use 1-64 letters, digits, dots, underscores or "
            "single hyphens, starting with a letter or digit."
        )
    return name


def _error_message(payload, fallback):
    error = payload.get("error", payload.get("errors"))
    details = error if isinstance(error, dict) and "error" in payload else payload
    message = details.get("message") or error or fallback
    if isinstance(message, (list, dict)):
        message = json.dumps(message)
    if details.get("code"):
        message = f"{details['code']}: {message}"
    if details.get("request_id"):
        message = f"{message} (request ID: {details['request_id']})"
    return str(message)


def _records(response):
    try:
        return [response.json()]
    except ValueError:
        # Lifecycle operations can also return newline-delimited events.
        return [
            json.loads(line) for line in response.content.split(b"\n") if line.strip()
        ]


def _result(response):
    """Accept ordinary JSON or a sequence of events, including errors on HTTP 200."""
    if response.status_code == 401:
        raise SandboxError(
            "Sprites authentication failed (HTTP 401). Check that SPRITES_API_KEY "
            "is a current token from the Sprites page of your Sprites 2 organization."
        )
    if response.status_code == 204:
        return None
    fallback = (
        "Invalid response from Sprites API"
        if response.is_success
        else f"Sprites API returned HTTP {response.status_code}"
    )
    try:
        records = _records(response)
    except ValueError:
        raise SandboxError(fallback) from None
    if not records or not all(isinstance(record, dict) for record in records):
        raise SandboxError(fallback)
    for record in records:
        if record.get("type") == "error" or "error" in record or "errors" in record:
            raise SandboxError(_error_message(record, fallback))
    if not response.is_success:
        raise SandboxError(_error_message(records[-1], fallback))
    return records[-1]


def _sprite_details(sprite, expected_name):
    if (
        not isinstance(sprite, dict)
        or not sprite.get("name")
        or sprite.get("type") not in (None, "sprite")
    ):
        raise SandboxError("Missing final Sprite details")
    if sprite["name"] != expected_name.lower():
        raise SandboxError("Sprites API returned an unexpected Sprite name")
    result = {key: sprite.get(key) for key in ("name", "status", "url")}
    for key in ("id", "backend", "current_checkpoint_id", "fork_origin", "last_error"):
        if key in sprite:
            result[key] = sprite[key]
    if isinstance(sprite.get("spend_limit"), dict):
        # Fly excludes retained storage from this monthly estimate.
        result["spend_limit"] = {
            **sprite["spend_limit"],
            "excludes_storage_at_rest": True,
        }
    config = sprite.get("config") or {}
    if isinstance(config, dict) and config:
        result["config"] = {
            key: config[key] for key in ("image_url", "ephemeral_disk") if key in config
        }
    # A public_url can still require authentication. Omit process arguments and grants.
    if isinstance(sprite.get("services"), dict):
        fields = ("endpoint", "exposure", "public_url", "internal_url")
        result["services"] = {
            name: {key: service[key] for key in fields if key in service}
            for name, service in sprite["services"].items()
            if isinstance(service, dict)
        }
    return result


class SpritesClient:
    def __init__(self, token):
        self.token_problem = token_problem(token)
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Sprites-Api-Version": API_VERSION,
        }

    async def _request(self, method, path="", *, timeout=90, **kwargs):
        if self.token_problem:
            raise SandboxError(self.token_problem)
        try:
            async with httpx2.AsyncClient(
                headers=self.headers, timeout=httpx2.Timeout(timeout, connect=10)
            ) as client:
                response = await client.request(method, API + path, **kwargs)
        except httpx2.TimeoutException:
            raise SandboxError(
                "Sprites API timed out. Check the result before retrying."
            ) from None
        except httpx2.RequestError as ex:
            raise SandboxError(
                f"Sprites API request failed ({type(ex).__name__})"
            ) from None
        try:
            return _result(response)
        except SandboxError as ex:
            if (
                response.status_code == 404
                and method in ("GET", "DELETE")
                and path.count("/") == 1
            ):
                raise SandboxGone(str(ex)) from None
            if method == "PUT" and response.status_code == 503:
                raise SandboxError(
                    f"{ex}. The write may have completed. Verify the file before retrying."
                ) from None
            raise

    async def create_sprite(self, name, image_url=None):
        # Sprites 2 starts new Sprites by default. Retain the plugin's lazy startup.
        body = {"name": _validate_name(name), "start": False}
        if image_url:
            body["config"] = {"image_url": image_url}
        result = await self._request("POST", json=body, timeout=600)
        return _sprite_details(result, name)

    async def get_sprite(self, name):
        result = await self._request("GET", f"/{_validate_name(name)}")
        return _sprite_details(result, name)

    async def fork_sprite(self, source, checkpoint_id, name):
        """Fork a durable Sprite and obtain its identity for later reuse and cleanup."""
        if not isinstance(checkpoint_id, str) or not checkpoint_id.strip():
            raise SandboxError("A checkpoint ID is required to fork a Sprite")
        name = _validate_name(name).lower()
        if name == _validate_name(source).lower():
            raise SandboxError("A fork must have a different name from its source")
        event = await self._request(
            "POST",
            f"/{source}/fork",
            json={"id": checkpoint_id, "new_sprite_name": name},
            timeout=600,
        )
        if not event or event.get("type") != "fork":
            raise SandboxError("Missing final Sprite fork result")
        if event.get("sprite_name", name) != name:
            raise SandboxError("Sprites API returned an unexpected fork name")
        # A fork event may omit the nested Sprite or its ID. Look it up once
        # instead of retrying the fork or treating its name as a durable identity.
        sprite = event.get("sprite")
        details = _sprite_details(sprite, name) if sprite is not None else {}
        if not details.get("id"):
            details = await self.get_sprite(name)
        if not isinstance(details.get("id"), str) or not details["id"]:
            raise SandboxError("Missing Sprite ID for the new fork")
        return details

    async def delete_sprite(self, name):
        result = await self._request("DELETE", f"/{_validate_name(name)}")
        if result is not None and result.get("type") != "sprite_deleted":
            raise SandboxError("Sprite deletion was not confirmed")
        return {"ok": True, "message": f"Sprite '{name}' deleted"}

    async def exec(self, name, argv, cwd=None, timeout_ms=None, max_output_bytes=None):
        body = {"argv": argv, "stream": False}
        if cwd is not None:
            body["cwd"] = cwd
        if timeout_ms is not None:
            if type(timeout_ms) is not int or not 1 <= timeout_ms <= 600_000:
                raise SandboxError("timeout_ms must be an integer between 1 and 600000")
            body["timeout_ms"] = timeout_ms
        if max_output_bytes is not None:
            body["max_output_bytes"] = max_output_bytes
        event = await self._request(
            "POST",
            f"/{_validate_name(name)}/exec",
            json=body,
            timeout=COLD_START_SECONDS + (timeout_ms or 30_000) / 1000,
        )
        if (
            not event
            or event.get("type") != "exec"
            or type(event.get("exit_status")) is not int
            or not isinstance(event.get("stdout", ""), str)
            or not isinstance(event.get("stderr", ""), str)
        ):
            raise SandboxError("Missing final exec result or exit status")
        result = {
            "stdout": event.get("stdout", ""),
            "stderr": event.get("stderr", ""),
            "exit_code": event["exit_status"],
        }
        if event.get("truncated"):
            result["truncated"] = True
        return result
