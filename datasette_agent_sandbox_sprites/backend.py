"""One persistent Fly Sprite per Datasette Agent conversation."""

import asyncio
import logging
from contextlib import suppress

from datasette_agent_sandbox import SandboxError, SandboxGone, validated_hosts

from . import transfers
from .client import SpritesClient, _validate_name
from .process import open_process

logger = logging.getLogger(__name__)

# Sprites 2 allows all destinations only when the rule set is empty.
OFFLINE = [{"domain": "*", "action": "deny"}]


def _rules(policy):
    if policy == {"mode": "offline"}:
        return OFFLINE
    if policy == {"mode": "unrestricted"}:
        return []
    if (
        isinstance(policy, dict)
        and policy.keys() == {"mode", "hosts"}
        and policy["mode"] == "hosts"
    ):
        # An empty list would mean unrestricted egress on Fly. Validate again
        # here since a policy may also have come from Datasette's internal DB.
        hosts = validated_hosts(policy["hosts"])
        return [{"domain": host, "action": "allow"} for host in hosts]
    raise SandboxError("Unsupported Sprites network policy.")


class Sprite:
    def __init__(self, client, details, cwd):
        self.client = client
        self.name = _validate_name(details["name"])
        self.id = details.get("id")
        if not isinstance(self.id, str) or not self.id:
            raise SandboxError("Fly did not return the Sprite ID.")
        self.cwd = cwd
        self.details = details
        self.policy_path = f"/{self.name}/policy/network"

    async def info(self):
        # Creation and get() both fetch current details from Fly.
        return {**self.details, "cwd": self.cwd}

    async def exec(self, argv, *, cwd=None, timeout_ms=30000, max_output_bytes=65536):
        return await self.client.exec(
            self.name,
            argv,
            cwd=self.cwd if cwd is None else cwd,
            timeout_ms=timeout_ms,
            max_output_bytes=max_output_bytes,
        )

    async def upload(self, local, remote):
        return await transfers.upload(self.client, self.name, local, remote)

    async def download(self, remote, local, max_bytes):
        return await transfers.download(
            self.client, self.name, remote, local, max_bytes
        )

    def open_process(self, argv):
        return open_process(self.client, self.name, argv)

    async def network_matches(self, policy):
        expected = _rules(policy)
        observed = await self.client._request("GET", self.policy_path)
        if not observed or not isinstance(observed.get("rules"), list):
            raise SandboxError("Fly did not report this Sprite's network policy.")
        return observed["rules"] == expected

    async def set_network_policy(self, policy):
        rules = _rules(policy)
        # A fresh Sprite can exist before its policy endpoint is ready.
        # Only retry an idempotent deny rule, never a grant or a command.
        for delay in (1, 2, None):
            try:
                if rules:
                    await self.client._request(
                        "POST", self.policy_path, json={"rules": rules}, timeout=300
                    )
                else:
                    await self.client._request("DELETE", self.policy_path, timeout=300)
                if not await self.network_matches(policy):
                    raise SandboxError(
                        "Fly did not confirm the requested network policy."
                    )
                return
            except SandboxError as ex:
                if rules != OFFLINE or str(ex) != "sprite_unavailable" or delay is None:
                    raise
                await asyncio.sleep(delay)


class SpritesBackend:
    key = "sprites"
    persistent = True
    network_policies = frozenset({"offline", "hosts", "unrestricted"})
    supports_bridge = True
    max_database_mb = 1024

    def __init__(self, token, config):
        self.client = SpritesClient(token)
        self.cwd = config.get("cwd") or "/tmp"
        if (
            not isinstance(self.cwd, str)
            or not self.cwd.startswith("/")
            or "\0" in self.cwd
        ):
            raise SandboxError("The Sprite cwd must be an absolute directory path.")
        self.image_url = config.get("image_url")
        self.template = config.get("template")

    async def create(self, name):
        if self.template is not None:
            if not isinstance(self.template, dict) or not all(
                self.template.get(k) for k in ("sprite", "checkpoint")
            ):
                raise SandboxError(
                    "The configured Sprite template requires sprite and checkpoint."
                )
            details = await self.client.fork_sprite(
                self.template["sprite"], self.template["checkpoint"], name
            )
        else:
            details = await self.client.create_sprite(name, image_url=self.image_url)
        sprite = Sprite(self.client, details, self.cwd)
        try:
            await sprite.set_network_policy({"mode": "offline"})
        except BaseException:
            # No conversation binding exists yet to clean up this Sprite later.
            try:
                await self.destroy(name, sprite.id)
            except SandboxError as ex:
                logger.warning(
                    "Could not remove unprovisioned Sprite %s (%s): %s",
                    name,
                    sprite.id,
                    ex,
                )
            raise
        return sprite

    async def get(self, name, sandbox_id):
        details = await self.client.get_sprite(name)
        sprite = Sprite(self.client, details, self.cwd)
        if sprite.id != sandbox_id:
            raise SandboxError(
                "The Sprite ID has changed. The replacement was left alone."
            )
        return sprite

    async def destroy(self, name, sandbox_id):
        # A missing Sprite is already clean. Never delete a replacement by name.
        with suppress(SandboxGone):
            await self.get(name, sandbox_id)
            await self.client.delete_sprite(name)

    async def shutdown(self):
        # Sprites persist independently of the Datasette process.
        pass
