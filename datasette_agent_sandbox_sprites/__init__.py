"""One persistent Fly Sprite per Datasette Agent conversation."""

from datasette import hookimpl

__all__ = ["Sprite", "SpritesBackend"]


@hookimpl
def register_secrets():
    from datasette_secrets import Secret

    return [
        Secret(
            name="SPRITES_API_KEY",
            description="Organization token for the Sprites 2 sandbox backend.",
            obtain_url="https://fly.io/dashboard",
            obtain_label="Open your Sprites 2 organization",
        )
    ]


@hookimpl
async def register_agent_sandbox_backends(datasette):
    from datasette_secrets import get_secret

    token = await get_secret(datasette, "SPRITES_API_KEY")
    if not token:
        return []
    config = datasette.plugin_config("datasette-agent-sandbox-sprites") or {}
    return [SpritesBackend(token, config)]


# Importing the sandbox API can trigger Datasette plugin discovery. Define the
# hooks first so they are visible even when this package is imported directly.
from .backend import Sprite, SpritesBackend  # noqa: E402
