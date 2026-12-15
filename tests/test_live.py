"""Explicit opt-in to exercise a real, billable Sprite with synthetic data."""

import os

import pytest

from datasette_agent_sandbox.testing import check_backend
from datasette_agent_sandbox_sprites import SpritesBackend


@pytest.mark.skipif(
    os.getenv("SANDBOX_TEST_SPRITES") != "1",
    reason="Set SANDBOX_TEST_SPRITES=1 to provision a real Sprite",
)
async def test_live_sprite():
    backend = SpritesBackend(os.environ["DATASETTE_SECRETS_SPRITES_API_KEY"], {})
    await check_backend(backend, blob_bytes=9 * 1024 * 1024)
