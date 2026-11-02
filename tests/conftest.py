"""Existing interaction tests model an active feeder without contacting hardware."""

from unittest.mock import AsyncMock

import pytest


@pytest.fixture(autouse=True)
def active_feeder_for_unit_tests(monkeypatch, request):
    if request.module.__name__.endswith("test_engagement_gate"):
        return
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.engagement_gate.allowed",
        AsyncMock(return_value=True),
    )

    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.chat_updates.recover_on_resume",
        AsyncMock(),
    )

    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.engagement_gate.defer", AsyncMock()
    )
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.engagement_gate.was_deferred",
        AsyncMock(return_value=False),
    )

    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.chat_updates.notice_enabled",
        AsyncMock(return_value=True),
    )

    for name in ("discard", "defer_social", "prune_deferred"):
        monkeypatch.setattr(
            "lnbits.extensions.cyberherd.services.engagement_gate." + name, AsyncMock()
        )
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.engagement_gate.was_discarded",
        AsyncMock(return_value=False),
    )
