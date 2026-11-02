"""Paused interactions must not consume admission or payment identity."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from lnbits.extensions.cyberherd import crud
from lnbits.extensions.cyberherd.services import (
    engagement_gate,
    headbutt,
    subscriptions,
)
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    audit_db as _audit_db,
)
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    save_settings,
)

# SQL identifiers come only from disposable database fixtures.
# ruff: noqa: S608
audit_db = _audit_db


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "paused,expected", [(False, True), (True, False), (None, False)]
)
async def test_confirmed_feeder_state_controls_interactions(
    monkeypatch, paused, expected
):
    client = SimpleNamespace(
        get_feeder_override_state=AsyncMock(return_value=paused), close=AsyncMock()
    )
    monkeypatch.setattr(
        "lnbits.extensions.lightning_goats.crud.get_settings",
        AsyncMock(
            return_value=SimpleNamespace(
                openhab_url="http://example.test", openhab_auth="test"
            )
        ),
    )
    monkeypatch.setattr(
        "lnbits.extensions.lightning_goats.services.openhab.OpenHABService",
        lambda *args: client,
    )
    assert await engagement_gate.allowed("owner") is expected
    client.close.assert_awaited_once()


@pytest.mark.anyio
async def test_paused_social_event_has_no_points_or_processed_marker(
    audit_db, monkeypatch
):
    settings = await save_settings(tracked_event_ids=["e" * 64])
    monkeypatch.setattr(engagement_gate, "allowed", AsyncMock(return_value=False))
    monkeypatch.setattr(
        subscriptions.nostr_helpers, "verify_event_signature", lambda event: True
    )
    event = {
        "id": "c" * 64,
        "pubkey": "a" * 64,
        "kind": 6,
        "created_at": 1,
        "tags": [["e", "e" * 64]],
    }
    observe = AsyncMock()
    monkeypatch.setattr(crud, "observe_engagement", observe)
    assert not await subscriptions.process_event_for_user(
        "owner", event, settings, None
    )
    observe.assert_not_awaited()
    assert not await crud.is_event_processed("owner", event["id"], note_id="e" * 64)


@pytest.mark.anyio
async def test_paused_headbutt_defers_payment_and_membership_effects(monkeypatch):
    monkeypatch.setattr(engagement_gate, "allowed", AsyncMock(return_value=False))
    service = headbutt.EnhancedHeadbuttService(user_id="owner")
    effect = AsyncMock()
    attempt = AsyncMock()
    monkeypatch.setattr(service, "_attempt_headbutt_locked", attempt)
    assert (
        await service.attempt_headbutt(SimpleNamespace(), payment_effect=effect) is None
    )
    effect.assert_not_awaited()
    attempt.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.parametrize("active_target", [False, True])
async def test_deferred_zap_only_applies_to_active_target_after_resume(
    audit_db, monkeypatch, active_target
):
    from lnbits.extensions.cyberherd.services import payment_coordinator
    from lnbits.extensions.cyberherd.tests.test_stream_integration import HOST
    from lnbits.extensions.cyberherd.tests.test_tracking_targets import sign

    note = sign(1, [["t", "cyberherd"]], "#CyberHerd")
    settings = await save_settings(
        herd_wallet="herd",
        source_wallet="source",
        nostr_pubkey_override=HOST,
        computed_effective_pubkey=HOST,
        tracked_event_ids=[note["id"]],
    )
    request = sign(
        9734, [["e", note["id"]], ["p", HOST], ["amount", "21000"]], key="4" * 64
    )
    payment = SimpleNamespace(
        wallet_id="herd",
        success=True,
        amount=21000,
        payment_hash="d" * 64,
        extra={"nostr": request},
    )
    state = [False]

    async def available(owner):
        return state[0]

    monkeypatch.setattr(engagement_gate, "allowed", available)
    monkeypatch.setattr(
        subscriptions, "_is_tracked_event", AsyncMock(return_value=active_target)
    )
    monkeypatch.setattr(
        subscriptions.nostr_helpers, "query_events", AsyncMock(return_value=[note])
    )
    trigger = AsyncMock(return_value={"status": "new"})
    monkeypatch.setattr(payment_coordinator, "trigger_headbutt_from_zap", trigger)
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.services.leaderboard.broadcast_leaderboard_update",
        AsyncMock(),
    )
    monitor = payment_coordinator.PaymentCoordinatorService(user_id="owner")
    assert not await monitor._process_payment_for_zap(
        payment, settings_override=settings
    )
    trigger.assert_not_awaited()
    state[0] = True
    result = await monitor._process_payment_for_zap(payment, settings_override=settings)
    assert bool(result) is active_target
    assert trigger.await_count == int(active_target)


@pytest.mark.anyio
async def test_resume_recovery_restricts_to_active_note_ids(monkeypatch):
    from lnbits.extensions.cyberherd.services import chat_updates

    recover = AsyncMock()
    monkeypatch.setattr(subscriptions, "force_requery_for_user", recover)
    await chat_updates.recover_on_resume("owner")
    recover.assert_awaited_once_with(None, "owner", active_targets_only=True)


@pytest.mark.anyio
async def test_pause_before_social_mutation_cannot_award_points(audit_db, monkeypatch):
    settings = await save_settings(tracked_event_ids=["e" * 64])
    monkeypatch.setattr(engagement_gate, "allowed", AsyncMock(return_value=False))
    observe = AsyncMock()
    monkeypatch.setattr(crud, "observe_engagement", observe)
    event = {"id": "c" * 64, "pubkey": "a" * 64, "kind": 7, "created_at": 1}
    assert not await subscriptions._observe_qualifying_engagement(
        "owner", event, "e" * 64, settings
    )
    observe.assert_not_awaited()


@pytest.mark.anyio
async def test_deleted_availability_category_never_queues_notice(audit_db, monkeypatch):
    from lnbits.extensions.cyberherd.services import chat_updates
    from lnbits.extensions.cyberherd.tests.test_treats import rows
    from lnbits.extensions.cyberherd_messaging import crud as messages

    monkeypatch.setattr(messages, "ensure_default_templates", AsyncMock())
    monkeypatch.setattr(messages, "get_message_templates", AsyncMock(return_value=[]))
    assert not await chat_updates.queue_notice(
        "owner",
        "herd",
        "feeder_requests_enabled",
        {},
        "resume",
        None,
        destination="note",
    )
    assert not await rows("message")


@pytest.mark.anyio
async def test_stale_deferred_zaps_and_social_are_deleted_without_credit(
    audit_db, monkeypatch
):
    from lnbits.extensions.cyberherd.services import treats

    settings = await save_settings(tracked_event_ids=["a" * 64])
    zap = "1" * 64
    social = {"id": "2" * 64, "pubkey": "3" * 64, "kind": 7, "tags": [["e", "b" * 64]]}
    await engagement_gate.defer("owner", zap, target="b" * 64)
    await engagement_gate.defer_social("owner", social)
    await engagement_gate.defer("owner", "4" * 64, target="a" * 64)
    result = await engagement_gate.prune_deferred("owner", settings)
    assert result == {
        "deleted_zaps": 1,
        "deleted_social": 1,
        "kept": 1,
        "unresolved": 0,
    }
    assert not await engagement_gate.was_deferred("owner", zap)
    assert await engagement_gate.was_discarded("owner", zap)
    assert await engagement_gate.was_discarded("owner", social["id"])
    assert (
        await treats.record(treats.key("deferred-social", "owner", social["id"]))
        is None
    )
    assert await engagement_gate.was_deferred("owner", "4" * 64)
    assert not await crud.get_active_cyberherd_members("owner")
    marker = await crud.db.fetchone(
        f"SELECT event_type,note_id FROM {crud.db.references_schema}processed_events "
        "WHERE user_id='owner' AND event_hash=:event",
        {"event": zap},
    )
    assert marker["event_type"] == "deferred_discarded" and marker["note_id"] == ""
    assert (await engagement_gate.prune_deferred("owner", settings))[
        "deleted_zaps"
    ] == 0


@pytest.mark.anyio
async def test_stream_alias_is_active_but_other_owner_and_empty_discovery_are_safe(
    audit_db,
):
    settings = await save_settings(
        tracked_event_ids=["a" * 64],
        tracked_event_addresses={
            "a" * 64: "30311:host:stream",
            "b" * 64: "30311:host:stream",
        },
    )
    await engagement_gate.defer("owner", "1" * 64, target="b" * 64)
    await engagement_gate.defer("other", "2" * 64, target="c" * 64)
    assert (await engagement_gate.prune_deferred("owner", settings))["kept"] == 1
    settings.tracked_event_ids = []
    assert (await engagement_gate.prune_deferred("owner", settings))[
        "deleted_zaps"
    ] == 0
    assert await engagement_gate.was_deferred("other", "2" * 64)


@pytest.mark.anyio
async def test_legacy_deferred_marker_resolves_target_from_wallet_history(
    audit_db, monkeypatch
):
    from lnbits.extensions.cyberherd.services import treats

    settings = await save_settings(herd_wallet="herd", tracked_event_ids=["a" * 64])
    identity = "1" * 64
    await treats.put(
        treats.key("deferred-zap", "owner", identity),
        "owner",
        "deferred-zap",
        "recorded",
        {},
        insert=True,
    )
    history = AsyncMock(
        return_value=[
            SimpleNamespace(
                payment_hash=identity, extra={"nostr": {"tags": [["e", "b" * 64]]}}
            )
        ]
    )
    monkeypatch.setattr("lnbits.core.services.payments.get_payments", history)
    result = await engagement_gate.prune_deferred("owner", settings)
    assert result["deleted_zaps"] == 1
    assert history.await_args.kwargs["wallet_id"] == "herd"
    assert await engagement_gate.was_discarded("owner", identity)


@pytest.mark.anyio
async def test_discarded_zap_cannot_be_recredited_by_payment_retry(
    audit_db, monkeypatch
):
    from lnbits.extensions.cyberherd.services import payment_coordinator

    settings = await save_settings(herd_wallet="herd", tracked_event_ids=["a" * 64])
    identity = "1" * 64
    await engagement_gate.defer("owner", identity, target="b" * 64)
    await engagement_gate.prune_deferred("owner", settings)
    gate = AsyncMock(return_value=True)
    monkeypatch.setattr(engagement_gate, "allowed", gate)
    payment = SimpleNamespace(
        wallet_id="herd", success=True, amount=1000, payment_hash=identity
    )
    monitor = payment_coordinator.PaymentCoordinatorService(user_id="owner")
    assert not await monitor._process_payment_for_zap(
        payment, settings_override=settings
    )
    gate.assert_not_awaited()
    assert not await engagement_gate.was_deferred("owner", identity)


@pytest.mark.anyio
async def test_failed_discard_receipt_does_not_delete_deferred_work(
    audit_db, monkeypatch
):
    from lnbits.extensions.cyberherd.services import treats

    identity = "1" * 64
    await engagement_gate.defer("owner", identity, target="b" * 64)
    monkeypatch.setattr(
        crud, "register_processed_payment", AsyncMock(return_value=False)
    )
    with pytest.raises(RuntimeError, match="discarded-interaction receipt"):
        await engagement_gate.discard(
            "owner", identity, treats.key("deferred-zap", "owner", identity)
        )
    assert await engagement_gate.was_deferred("owner", identity)
    assert not await engagement_gate.was_discarded("owner", identity)
