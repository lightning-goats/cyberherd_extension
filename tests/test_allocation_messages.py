"""Herd snapshots use the committed allocation and one durable interaction message."""

import asyncio

import pytest

from lnbits.extensions.cyberherd import crud
from lnbits.extensions.cyberherd.services import allocations, treats
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    add_member,
    save_settings,
)
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    audit_db as _audit_db,
)
from lnbits.extensions.cyberherd.tests.test_messaging_template_storage import (
    messaging_db as _messaging_db,
)
from lnbits.extensions.cyberherd.tests.test_treats import PUBKEY, ROOT, rows
from lnbits.extensions.cyberherd_messaging import crud as messages_crud
from lnbits.extensions.cyberherd_messaging import migrations
from lnbits.extensions.cyberherd_messaging import services as messages

audit_db = _audit_db
messaging_db = _messaging_db


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def isolated_notification_lock(monkeypatch):
    monkeypatch.setattr(treats, "_lock", asyncio.Lock())


async def setup():
    await save_settings(
        herd_wallet="herd",
        source_wallet="source",
        zap_wallet="goats@example.test",
        minimum_sats=21,
        member_allocation_percent=10,
        midnight_reset_enabled=False,
    )
    await add_member(pubkey=PUBKEY, amount=21, display_name="Alice")
    await allocations.initialize("owner")


async def queue(pubkey=PUBKEY, source="zap", event_type="member_increase"):
    return await treats.queue_member(
        event_type,
        "owner",
        {"member_pubkey": pubkey, "source_event_id": source, "increase_amount": 21},
        "herd",
        [ROOT],
        "cyberherd",
    )


@pytest.mark.anyio
async def test_changed_allocation_snapshot_is_frozen_and_unchanged_share_is_skipped(
    audit_db,
):
    await setup()
    await crud.update_and_activate_member(PUBKEY, 21, "owner")
    await queue(source="solo")
    assert "herd_shares" not in (await rows("message"))[0]["data"]["values"]
    await add_member(pubkey="b" * 64, amount=42, display_name="Bob")
    state = await allocations.capture("owner")
    with allocations.use(state):
        # Another committed mutation must not alter this interaction's snapshot.
        await add_member(pubkey="c" * 64, amount=42, display_name="Carol")
        await queue(pubkey="b" * 64, source="join", event_type="new_member")
    message = next(
        r
        for r in await rows("message")
        if r["data"]["values"]["source_event_id"] == "join"
    )
    snapshot = message["data"]["values"]["herd_shares"]
    assert [(r["name"], r["share_percent"]) for r in snapshot["members"]] == [
        ("Alice", 5),
        ("Bob", 5),
    ]
    assert sum(r["share_percent"] for r in snapshot["members"]) == 10
    assert message["data"]["values"]["current_score"]["share_percent"] == 5
    assert allocations.frozen("owner") is None


@pytest.mark.anyio
async def test_live_recovery_aliases_and_concurrent_delivery_create_one_message(
    audit_db,
):
    await setup()
    await asyncio.gather(
        queue(source="1" * 64), queue(source="msg:" + "1" * 64, event_type="new_member")
    )
    assert len(await rows("message")) == 1
    await treats.cycle("owner", reset=True)
    await queue(source="1" * 64)
    assert len(await rows("message")) == 1


@pytest.mark.anyio
async def test_snapshot_context_does_not_leak_into_background_tasks(audit_db):
    await setup()
    state = await allocations.capture("owner")

    async def child():
        return allocations.frozen("owner")

    with allocations.use(state):
        assert allocations.frozen("owner") is state
        assert await asyncio.create_task(child()) is None


@pytest.mark.anyio
async def test_manual_removal_queues_one_snapshot_and_repeated_removal_is_quiet(
    audit_db,
):
    await setup()
    await add_member(pubkey="b" * 64, amount=21, display_name="Bob")
    async with allocations.removal("owner", "b" * 64):
        await crud.deactivate_cyberherd_member("b" * 64, "owner")
    async with allocations.removal("owner", "b" * 64):
        await crud.deactivate_cyberherd_member("b" * 64, "owner")
    notices = await rows("message")
    assert len(notices) == 1 and notices[0]["data"]["event_type"] == "member_removed"
    assert (
        notices[0]["data"]["values"]["herd_shares"]["members"][0]["share_percent"] == 10
    )


@pytest.mark.anyio
async def test_rendered_snapshot_is_editable_and_payouts_keep_their_own_breakdown(
    messaging_db,
):
    await messages_crud.ensure_default_templates("owner")
    await messages_crud.update_message_template(
        "owner",
        "cyber_herd_share_header",
        "0",
        "Herd shares from a {pool_percent}% pool:",
    )
    snapshot = {
        "pool_percent": 10,
        "members": [
            {"name": "Alice", "pubkey": PUBKEY, "share_percent": 4.2},
            {"name": "Bob", "pubkey": "b" * 64, "share_percent": 5.8},
        ],
    }
    content = await messages.render_member_message(
        "member_removed", {"name": "Carol", "herd_shares": snapshot}, PUBKEY, "owner"
    )
    assert "Herd shares from a 10% pool:" in content
    assert "🐐 Alice — 4.2%" in content and "🐐 Bob — 5.8%" in content
    paid = await messages.render_member_message(
        "cyber_herd_treats", {"name": "Alice", "new_amount": 10}, PUBKEY, "owner"
    )
    assert "Herd shares" not in paid
    await messages_crud.delete_templates_by_category("owner", "cyber_herd_share_header")
    content = await messages.render_member_message(
        "member_removed", {"name": "Carol", "herd_shares": snapshot}, PUBKEY, "owner"
    )
    assert "has left" in content and "Alice —" not in content


@pytest.mark.anyio
async def test_upgrade_seeds_once_and_preserves_custom_labels(messaging_db):
    await messages_crud.ensure_default_templates("owner")
    await messages_crud.update_message_template(
        "owner", "cyber_herd_share_row", "0", "Custom {name}: {share_percent}%"
    )
    await migrations.seed_allocation_messages(messaging_db)
    assert (await messages_crud.get_message_templates("owner", "cyber_herd_share_row"))[
        0
    ].content.startswith("Custom")
    await messages_crud.delete_templates_by_category("owner", "cyber_herd_share_row")
    await migrations.seed_allocation_messages(messaging_db)
    assert not await messages_crud.get_message_templates(
        "owner", "cyber_herd_share_row"
    )


@pytest.mark.anyio
async def test_one_public_event_for_recovery_and_live_duplicate(audit_db, monkeypatch):
    from unittest.mock import AsyncMock

    await setup()
    await queue(source="1" * 64)
    await queue(source="msg:" + "1" * 64, event_type="new_member")
    published = []

    async def publish(content, **kwargs):
        signed = {"id": "e" * 64, "content": content, "tags": []}
        await kwargs["persist_signed"](signed)
        kwargs["receipt"].update(event_id=signed["id"], submitted=True)
        published.append(signed)
        return True

    monkeypatch.setattr(messages, "publish_note", publish)
    monkeypatch.setattr(
        messages, "render_member_message", AsyncMock(return_value="Update")
    )
    monkeypatch.setattr(messages, "send_to_websocket_clients", AsyncMock())
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.utils.common.is_extension_enabled_for_user",
        AsyncMock(return_value=True),
    )
    await treats.process_once()
    await treats.process_once()
    assert len(published) == 1
    assert len(await rows("message")) == 1


@pytest.mark.anyio
async def test_existing_message_receipts_are_indexed_before_new_delivery(audit_db):
    await save_settings()
    source = "1" * 64
    await treats.put(
        "legacy",
        "owner",
        "message",
        "submitted",
        {
            "pubkey": PUBKEY,
            "event_type": "member_increase",
            "values": {"source_event_id": source},
        },
    )
    await allocations.initialize("owner")
    await queue(source="msg:" + source, event_type="new_member")
    assert len(await rows("message")) == 1


@pytest.mark.anyio
async def test_admission_callback_uses_its_committed_snapshot(audit_db, monkeypatch):
    from types import SimpleNamespace

    from lnbits.extensions.cyberherd.services import headbutt

    await setup()
    await add_member(pubkey="b" * 64, amount=21, display_name="Bob")
    await allocations.initialize("owner")
    service = headbutt.EnhancedHeadbuttService(db=crud, user_id="owner")

    async def notify():
        await add_member(pubkey="c" * 64, amount=21, display_name="Carol")
        await queue(source="admission")

    async def admit(attacker):
        await crud.update_and_activate_member(PUBKEY, 21, "owner")
        await service._after_commit(notify)
        return {"status": "updated"}

    monkeypatch.setattr(service, "_attempt_headbutt_locked", admit)
    await service.attempt_headbutt(SimpleNamespace())
    message = (await rows("message"))[0]["data"]["values"]
    snapshot = message["herd_shares"]
    assert {m["name"] for m in snapshot["members"]} == {"Alice", "Bob"}
    alice = next(m for m in snapshot["members"] if m["name"] == "Alice")
    assert alice["share_percent"] == message["current_score"]["share_percent"]
    assert alice["share_percent"] == pytest.approx(20 / 3, abs=0.000001)
