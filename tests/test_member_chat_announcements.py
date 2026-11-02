"""Member announcements reach both channels with one human-readable overlay."""

from unittest.mock import AsyncMock

import pytest
from bech32 import bech32_encode, convertbits

from lnbits.extensions.cyberherd.services import treats
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    add_member,
)
from lnbits.extensions.cyberherd.tests.test_database_operations import (
    audit_db as _audit_db,
)
from lnbits.extensions.cyberherd.tests.test_stream_integration import (
    provider_cache as _provider_cache,
)
from lnbits.extensions.cyberherd.tests.test_stream_integration import (
    tracked_stream,
)
from lnbits.extensions.cyberherd.tests.test_treats import PUBKEY, ROOT, rows
from lnbits.extensions.cyberherd_messaging import services as messaging

audit_db = _audit_db
provider_cache = _provider_cache


def mention(pubkey, hrp="npub"):
    payload = bytes.fromhex(pubkey)
    if hrp == "nprofile":
        payload = bytes([0, 32]) + payload
    return "nostr:" + bech32_encode(hrp, convertbits(payload, 8, 5))


@pytest.mark.parametrize("hrp", ["npub", "nprofile"])
def test_websocket_display_names_preserve_multiple_people_and_public_content(hrp):
    victim = "b" * 64
    content = f"Alice ({mention(PUBKEY, hrp)}) joined; replaced {mention(victim, hrp)}."
    values = {
        "member_display_name": "Alice",
        "victim_pubkey": victim,
        "victim_display_name": "Bob",
    }
    assert messaging.member_websocket_content(content, values, PUBKEY) == (
        "Alice joined; replaced Bob."
    )
    assert "nostr:" in content
    assert values["member_display_name"] == "Alice"


@pytest.mark.anyio
async def test_note_join_and_update_mirror_once_to_one_chat_thread(
    audit_db, monkeypatch
):
    await tracked_stream()
    await add_member(pubkey=PUBKEY, display_name="Alice", amount=21)
    monkeypatch.setattr(
        "lnbits.extensions.cyberherd.utils.common.is_extension_enabled_for_user",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        messaging,
        "render_member_message",
        AsyncMock(return_value=f"Alice ({mention(PUBKEY)}) joined."),
    )
    published = []

    async def publish(content, **kwargs):
        published.append((content, kwargs))
        kwargs["receipt"].update(event_id=f"{len(published):064x}", submitted=True)

    monkeypatch.setattr(messaging, "publish_note", publish)
    overlay = AsyncMock()
    monkeypatch.setattr(messaging, "send_to_websocket_clients", overlay)
    for event_type, source in [
        ("new_member", "c" * 64),
        ("existing_member_repost", "d" * 64),
    ]:
        values = {
            "member_pubkey": PUBKEY,
            "member_display_name": "Alice",
            "source_event_id": source,
            "interaction_kind": 6,
        }
        for _ in range(2):
            await treats.queue_member(
                event_type, "owner", values, "herd", [ROOT], "cyberherd"
            )
        for _ in range(3):
            await treats.process_once()
    notices = await rows("message")
    assert len(notices) == 4
    assert all(r["state"] == "submitted" for r in notices)
    assert len(published) == 4
    notes = [kwargs for _, kwargs in published if not kwargs["reply_to_30311_a_tag"]]
    chats = [kwargs for _, kwargs in published if kwargs["reply_to_30311_a_tag"]]
    assert len(notes) == len(chats) == 2
    assert sum(bool(c["reply_to_30311_event"]) for c in chats) == 1
    assert all(c["reply_to_30311_a_tag"].endswith(":stream-one") for c in chats)
    assert all("nostr:" in content for content, _ in published)
    assert overlay.await_count == 2
    assert all(
        call.args[1]["message"] == "Alice joined." for call in overlay.await_args_list
    )
    original = await treats.original_thread(
        "owner", PUBKEY, root=ROOT, any_channel=True
    )
    assert not (await treats.record(original["data"]["join_message"]))["data"].get(
        "mirror_of"
    )
    assert original["data"].get("stream_address") is None
    assert len(await rows("thread")) == 2
