"""Frozen allocation snapshots and one-per-interaction notification metadata."""

import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from uuid import uuid4

from .. import crud
from .shares import compute_member_share_percentages

_context = ContextVar("cyberherd_allocation_snapshot", default=None)


def frozen(owner):
    entry = _context.get()
    if not entry or entry[0] is not asyncio.current_task():
        return None
    value = entry[1]
    return value if value and value["owner"] == owner else None


@contextmanager
def use(snapshot):
    token = _context.set((asyncio.current_task(), snapshot))
    try:
        yield
    finally:
        _context.reset(token)


async def capture(owner):
    from ..utils.common import is_valid_lightning_address
    from . import treats

    settings = await crud.get_settings(owner)
    if not settings:
        return None
    members = [
        m for m in await crud.get_active_cyberherd_members(owner) if not m.get("banned")
    ]
    pool = (
        getattr(settings, "member_allocation_percent", 10)
        if getattr(settings, "zap_wallet", None)
        else 100
    )
    eligible = [m for m in members if is_valid_lightning_address(m.get("lud16"))]
    shares = compute_member_share_percentages(eligible, pool, settings.minimum_sats)
    rows = [
        {
            "pubkey": m["pubkey"],
            "name": " ".join(str(m.get("display_name") or m["pubkey"][:12]).split())[
                :80
            ],
            "share_percent": shares.get(m["pubkey"], 0),
        }
        for m in members
    ]
    rows.sort(key=lambda row: (-row["share_percent"], row["pubkey"]))
    return {
        "owner": owner,
        "cycle": await treats.cycle(owner),
        "settings": deepcopy(settings),
        "members": deepcopy(members),
        "shares": shares,
        "signature": sorted(
            (r["pubkey"], format(r["share_percent"], ".6f")) for r in rows
        ),
        "public": {"pool_percent": pool, "members": rows},
    }


async def initialize(owner):
    from . import treats
    from .messaging import _MEMBERSHIP_EVENTS

    async with crud.admission_transaction():
        snapshot = await capture(owner)
        if snapshot:
            await treats.put(
                treats.key("allocation-latest", owner, snapshot["cycle"]),
                owner,
                "allocation-latest",
                "captured",
                {"signature": snapshot["signature"]},
            )
        marker = treats.key("interaction-index", owner)
        if await treats.record(marker):
            return
        rows = await crud._db().fetchall(
            f"SELECT id,payload FROM {crud.db.references_schema}delivery_records "
            "WHERE user_id=:uid AND kind='message' ORDER BY updated_at,id",
            {"uid": owner},
        )
        for row in rows:
            data = treats.decode(row["payload"])
            if data.get("event_type") not in (
                _MEMBERSHIP_EVENTS | treats.FAILED_ADMISSIONS
            ):
                continue
            source = source_id(data.get("values", {}))
            if source and treats.valid_pubkey(data.get("pubkey")):
                await treats.put(
                    interaction_key(owner, data["pubkey"], source),
                    owner,
                    "interaction-message",
                    "reserved",
                    {"message_id": row["id"]},
                    insert=True,
                )
        await treats.put(
            marker, owner, "interaction-index", "complete", {}, insert=True
        )


def source_id(values):
    source = values.get("source_event_id") or values.get("event_id")
    if not isinstance(source, str):
        return None
    while source.startswith("msg:"):
        source = source[4:]
    return source.lower() if len(source) == 64 else source


def interaction_key(owner, pubkey, source):
    from .treats import key

    return key("interaction-message", owner, pubkey, source)


async def reserve_message(owner, pubkey, token, event_type, values):
    from . import treats

    source = source_id(values)
    index = interaction_key(owner, pubkey, source) if source else None
    if index and await treats.record(index):
        return None
    identifier = (
        treats.key("member", owner, pubkey, source)
        if source
        else treats.key("member", owner, token, pubkey, event_type, values)
    )
    if await treats.record(identifier):
        return None
    if index:
        await treats.put(
            index,
            owner,
            "interaction-message",
            "reserved",
            {"message_id": identifier},
            insert=True,
        )
    return identifier


async def claim(owner, snapshot):
    from . import treats

    if not snapshot:
        return None
    identifier = treats.key("allocation-latest", owner, snapshot["cycle"])
    previous = await treats.record(identifier)
    signature = [list(row) for row in snapshot["signature"]]
    if (
        not snapshot.get("changed")
        and previous
        and previous["data"]["signature"] == signature
    ):
        return None
    await treats.put(
        identifier, owner, "allocation-latest", "captured", {"signature": signature}
    )
    return deepcopy(snapshot["public"])


async def attach(owner, snapshot, event_type, values):
    from .treats import FAILED_ADMISSIONS

    if event_type in FAILED_ADMISSIONS:
        return
    public = await claim(owner, snapshot)
    if public is not None:
        values["herd_shares"] = public


@asynccontextmanager
async def removal(owner, pubkey, event_type="member_removed"):
    """Freeze manual removal changes and enqueue the matching message atomically."""
    from . import treats

    async with crud.admission_transaction():
        before = await capture(owner)
        member = await crud.get_cyberherd_member_by_pubkey(pubkey, owner)
        yield
        after = await capture(owner)
        if not before or not after or before["signature"] == after["signature"]:
            return
        after["changed"] = True
        settings = after["settings"]
        if not settings.herd_wallet:
            return
        root = await treats._active_note_root(
            owner, settings, (member or {}).get("note")
        )
        with use(after):
            await treats.queue_member(
                event_type,
                owner,
                {
                    "member_pubkey": pubkey,
                    "name": (member or {}).get("display_name") or "Member",
                    "source_event_id": "removal:" + uuid4().hex,
                },
                settings.herd_wallet,
                [root] if root else [],
                "cyberherd",
            )


# Schemas come from the database; owner values are bound parameters.
# ruff: noqa: S608
