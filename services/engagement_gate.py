"""Observe feeder availability before changing CyberHerd membership or points."""

from loguru import logger

# Only database-owned schemas are interpolated; owner and record IDs are bound.
# ruff: noqa: S608


async def allowed(owner):
    from lnbits.extensions.lightning_goats.crud import get_settings
    from lnbits.extensions.lightning_goats.services.openhab import OpenHABService

    client = None
    try:
        config = await get_settings(owner)
        if not config or not config.openhab_url or not config.openhab_auth:
            return False
        client = OpenHABService(config.openhab_url, config.openhab_auth)
        return await client.get_feeder_override_state() is False
    except Exception:
        logger.warning(
            "CyberHerd interaction deferred: feeder availability unavailable"
        )
        return False
    finally:
        if client:
            try:
                await client.close()
            except Exception:
                logger.debug("CyberHerd feeder observation client close deferred")


async def defer(owner, identity, *, target=None):
    if identity and not await was_discarded(owner, identity):
        from . import treats

        await treats.put(
            treats.key("deferred-zap", owner, identity),
            owner,
            "deferred-zap",
            "recorded",
            {"identity": identity, "target_ids": [target] if target else []},
            insert=True,
        )


async def was_deferred(owner, identity):
    from . import treats

    return bool(
        identity and await treats.record(treats.key("deferred-zap", owner, identity))
    )


def active_targets(settings):
    ids = set(settings.tracked_event_ids or [])
    aliases = settings.tracked_event_addresses or {}
    addresses = {address for event_id, address in aliases.items() if event_id in ids}
    return (
        ids
        | addresses
        | {event_id for event_id, address in aliases.items() if address in addresses}
    )


async def was_discarded(owner, identity):
    from . import treats

    return bool(
        identity
        and await treats.record(treats.key("discarded-interaction", owner, identity))
    )


async def discard(owner, identity, deferred_id):
    from .. import crud
    from . import treats

    async with crud.admission_transaction():
        await treats.put(
            treats.key("discarded-interaction", owner, identity),
            owner,
            "discarded-interaction",
            "discarded",
            {},
            insert=True,
        )
        if not await crud.is_payment_processed(owner, identity, strict=True):
            # Terminal interaction deduplication also protects the currently
            # running pre-upgrade worker. It does not record a payment or points.
            registered = await crud.register_processed_payment(
                owner, identity, event_type="deferred_discarded"
            )
            if not registered and not await crud.is_payment_processed(
                owner, identity, strict=True
            ):
                raise RuntimeError("Could not persist discarded-interaction receipt")
        await crud._db().execute(
            f"DELETE FROM {crud.db.references_schema}delivery_records "
            "WHERE user_id=:uid AND id=:id "
            "AND kind IN ('deferred-zap','deferred-social')",
            {"uid": owner, "id": deferred_id},
        )


async def defer_social(owner, event, targets=None):
    from . import treats
    from .subscriptions import _collect_reference_identifiers

    if await was_discarded(owner, event["id"]):
        return
    await treats.put(
        treats.key("deferred-social", owner, event["id"]),
        owner,
        "deferred-social",
        "recorded",
        {
            "identity": event["id"],
            "target_ids": (
                targets
                if targets is not None
                else _collect_reference_identifiers(event, include_content=True)
            ),
        },
        insert=True,
    )


async def _legacy_targets(owner, settings, identifiers):
    """Resolve old empty markers using read-only, wallet-scoped payment history."""
    import json

    from lnbits.core.models.payments import PaymentFilters
    from lnbits.core.services.payments import get_payments
    from lnbits.db import Filters

    from . import treats

    found = {}
    offset = 0
    while identifiers and settings.herd_wallet:
        batch = await get_payments(
            wallet_id=settings.herd_wallet,
            incoming=True,
            complete=True,
            filters=Filters(
                model=PaymentFilters,
                sortby="time",
                direction="desc",
                limit=1000,
                offset=offset,
            ),
        )
        if not batch:
            break
        for payment in batch:
            identity = str(payment.payment_hash).lower()
            identifier = treats.key("deferred-zap", owner, identity)
            if identifier not in identifiers:
                continue
            try:
                extra = (
                    payment.extra
                    if isinstance(payment.extra, dict)
                    else json.loads(payment.extra or "{}")
                )
                request = extra.get("nostr") or extra.get("comment")
                request = json.loads(request) if isinstance(request, str) else request
                refs = [
                    tag[1]
                    for tag in request.get("tags", [])
                    if len(tag) > 1 and tag[0] in ("e", "a")
                ]
                found[identifier] = {"identity": identity, "target_ids": refs}
            except (ValueError, TypeError, AttributeError):
                pass
            identifiers.discard(identifier)
        if len(batch) < 1000:
            break
        offset += len(batch)
    return found


async def prune_deferred(owner, settings):
    """Delete only deferred work known to target inactive broadcast identities."""
    from .. import crud
    from . import treats

    result = {"deleted_zaps": 0, "deleted_social": 0, "kept": 0, "unresolved": 0}
    if not settings or not settings.tracked_event_ids:
        return (
            result  # Discovery may still be starting; do not guess targets are stale.
        )
    current = active_targets(settings)
    rows = await crud._db().fetchall(
        f"SELECT * FROM {crud.db.references_schema}delivery_records "
        "WHERE user_id=:uid AND kind IN ('deferred-zap','deferred-social')",
        {"uid": owner},
    )
    data = {row["id"]: treats.decode(row["payload"]) for row in rows}
    legacy = {
        row["id"]
        for row in rows
        if row["kind"] == "deferred-zap" and not data[row["id"]].get("identity")
    }
    if legacy:
        data.update(await _legacy_targets(owner, settings, legacy))
    for row in rows:
        item = data[row["id"]]
        refs = [
            ref.lower() if treats.valid_pubkey(ref) else ref
            for ref in (item.get("target_ids") or [])
        ]
        if (
            not item.get("identity")
            or not refs
            or not all(
                treats.valid_pubkey(ref)
                or (isinstance(ref, str) and ref.startswith("30311:"))
                for ref in refs
            )
        ):
            result["unresolved"] += 1
        elif current.intersection(refs):
            result["kept"] += 1
        else:
            await discard(owner, item["identity"], row["id"])
            result[
                "deleted_zaps" if row["kind"] == "deferred-zap" else "deleted_social"
            ] += 1
    return result
