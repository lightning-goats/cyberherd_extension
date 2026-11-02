"""Cyberherd LNbits extension.

Nostr-based event monitoring for zaps, reposts, and reactions.
"""

import asyncio
import os

from loguru import logger

from fastapi import APIRouter, Request, Depends
from starlette.requests import HTTPConnection
from starlette.responses import FileResponse
from starlette.staticfiles import StaticFiles
from lnbits.tasks import create_permanent_unique_task

# Keep a reference to the db module (which provides init_db) so
# `init_extension` can call the module-level init helper when needed.
from . import db as _db

# Export the Database instance at package level so the core migration loader
# can call `package.db.connect()`. `crud.py` already creates the Database
# as `db = Database("ext_cyberherd")` so import and expose it here.
from .crud import db
from . import crud
from .setup import register_services
from .tasks import start_invoice_listener
from .services.subscriptions import cyberherd_subscription_handler

# Keep track of background tasks
scheduled_tasks: list = []
_APP_REF = None


def _capture_app_ref(conn: HTTPConnection) -> None:
    """Lazily capture the FastAPI app from request/websocket context.

    The LNbits core loader calls ``cyberherd_start()`` but never
    ``init_extension(app)``, so ``_APP_REF`` is otherwise never set and the
    WebSocket monitor manager would wait forever. Capturing ``conn.app`` here
    provides the app as soon as any cyberherd endpoint is hit (the UI and
    livestream overlay poll continuously), which unblocks the monitor manager.

    Typed as ``HTTPConnection`` so it works on both HTTP and WebSocket routes.
    """
    global _APP_REF
    if _APP_REF is None:
        app = getattr(conn, "app", None)
        if app is not None:
            _APP_REF = app
            try:
                from . import tasks as _tasks
                _tasks._APP_REF = app
            except Exception:
                pass


# Define the extension router and include both web UI and API subrouters.
# The router-level dependency captures the app on every request (cheap, runs
# once) so background tasks that need app context can obtain it.
cyberherd_ext: APIRouter = APIRouter(
    prefix="/cyberherd",
    tags=["cyberherd"],
    dependencies=[Depends(_capture_app_ref)],
)


def cyberherd_stop():
    """Stop all cyberherd background tasks.

    Called by the LNbits core loader on extension deactivate/shutdown. Must
    cancel *every* task we started (including the invoice listener and midnight
    reset) and unregister the invoice listener, otherwise a disabled extension
    keeps processing payments and moving funds.
    """
    for task in scheduled_tasks:
        try:
            task.cancel()
        except Exception as ex:
            logger.warning(f"Error cancelling task: {ex}")
    scheduled_tasks.clear()

    # Unregister the invoice listener so paid invoices stop being routed to us.
    try:
        from lnbits.tasks import invoice_listeners
        from .tasks import INVOICE_LISTENER_NAME

        invoice_listeners.pop(INVOICE_LISTENER_NAME, None)
        logger.info("Cyberherd: invoice listener unregistered")
    except Exception as ex:
        logger.warning(f"Cyberherd: failed to unregister invoice listener: {ex}")


def cyberherd_start():
    """Catch up the local membership day before starting any event intake."""
    async def _start_after_day_recovery():
        from .tasks import ensure_membership_day

        await ensure_membership_day(app=_APP_REF)
        from .services.splits import update_split_targets_proportional
        from .utils.common import is_extension_enabled_for_user

        # Activate the new share policy for existing members before intake.
        for settings in await crud.get_all_settings():
            uid = settings.user_id
            if uid and await is_extension_enabled_for_user(uid):
                await crud.recompute_member_payouts(uid)
                from .services.allocations import initialize as initialize_allocations
                await initialize_allocations(uid)
                if settings.source_wallet:
                    await update_split_targets_proportional(settings.source_wallet, uid, strict=True)
        _start_daily_ready_background_tasks()

    task = create_permanent_unique_task(
        "ext_cyberherd_startup", _start_after_day_recovery
    )
    scheduled_tasks.append(task)


def _start_daily_ready_background_tasks():
    """Register monitors only after durable day recovery succeeds."""
    logger.info("🚀 Cyberherd: Starting background tasks...")
    from .services.treats import run as monitor_treats
    scheduled_tasks.append(create_permanent_unique_task("ext_cyberherd_treats", monitor_treats))
    from .services.chat_updates import run as monitor_chat_updates
    scheduled_tasks.append(create_permanent_unique_task("ext_cyberherd_chat_updates", monitor_chat_updates))
    
    # Create permanent task for subscription handler (like nwcprovider does)
    task = create_permanent_unique_task("ext_cyberherd_subscriptions", cyberherd_subscription_handler)
    scheduled_tasks.append(task)
    logger.info(f"✅ Cyberherd: Subscription handler task created: {task}")
    
    # Create permanent task for WebSocket monitor management
    try:
        async def _start_websocket_monitors():
            try:
                from .services.websocket_monitor_tasks import handle_websocket_monitors
                # Wait for app reference to be available (set by init_extension)
                # This ensures monitors have access to app state for cache updates
                # Wait briefly for an app reference (captured lazily from the
                # first request via _capture_app_ref), but do not block forever.
                # handle_websocket_monitors re-reads _APP_REF each cycle and the
                # monitors fall back to a module-level cache when no app context
                # is available, so realtime detection starts regardless.
                retries = 0
                while _APP_REF is None and retries < 60:
                    await asyncio.sleep(1)
                    retries += 1
                if _APP_REF is None:
                    logger.warning(
                        "Cyberherd: starting websocket monitors without app context "
                        "(module-cache fallback); the app will be adopted once a "
                        "cyberherd request arrives"
                    )

                # Use the captured global app reference (may be None)
                await handle_websocket_monitors(_APP_REF)
            except asyncio.CancelledError:
                logger.info("Cyberherd: WebSocket monitor task cancelled")
                raise
            except Exception as e:
                logger.error(f"Cyberherd: WebSocket monitor task error: {e}", exc_info=True)
        
        ws_task = create_permanent_unique_task("ext_cyberherd_websocket_monitors", _start_websocket_monitors)
        scheduled_tasks.append(ws_task)
        logger.info(f"✅ Cyberherd: WebSocket monitor task created: {ws_task}")
    except Exception as e:
        logger.error(f"Cyberherd: Failed to create WebSocket monitor task: {e}", exc_info=True)

    # Ensure the invoice listener is active so realtime payments feed zap processing
    try:
        inv_task = start_invoice_listener()
        if inv_task is not None:
            scheduled_tasks.append(inv_task)
        logger.info("✅ Cyberherd: Invoice listener task registered")
    except Exception as e:
        logger.error(f"Cyberherd: Failed to start invoice listener: {e}", exc_info=True)

    # Also schedule the midnight reset task here to cover environments
    # where init_extension() is not invoked by the core loader.
    try:
        from .tasks import cyberherd_tasks as _cyberherd_tasks
        reset_task = _cyberherd_tasks(None)
        if reset_task is not None:
            scheduled_tasks.append(reset_task)
        logger.info("✅ Cyberherd: Midnight reset scheduler initialized")
    except Exception as e:
        logger.error(f"Cyberherd: Failed to schedule midnight reset: {e}", exc_info=True)


# Match standard pattern (splitpayments): directly include routers without alias.
try:  # web UI router
    from .views import router as cyberherd_web_router  # type: ignore
    cyberherd_ext.include_router(cyberherd_web_router)
except Exception as e:  # pragma: no cover
    logger.warning(f"Cyberherd: web router import failed: {e}")

try:  # API router
    from .views_api import cyberherd_api_router  # type: ignore
    cyberherd_ext.include_router(cyberherd_api_router)
except Exception as e:  # pragma: no cover
    logger.warning(f"Cyberherd: API router import failed: {e}")

@cyberherd_ext.get("/api/v1/debug_routes")
async def _debug_routes(request: Request):  # pragma: no cover - diagnostic
    """List registered /cyberherd routes (lightweight, no imports).

    This route intentionally avoids importing internal modules so it can be
    relied on even if other extension modules fail to import.
    """
    try:
        app = request.app
        paths = []
        for r in getattr(app, 'routes', []):
            try:
                rp = getattr(r, 'path', None)
                if isinstance(rp, str) and rp.startswith('/cyberherd'):
                    methods = sorted(list(getattr(r, 'methods', []) or []))
                    paths.append({"path": rp, "methods": methods})
            except Exception:
                pass
        return {"routes": paths}
    except Exception as e:
        return {"error": str(e)}


cyberherd_static_files = [
    {"path": "/cyberherd/static", "name": "cyberherd_static"},
]


class CyberHerdStaticFiles(StaticFiles):
    """Static file handler that special-cases leaderboard deep links."""

    def __init__(self, directory: str):
        super().__init__(directory=directory, check_dir=True)
        self._leaderboard_file = os.path.join(directory, "leaderboard.html")

    async def get_response(self, path, scope):
        normalized = (path or "").strip("/")
        if normalized in {"leaderboard", "leaderboard.html"} or normalized.startswith("leaderboard/"):
            if self._leaderboard_file and os.path.exists(self._leaderboard_file):
                return FileResponse(self._leaderboard_file)
        return await super().get_response(path, scope)

# Export an APIRouter named <ext_id>_ext so the LNbits core loader can find it
# (register_ext_routes looks for a symbol named f"{ext.code}_ext").

# Deprecated FastAPI on_event startup handler removed; lifecycle handled in
# init_extension via LNbits core hook.


def init_extension(app):
    """LNbits extension initialization hook."""
    try:
        logger.info("=" * 50)
        logger.info("CYBERHERD: init_extension STARTING")
        logger.info("=" * 50)
    except Exception:
        print("CYBERHERD: init_extension called (logger failed)")
    
    global _APP_REF
    _APP_REF = app
    
    _init_db(app)
    _attach_metadata(app)
    # Provide app reference to tasks module without starting tasks yet
    try:
        from . import tasks as _tasks
        _tasks._APP_REF = app
    except Exception:
        pass
    _mount_api_routes(app)
    _mount_ui(app)
    _register_services(app)
    # NOTE: Background tasks (invoice listener, midnight reset) are started in
    # cyberherd_start() to ensure LNbits is fully started before they run.
    
    # WebSocket-based event monitoring is started via cyberherd_start() using create_permanent_unique_task
    # (see cyberherd_start() function above)
    
    # Per-user zap monitors are instantiated lazily when settings accessed; removed legacy singleton.

    # Start zap monitoring for each user with tracking enabled. Fire-and-forget.
    try:
        import asyncio
        async def _run_multi_start():
            try:
                from .tasks import ensure_membership_day
                await ensure_membership_day(app=app)
                # Wait for nostrclient to initialize relays first
                # This prevents race condition where monitors start before relays are ready
                logger.info("Cyberherd: waiting for nostrclient relay initialization...")
                
                # Use the proper relay readiness helper
                from .services.relay_readiness import wait_for_relays_ready
                relay_status = await wait_for_relays_ready(
                    max_wait_seconds=30.0,
                    check_interval=2.0,
                    min_connected_relays=1
                )
                
                if not relay_status['ready']:
                    # Log detailed status but proceed anyway (non-fatal)
                    logger.warning(
                        f"Cyberherd: Proceeding without confirmed relay readiness | "
                        f"Status: {relay_status['relay_count']} configured, "
                        f"{relay_status['connected_count']} connected, waited {relay_status['waited_seconds']:.1f}s"
                    )
                
                # Now start monitors
                from .crud import db as _cdb, get_settings
                from .utils.common import is_extension_enabled_for_user
                try:
                    rows = await _cdb.fetchall(f"SELECT user_id FROM {_cdb.references_schema}settings WHERE zap_tracking_enabled = 1")
                except Exception as db_err:
                    # Tables might not exist yet if migrations haven't run
                    logger.info(f"Cyberherd: skipping zap monitor startup (init_extension), database not ready: {db_err}")
                    return
                started = 0
                for r in rows or []:
                    uid = r.get('user_id')
                    if not uid:
                        continue
                    
                    # Check if user has cyberherd extension enabled
                    if not await is_extension_enabled_for_user(uid):
                        continue
                    
                    try:
                        s = await get_settings(uid)
                    except Exception:
                        continue
                    if not (getattr(s, 'herd_wallet', None) and getattr(s, 'zap_tracking_enabled', False)) and not (getattr(s, 'zap_wallet', None) and getattr(s, 'zap_tracking_enabled', False)):
                        continue
                    try:
                        from .services.payment_coordinator import (
                            get_payment_coordinator as get_zap_monitor,
                        )
                        zm = get_zap_monitor(app=app, db=_cdb, user_id=uid)
                        await zm.start_monitoring()
                        started += 1
                        logger.info(f"Cyberherd: started zap monitor user={uid[:12]} mode={zm.mode}")
                    except Exception as ie:
                        logger.warning(f"Cyberherd: failed starting zap monitor for user {uid}: {ie}")
                if started > 0:
                    logger.info(f"Cyberherd: zap monitor startup complete - {started} started")
            except Exception as e:  # pragma: no cover
                logger.warning(f"Cyberherd multi zap monitoring init failed: {e}")
        scheduled_tasks.append(asyncio.create_task(_run_multi_start()))
    except Exception as e:  # pragma: no cover
        logger.warning(f"Cyberherd zap monitoring scheduling failed: {e}")

    # Warm start: prefetch today's notes for each user and trigger zap recovery
    try:
        import asyncio
        async def _run_warm():
            try:
                logger.info("Cyberherd: warm start task executing...")
                await _warm_start_today_cache_and_recovery(app)
                logger.info("Cyberherd: warm start task completed")
            except Exception as e:  # pragma: no cover
                logger.warning(f"Cyberherd warm start inner error: {e}")
        logger.info("Cyberherd: scheduling warm start task")
        scheduled_tasks.append(asyncio.create_task(_run_warm()))
        logger.info("Cyberherd: warm start task scheduled")
    except Exception as e:
        logger.warning(f"Cyberherd warm start failed to schedule: {e}")
    
    logger.info("=" * 50)
    logger.info("CYBERHERD: init_extension COMPLETED")
    logger.info("=" * 50)


def _init_db(app):
    try:
        _db.init_db(app)
    except Exception as e:
        logger.warning(e)


def _attach_metadata(app):
    app.state = getattr(app, "state", app)
    app.state.cyberherd = getattr(app.state, "cyberherd", {})
    app.state.cyberherd["init_done"] = True


def _mount_api_routes(app):
    # Try to include the API router into the extension container. This may
    # fail during early import if views_api has unresolved dependencies; log
    # detailed traceback so startup logs surface the real error instead of
    # only a generic warning emitted at module import time.
    try:
        from .views_api import cyberherd_api_router  # type: ignore
        try:
            cyberherd_ext.include_router(cyberherd_api_router)
            logger.info("Cyberherd: API router included into cyberherd_ext")
        except Exception as ie:
            logger.exception(f"Cyberherd: failed to include API router: {ie}")
    except Exception as e:
        # Provide full traceback in debug logs for diagnosis
        try:
            import traceback

            tb = traceback.format_exc()
            logger.warning(f"Cyberherd: API router import failed during mount: {e}")
            logger.debug(f"Cyberherd: API router import traceback:\n{tb}")
        except Exception:
            logger.warning(f"Cyberherd: API router import failed: {e}")


def _mount_ui(app):
    try:
        # Attach the web UI router to the extension container lazily
        try:
            from .views import router as cyberherd_web_router  # type: ignore
            cyberherd_ext.include_router(cyberherd_web_router)
        except Exception as e:
            logger.warning(f"Cyberherd: failed to import web router: {e}")
            # Provide a minimal fallback index to avoid 404 on /cyberherd/
            try:
                async def _fallback_index():
                    return {"cyberherd": "ok"}
                cyberherd_ext.add_api_route("/", _fallback_index, methods=["GET"])
            except Exception:
                pass
        # Mount extension container and static assets
        app.include_router(cyberherd_ext)
        static_path = os.path.join(os.path.dirname(__file__), "static")
        try:
            app.mount(
                "/cyberherd/static",
                CyberHerdStaticFiles(directory=static_path),
                name="cyberherd_static",
            )
        except Exception as se:  # pragma: no cover
            logger.warning(f"Cyberherd: static mount failed: {se}")
        tile_file = os.path.join(static_path, "tile.png")
        if os.path.exists(tile_file):
            try:
                app.add_route(
                    "/cyberherd/tile.png",
                    lambda _: FileResponse(tile_file),
                    methods=["GET"],
                )
            except Exception as te:  # pragma: no cover
                logger.debug(f"Cyberherd: tile route add failed: {te}")
    except Exception as e:
        logger.warning(f"Cyberherd extension UI registration failed: {e}")


def _register_services(app):
    try:
        register_services(app)
    except Exception as e:
        logger.warning(f"Cyberherd background services failed to register: {e}")


async def _start_zap_monitoring_if_enabled(app):
    """Start zap monitoring service if it's enabled in settings."""
    from .tasks import ensure_membership_day
    await ensure_membership_day(app=app)
    try:
        logger.info("Cyberherd: Starting zap monitoring check...")
        # Prefer a user-scoped settings row with tracking enabled; fall back to global
        settings = await crud.get_settings()
        logger.info(f"Cyberherd: Got settings: {settings is not None}")
        user_id = None
        if settings:
            logger.info(f"Cyberherd: Zap tracking enabled: {getattr(settings, 'zap_tracking_enabled', False)}")
        if not (settings and getattr(settings, 'zap_tracking_enabled', False)):
            try:
                from lnbits.db import Database
                db = Database("ext_cyberherd")
                row = await db.fetchone(
                    f"SELECT user_id FROM {db.references_schema}settings WHERE zap_tracking_enabled = 1 LIMIT 1"
                )
                if row and row.get('user_id'):
                    user_id = row['user_id']
                    settings = await crud.get_settings(user_id)
                    logger.info(f"Cyberherd: Found user settings for user_id: {user_id}")
            except Exception as e:
                logger.warning(f"Cyberherd: Error getting user settings: {e}")

        if settings and getattr(settings, 'zap_tracking_enabled', False):
            zap_monitor = getattr(app.state, 'cyberherd_zap_monitor', None)
            logger.info(f"Cyberherd: Zap monitor in app state: {zap_monitor is not None}")
            if zap_monitor:
                if user_id:
                    zap_monitor.user_id = user_id
                await zap_monitor.start_monitoring()
                logger.info("Cyberherd zap monitoring started")
            else:
                logger.warning("Zap monitor service not found in app state")
        else:
            logger.info("Cyberherd zap monitoring disabled in settings")
    except Exception as e:
        logger.warning(f"Failed to start zap monitoring: {e}")


async def _warm_start_today_cache_and_recovery(app):
    """Populate today's note IDs per user into cache and recover missed events.
    
    Uses force_requery_for_user to:
    1. Query notes from midnight
    2. Populate tracked_event_ids
    3. Query and process engagement events (reposts/reactions)
    4. Query and process zap receipts
    """
    from .tasks import ensure_membership_day
    await ensure_membership_day(app=app)
    try:
        from . import crud
        from .services.subscriptions import force_requery_for_user
        from .utils.common import is_extension_enabled_for_user

        logger.info("Cyberherd warm start: begin recovery")
        try:
            rows = await crud.db.fetchall(f"SELECT user_id FROM {crud.db.references_schema}settings")
            logger.info(f"Cyberherd warm start: database query succeeded, got {len(rows or [])} rows")
        except Exception as db_err:
            logger.warning(f"Cyberherd warm start: database query failed: {db_err}")
            rows = []
        
        processed = 0
        for r in rows:
            try:
                uid = r.get("user_id")
                if not uid:
                    continue
                
                # Check if user has cyberherd extension enabled
                if not await is_extension_enabled_for_user(uid):
                    continue

                # Run full recovery for this user
                # This handles notes, tracked_event_ids population, engagements, and zaps
                try:
                    logger.info(f"Cyberherd warm start: triggering recovery for user {uid}")
                    await force_requery_for_user(app, uid)
                    processed += 1
                except Exception as e:
                    logger.warning(f"Cyberherd warm start: recovery failed for user {uid}: {e}")
                    
            except Exception as e:
                logger.debug(f"Warm start: settings row error: {e}")
        
        if processed > 0:
            logger.info(f"Cyberherd warm start: complete - {processed} users processed")
    except Exception as e:
        logger.warning(f"Warm start error: {e}")


__all__ = ["cyberherd_ext", "db", "init_extension", "cyberherd_start", "cyberherd_stop"]
