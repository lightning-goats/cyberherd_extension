# CyberHerd LNbits Extension

CyberHerd is an LNbits extension that automates daily herd management for the Lightning Goats project.  
It watches Lightning Network zaps and Nostr activity, keeps the herd roster up to date, and publishes public updates when members join, get headbutted, or boost their contribution.

## Key Responsibilities

- **Zap-driven admission** – Monitors LNURLp settlements for Lightning Goats wallets and converts qualifying zaps into herd membership updates.
- **Nostr engagement tracking** – Subscribes to relays for repost and reaction events so free-entry slots can be awarded when the herd has openings.
- **Headbutt automation** – Runs the same admission logic as the middleware to determine who gets displaced when the herd is full.
- **Messaging integration** – Uses the optional `cyberherd_messaging` extension to broadcast herd updates to WebSocket clients and publish templated replies on Nostr.
- **Resilient metadata handling** – Caches NIP-05 and lightning address details, retries verification gracefully, and falls back to existing member records during relay hiccups.

## Getting Started

1. Install/enable the extension inside LNbits.
2. Configure your CyberHerd settings:
   - Source and herd wallets
   - Tracked tags (default `#CyberHerd`)
   - Nostr key material or override pubkey
3. Ensure the nostrclient extension is available so the subscription adapter can connect to relays.
4. Restart LNbits to allow the startup task to initialise subscriptions and zap monitors.

The full user-facing walkthrough—including daily reset behaviour, headbutt rules, and payout examples—is available in [cyberherd_explanation.md](./cyberherd_explanation.md).

## Membership points and treat distributions

Contribution scores combine every distinct qualifying settled zap with the first
repost (3 points) and first like (1 point) per membership cycle. A minimum-sized
qualifying zap earns 10 points. Repeating a repost or like does not add another
award. Eviction does not erase a social award; daily or manual reset starts a new
cycle. Qualifying likes and reposts observed before admission contribute their
points once the person joins through a qualifying zap, repost, or an open slot.
Earlier rejected actions are credited silently; they never grant a seat by
themselves. Member percentages retain six decimal places and share one calculation
across the API, stored payouts and SplitPayments targets.

Member updates and confirmed payout notices use a durable per-member thread for
each membership cycle. Pending and failed payments never produce a received-treat
notice. Shares too small to send use the separate `cyber_herd_no_treats` category,
with an occasional, once-per-cycle repost hint only when the repost award is
unearned. All message wording is stored in `cyberherd_messaging` templates. Signed
Nostr events are saved before submission and retries reuse the event ID. A relay
submission does not prove remote relay acceptance. Older joins without a stored
event receipt wait for an original interaction receipt; payouts do not create
a separate public member-thread anchor.

### Coordinated upgrade requirement

Update this extension, `cyberherd_messaging`, and `lightning_goats` together.
CyberHerd migrations 39–44 repair payment-ledger compatibility and add durable
engagement, membership-cycle and delivery records; messaging migration 5 seeds
editable templates without overwriting existing custom rows.

The payout integration also requires the companion
[SplitPayments patch](patches/splitpayments-treat-accounting.patch). It prevents
zero/negative invoices, snapshots recipients before sending, records outgoing
payment hashes, and deduplicates distribution recipients. Keep the original
SplitPayments file backed up, inspect the patch against your installed version,
and apply it before restarting LNbits. For the upstream `tasks.py` layout:

```sh
patch --dry-run -p1 -d /path/to/lnbits/extensions/splitpayments < patches/splitpayments-treat-accounting.patch
patch -p1 -d /path/to/lnbits/extensions/splitpayments < patches/splitpayments-treat-accounting.patch
```

The patch is required for treat settlement monitoring and skipped-share messages;
upgrading only the three extensions does not install these SplitPayments hooks.
The wallet monitor announces only recorded, attributable distributions. Unrelated
manual payments and ambiguous shared recipient addresses are not attributed to a
member.

## API Endpoints

All endpoints are mounted under `/cyberherd/api/v1`. Authentication uses LNbits API keys (admin, invoice, or wallet keys depending on endpoint). Full interactive documentation is available at `/docs#/cyberherd` when the extension is enabled.

### Settings & Configuration

#### `GET /api/v1/settings`

Get current CyberHerd settings for the authenticated user or global defaults.

**Auth:** Optional (wallet/admin key, or unauthenticated for read-only)  
**Returns:** Settings object including tracked tags, wallets, Nostr keys, feature toggles

#### `PUT /api/v1/settings`

#### `POST /api/v1/settings`

Update CyberHerd settings for the authenticated user.

**Auth:** Admin key required  
**Body:** Settings object (tracked_tags, source_wallet, herd_wallet, nostr keys, etc.)  
**Returns:** Updated settings

#### `GET /api/v1/source_wallet`

Get the currently configured source wallet ID.

**Auth:** Wallet or admin key  
**Returns:** `{"source_wallet": "wallet_id"}`

#### `PUT /api/v1/source_wallet`

Update the source wallet ID.

**Auth:** Admin key required  
**Body:** `{"source_wallet": "wallet_id"}`

### Members Management

#### `GET /api/v1/members`

List all herd members with their current status, splits, and tracked note counts.

**Auth:** Wallet or admin key  
**Returns:** Array of member objects with pubkey, display name, status, splits percentage, note counts

#### `POST /api/v1/members`

Manually add a new member to the herd.

**Auth:** Admin key required  
**Body:** Member data (pubkey, display_name, nip05, lightning_address, etc.)  
**Returns:** Created member object

#### `PUT /api/v1/members/{pubkey}`

Update an existing member's details.

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub  
**Body:** Updated member fields  
**Returns:** Updated member object

#### `DELETE /api/v1/members/{pubkey}`

Remove a member from the herd.

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub

#### `POST /api/v1/members/{pubkey}/activate`

Activate a member (make them eligible for splits).

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub

#### `POST /api/v1/members/{pubkey}/deactivate`

Deactivate a member (remove from splits but keep in database).

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub

#### `POST /api/v1/members/{pubkey}/ban`

Ban a member (permanently deactivate and mark as banned).

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub

#### `POST /api/v1/members/{pubkey}/unban`

Unban a previously banned member.

**Auth:** Admin key required  
**Path:** `pubkey` - Member's hex pubkey or npub

### Monitoring & Diagnostics

#### `GET /api/v1/diagnostics`

Get comprehensive diagnostic information about CyberHerd's runtime state.

**Auth:** Wallet or admin key  
**Returns:** Diagnostics object including:

- Subscription status (relay connections, active subscriptions)
- WebSocket monitor status
- Zap monitor status
- Nostr helpers statistics
- Time boundaries (UTC/local)
- Feature availability flags

#### `GET /api/v1/zap_monitors`

Get status of active zap monitoring instances.

**Auth:** Wallet or admin key  
**Returns:** Map of user IDs to zap monitor states

#### `GET /api/v1/today_notes`

Get IDs of today's notes matching tracked tags, authored by the project account.

**Auth:** Wallet or admin key  
**Query params:**

- `user_id` (optional) - Filter to specific user's tracked tags

**Returns:** `{"note_ids": ["id1", "id2", ...], "count": N}`

#### `GET /api/v1/zap_totals/{zapper_pubkey}`

Get zap totals for a specific zapper (contributor).

**Auth:** Wallet or admin key  
**Path:** `zapper_pubkey` - Hex pubkey of the zapper  
**Returns:** Zap totals object with amounts and counts

#### `POST /api/v1/zap_totals/backfill_payments`

Rebuild zap totals for CyberHerd contributors by scanning the herd wallet's LNbits payments.

**Auth:** Wallet or admin key  
**Body (optional):**

- Targeted (single zapper):  
  `{"zapper_pubkey": "<hex>", "batch_size": 250}`  
  You may also use `{"pubkey": "<hex>"}` or the query parameter `?pubkey=<hex>` as a shorthand; when provided, only payments for that zapper pubkey are backfilled.

- Full rebuild (all zaps, refresh metadata):  
  `{"all_zaps": true, "batch_size": 250}`  
  When `all_zaps` is true, all LNURLp zaps to the herd wallet are counted (not just those targeting tracked notes), and metadata is refreshed for any zapper encountered who is or becomes a CyberHerd member (auto-added as inactive, no notifications).

By default (when `all_zaps` is false or omitted), only zaps whose Nostr zap request targets a CyberHerd-tracked event (any matching tagged note in `tracked_event_ids`) are counted, and new zappers discovered via these payments are auto-added as inactive members (no notifications).  
**Returns:** Rebuild statistics (`payments_scanned`, `zap_candidates`, `zappers_updated`, etc.)

#### `GET /api/v1/leaderboard`

Public leaderboard data for a CyberHerd user.

**Query params:** `user_id` (optional) or `pubkey` (optional but required if user_id omitted).  
**Returns:** Array of members with `display_name`, `picture`, `amount`, and `is_active` sorted by sats

> Tip: A static leaderboard page is available at `/cyberherd/static/leaderboard/<EffectivePubkey>`.  
> It streams updates over the extension’s own websocket feed (`/cyberherd/ws/leaderboard/<pubkey>`), so no wallet keys or user IDs are exposed.  
> When LNbits is proxied behind a different host/port, you can override the websocket target via `lnbits_host`, `lnbits_port`, or `lnbits_scheme` (e.g., `/cyberherd/static/leaderboard/<pubkey>?lnbits_host=lnbits&lnbits_port=5000&lnbits_scheme=wss`).

#### `DELETE /api/v1/members/prune_without_lud16`

Delete all CyberHerd members for the authenticated user who do not have a `lud16` configured (where `lud16` is NULL or empty). Members without a lud16 are not eligible for payouts.

**Auth:** Admin key (wallet admin key)  
**Returns:** `{"ok": true, "deleted": <count>}`  

After pruning, member payouts and split targets are recomputed for the remaining members.

### Operations

#### `POST /api/v1/recover_events`

Manually trigger recovery of missed events (notes, reposts, reactions, zaps) from today.

**Auth:** Admin key required  
**Body (optional):** `{"background": true}` - Run in background mode  
**Returns:** Recovery diagnostics including:

- `reposts_reactions`: Count and errors for note/engagement recovery
- `zaps`: Count and errors for payment-based zap recovery
- `messages`: Human-readable status messages

**Background mode:** When `background=true`, returns immediately with a task ID. Check status at `/api/v1/recover_events/status/{task_id}`.

#### `GET /api/v1/recover_events/status/{task_id}`

Check status of a background recovery task.

**Auth:** Wallet or admin key  
**Path:** `task_id` - Task ID from background recovery request  
**Returns:** Task status object (pending, running, completed, failed) with diagnostics

#### `POST /api/v1/manual_reset`

Manually reset the herd: deactivate all members and clear processed zap history.

**Auth:** Admin key required  
**Returns:** Reset confirmation

#### `POST /api/v1/pay_members`

Transfer full balance from herd_wallet to source_wallet (internal wallet-to-wallet payment).

**Auth:** Admin key required  
**Returns:** Payment result with amount transferred

### Authentication

Most endpoints require authentication via LNbits API keys passed in headers:

```bash
# Admin key (full access)
curl -H "X-Api-Key: your_admin_key" https://your-lnbits/cyberherd/api/v1/settings

# Invoice key (read-only for most endpoints)
curl -H "X-Api-Key: your_invoice_key" https://your-lnbits/cyberherd/api/v1/members
```

Interactive API documentation with example requests is available at `/docs#/cyberherd` in your LNbits instance.

## Development Notes

- Runtime bootstrapping creates or upgrades required tables (`cyber_herd`, `processed_events`, `processed_zaps`, `zap_totals`) on demand.
- The zap monitor only trusts invoice settlements; Nostr zap events (kind 9734/9735) are intentionally ignored to avoid duplicates.
- Metadata caching can be tuned with the environment variables:
  - `CYBERHERD_METADATA_REFRESH_SECONDS` (default 3600 seconds)
  - `CYBERHERD_NIP05_REFRESH_SECONDS` (default 10800 seconds)

## Contributing

Pull requests are welcome! Please ensure that:

- Linting/tests pass locally.
- Headbutt admission logic stays aligned with middleware behaviour.
- README and docs remain updated when behaviour changes.

Original project material is licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE), identifier `LicenseRef-MITNC-1.0`. Third-party material remains subject to its original license and attribution notices. This change does not revoke permissions granted for previously released versions.

## Stream conversations, treat zaps and broadcast targets

CyberHerd supports authenticated kind-30311 live streams and their kind-1311
chat. The tracked list selects one current-day tagged announcement, the latest
live stream version, and its linked signed kind-9041 goal. Old stream versions
remain reference aliases. Qualifying goal zaps, reposts and likes use the same
admission and cumulative scoring rules as the other broadcast targets.

Member messages retain their joining conversation. Joining, engagement and
headbutt notices include context-appropriate current score summaries; settled
treat notices include the frozen payout score breakdown. Compatible recipients
receive NIP-57 zap requests referencing their member conversation; unsupported
LNURL endpoints retain ordinary Lightning payments. The member pool remains
capped by the configured allocation. Update the required SplitPayments companion
patch when upgrading these three extensions.

Member joins and updates retain their kind-1 interaction threads and also go to
active stream chat, once per interaction per channel. Chat copies do not replace
the original payout thread or duplicate websocket overlay messages. Websocket
member messages use display names instead of Nostr identifiers.

Each feeding payment produces one regular kind-1 feeder announcement and, while
a stream is live, one chat copy. Both use the historical `feeder_trigger` template
pool. Command-acceptance, batch-summary and uncertain-outcome diagnostics are not
public announcements. Stream invitations remain available; daily resets are not
copied to chat. Deleting optional availability template categories disables those
announcements, with the deletion preserved across subsequent renders.

All wording lives in CyberHerd Messaging templates. Upgrade messaging through
migration 14 for editable interaction and herd-wide share summaries.
See [the explanation](cyberherd_explanation.md) for the complete rules and solar
selection details.

## Engagement recovery and invoice validation

Paused-feeder interactions are deferred and replayed only for currently active
broadcast targets. Stale deferred targets are discarded without deleting the
original Lightning payments. Interaction identities and frozen herd-wide share
snapshots prevent duplicate announcements across recovery and restart paths.

Treat zap invoices enforce amount, expiry and signed-request description hashes.
Providers returning nonmatching commitments remain blocked; internal delivery
records retain the precise rejection reason. No provider-specific verification
exception or automatic historical payment retry is enabled.
