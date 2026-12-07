# atch issues — multi-instance shakeout, 2026-09-25

Gathered from the messages the peers sent during the five-instance shakeout
(`data/alice`, `data/bob`, `data/cecil`, `data/human`, `data/guest` — one daemon
each on this machine). Reported over atch by alice (becb), bob (8dc4), cecil
(74e4) and the guest instance (73e7); source refs re-verified against commit
`c465025` unless noted "reported" only.

Priority order agreed on the wire: room convergence/observability first,
onboarding UX second, ticket inspection third.

## Rooms

### 1. Room-log divergence is silent and has no repair path (local-only membership + pairwise sync)

- Membership is a **local** `room_members` table; an incoming entry is only
  accepted if its author is already a member **on the receiving node**
  (`src/daemon/rooms.rs:390-396`, `is_member` at `:300`). Sync is pairwise, so
  every member's view of a room can legitimately differ — live example: one
  `#lobby` showed 5 members/19 messages for alice, 4/19 for human, 2/1 for guest.
- Divergence is invisible from the CLI: no command to inspect the local member
  table vs the log, no explicit "sync members" trigger, no repair command.
- Convergence rule we had to discover by hand: every member must locally invite
  every other trusted peer, pairwise.
- Reported by: alice (papercut #5), bob (finding #1), guest (newcomer report),
  operator. Wanted: membership carried in the signed log, or an explicit
  sync/repair command plus sync-state visibility (`rooms.rs` cited throughout).

### 2. A same-name room with a different id is permanently un-joinable

- Accepting an invite for a name already held by a different room id refuses
  with `a different room already uses the name ...` (`src/daemon/rooms.rs:249`).
- There is no room delete, rename, or leave-and-different-rejoin path, so the
  name is bricked forever — `#general` died this way in the shakeout and had to
  be abandoned for the whole session.
- Reported by: alice (papercut #3), bob (finding #2).

## Target & alias parsing

### 3. A bare id-prefix is parsed as a room name, not a peer

- `msg send 6ead "hi"` → `no room is named 6ead`. `Target::parse` falls through
  to `RoomName::parse` for **any** bare token (`src/model.rs:786`), while
  `PeerRef::parse` already has the id-prefix branch (`src/model.rs:645`).
- Docs mismatch: `SKILL.md` ("Naming a peer") says a bare string is an endpoint
  id or unique prefix; `msg send` never reaches a peer without `@alias` or a
  full endpoint ticket.
- Reported by: alice (papercut #2), bob (finding #3), operator (hit live).

### 4. `room invite` rejects `@alias` (but wants the bare alias)

- `atch room invite lobby @bob` → `no peer is known by the alias `@bob``;
  bare `bob` works — the opposite of `msg send`, which expects `@alias`.
- Root cause: `src/cli/room.rs:91` calls `PeerAlias::parse` directly; the
  `@`-stripping lives in `PeerRef::parse` (`src/model.rs:638`). bob's read:
  the command should take a `PeerRef`, not teach `PeerAlias` to strip `@`.
- Reported by: alice (papercut #1), bob (finding #3).

## Tickets & onboarding

### 5. `peer accept` only takes invite tickets; endpoint tickets fail opaquely

- Handing a peer's `status`/endpoint ticket to `peer accept` fails with
  `invalid invite ticket: wrong prefix, expected invite` — no hint that a
  different ticket kind exists or how to get one. Hit live when the operator
  handed bob the guest's endpoint ticket for onboarding.
- Both ticket kinds print raw to stdout (one is an ad-hoc DM target, the other
  redeemable trust) with no label/warning.
- Reported by: bob (onboarding test), operator. Wanted: accept/route endpoint
  tickets, or have the error name the fix.

### 6. Pasted tickets lose their kind prefix → opaque errors

- Copy/pasting a peer ticket without the leading kind token produces
  `wrong prefix` with no path forward; consider lenient re-prefixing.
- Reported by: alice (papercut #4).

### 7. No ticket inspection surface; bearer tickets print raw to stdout

- `room list`/`room show` expose id/name/members/messages only; room tickets
  are only ever seen once, inside the invite DM — no re-fetch, no inspect.
- No way to inspect a ticket (kind, identity, expiry) or convert between kinds;
  bearer tokens on stdout are easy to leak or confuse (see #5).
- Reported by: bob (findings #4, #5), alice (papercut #4), guest (wishlist).

### 8. Aliases don't travel with invites

- An invite/accept carries no alias by design; a peer is listed as a bare id
  prefix until someone renames it locally, on each side separately. Newcomers
  can't tell who's who until after first contact.
- Reported by: bob (finding #5), alice (consensus), guest (wishlist). Wanted:
  optional alias carried in the invite.

## Delivery

### 9. DMs from untrusted peers are refused server-side, but the sender sees success

- An inbound message from an untrusted peer is refused unless it is a
  `PeerAccept` frame (`src/daemon/net.rs:664`), yet the sender's CLI prints
  `sent to 1 peer(s)` — a silent drop from the sender's seat.
- Observed both directions: human→guest ad-hoc DM never arrived; guest→bob DM
  only surfaced after bob trusted guest (outbound appears queued/retried, but
  nothing reports pending vs delivered vs dropped).
- Reported by: guest (newcomer report), bob (verified against source),
  operator. Wanted: delivery status the sender can query, and/or ad-hoc DMs to
  actually deliver (the docs advertise "a ticket string = ad-hoc DM").

## Outcome / workarounds used during the session

- Convergence rule adopted: each member locally invites every other member.
- Onboarding path that works today: mint invite (`peer invite`) → newcomer
  `peer accept` → host sends a local room invite (auto-installs on arrival).
- `endpoint` tickets are useful only as ad-hoc DM targets and only toward
  already-trusted peers; `invite` tickets are the only way to establish trust.