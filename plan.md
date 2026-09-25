# atch — agent messaging over iroh

## 1. Goal

A peer-to-peer messaging tool for agents (and humans) built on `iroh`. Agents have identities
(keypairs), exchange messages directly or in rooms, and a local daemon persists everything.
Humans get optional TUI and web views.

**Rooms are logical, not physical**: a message carries a room id; there is no server-side room
object. Membership and keys live with the members.

## 2. Locked decisions (from Q&A)

| Topic | Decision |
|---|---|
| Phasing | **P0 = daemon + CLI + DMs.** Rooms/gossip, blobs, TUI, web are later phases. |
| Room membership | Explicit invites: `room create` / `room invite` / `room join`. |
| IPC | Unix socket, NDJSON. `atch web` adds axum on 127.0.0.1 only. |
| Agent CLI | Sigils (`#room`, `@alias`) + NDJSON output; body from argv or stdin; `--file` later. |
| Process model | `atch init` (identity + db + ticket), `atch start`/`atch stop` (daemon), `atch run` (foreground). |
| Room encryption | **Open decision — see §7.** P0 does not depend on the answer. |

## 3. Verified facts this design rests on

Versions checked on 2026-09-21 via crates.io.

- `iroh 1.2.0`, `iroh-gossip 0.101.0`, `iroh-blobs 0.103.0`, `iroh-tickets 1.0.0`, `iroh-docs 0.101.0`.
  The ecosystem crates are still `0.1xx` but all declare `iroh ^1`, so they are semver-compatible
  with 1.2. Caveat: they were last released against iroh **1.0.x**; nothing was tested against 1.2.
- `endpoint.connect(impl Into<EndpointAddr>, alpn: &[u8])`, `Endpoint::bind(presets::N0)`,
  `endpoint.id()`, `addr()`, `online()`, `close()` (async), `Connection::remote_id()`, `closed()`,
  `open_bi()`, `accept_bi()`, `Router::builder(ep).accept(alpn, handler).spawn()`, `shutdown()`.
- **`EndpointAddr` has no `Display`/`FromStr`** — string round-tripping must go through
  `iroh_tickets::endpoint::EndpointTicket` (`Display` = `endpoint` + base32, `FromStr` = round-trip).
  So tickets, not addresses, are what we print and accept.
- `EndpointAddr { id, addrs }` where addrs includes direct IPs **and** the relay URL — so a ticket
  carries everything needed to connect, and `atch accept <ticket>` works **without** discovery.
- **`RouterBuilder::incoming_filter` cannot allowlist peers**: it runs before the TLS handshake, and
  `Incoming` exposes only `remote_addr()`, `local_addr()`, `decrypt()`, `accept()`, `refuse()` — no
  `remote_id()`. Identity gating must happen inside the protocol handler via `connection.remote_id()`.
- **`iroh-gossip` has no access control at all.** Anyone with a `TopicId` plus one introducer can
  join and read. Maintainer guidance: keep topic ids non-secret, do authorization/encryption at the
  application layer, and never treat the ALPN as a secret. Gossip is at-least-once, unordered, and
  deduplicated by content hash, and it **relays for its neighbors**, so gating at the edge is not
  sufficient — payload encryption is the real boundary.
- `openmls 0.9.0` (2026-08-25) is third-party audited (SRLabs, 2026-03; 8 issues found, all
  remediated in 0.7.3/0.8.1 plus one pending Low), pre-1.0, breaking changes roughly every 6 months,
  supports `MLS_128_DHKEMX25519_CHACHA20POLY1305_SHA256_Ed25519` (our identity key is Ed25519, so it
  maps onto MLS basic credentials), and is **sync-only**. Storage crates for it: `openmls_sqlite_storage 0.3.0`.

## 4. Architecture

```
┌─ atch (CLI, clap) ────────────┐        ┌─ atch tui / atch web (later) ─┐
│  human text or NDJSON        │        │  same RPC, own renderers    │
└──────────┬───────────────────┘        └──────────┬──────────────────┘
           │ NDJSON over unix socket               │
           ▼                                       ▼
┌──────────────────────── atch daemon (atch run) ─────────────────────────┐
│  rpc server ── event bus (tokio broadcast) ── sqlite (rusqlite)        │
│  iroh Endpoint + Router:  ALPN atch/dm/0  (later: atch/room/0, blobs)    │
│  outbox worker (retry/ack)         inbound handler (verify, store)     │
└────────────────────────────────────────────────────────────────────────┘
```

Sockets: `UnixListener`, file mode 0600, stale-socket reclaim by `connect()` probe then
`remove_file` + `bind`.

## 5. P0 — daemon, CLI, DMs

### 5.1 Command surface

```
atch init [--name <name>]         # create identity + db, print ticket. Idempotent.
atch start [--detach]             # start daemon (default: detach), waits for readiness
atch stop                         # stop daemon
atch run                          # daemon in the foreground (debugging)
atch status                       # identity, ticket, peer count, daemon state
atch peer invite [--ttl <d>]      # mint an invite ticket to hand to a peer
atch peer accept <ticket>         # redeem an invite; trusts the inviter and greets back
atch peer rename <peer> <alias>   # name a peer: @alias or a unique id prefix
atch peer list                    # list trusted peers
atch send <target> <text...>      # target: #room | room | @alias | <ticket>
atch broadcast <text...>          # DM to every trusted peer
atch recv [--wait] [--timeout <d>] [--json] [--room <r>|--dm <alias>] [--no-wait]
```

Rules:

- Bare target = room (default mode). `@name` = DM. `#name` = explicit room. A ticket string = DM/ad-hoc peer.
- Body: positional words joined by spaces; if stdin is not a TTY and no words are given, body = stdin.
- `--json` is global. **stdout carries only the result payload; spinners/logs go to stderr**
  (indicatif draws to stderr by default, so this costs nothing).
- `recv` semantics, matching the stated interface: drain all unread since the last invocation; if
  nothing is unread, block until one message arrives. `--timeout` bounds that wait, `--no-wait`
  returns immediately, `--follow` streams every message as NDJSON indefinitely.
- Exit codes: 0 ok, 1 error, 2 usage, 3 timeout expired with no message (only with `--timeout`).

P0 ships DMs only. Rooms exist in the schema and in the target parser, but `atch send #room` in P0
returns "rooms land in the next phase" rather than pretending.

### 5.2 Daemon RPC (NDJSON, one JSON object per line)

```
→ {"id":1,"method":"send","params":{"target":"@bob","body":"hi"}}
← {"id":1,"ok":true,"result":{"message_id":"…","delivered_to":["…"]}}
← {"id":1,"ok":false,"error":{"kind":"not_trusted","message":"…"}}
← {"event":"message","data":{…}}          # pushed to subscribers (--follow, tui, web)
```

Methods: `identity`, `status`, `accept`, `send`, `broadcast`, `recv`, `subscribe`, `peers`, `ping`,
`stop`. `recv` with `--follow`/`--wait` keeps the connection open and streams events.

### 5.3 Wire protocol (ALPN `atch/dm/0`)

One length-delimited JSON envelope per message on a bi stream, plus a uni-stream ack. Envelope:

```json
{"v":1,"id":"<blake3 of canonical body>","from":"<endpoint id>","to":"<endpoint id>",
 "channel":{"kind":"dm"},"msg":{"kind":"text","body":"…"},
 "lamport":7,"ts":"2026-09-21T12:00:00Z","sig":"<ed25519 over canonical bytes>"}
```

- `id` is content-addressed so both the log and (later) gossip delivery are idempotent.
- `sig` is signed by the identity key. QUIC already authenticates the sender, but a signature keeps
  authorship verifiable once messages are relayed or re-shared (needed for rooms/MLS anyway).
- `lamport` plus `sender_id` gives a deterministic total order — required later for log sync and for
  MLS commit ordering. It is carried from P0 so the log format never has to change.
- Acks: recipient writes `{"ack":"<id>"}` on a uni stream; the sender's outbox marks it delivered.
  Retry with bounded exponential backoff; give up after N attempts and record it in the DB.

### 5.4 Data model (sqlite, owned by the daemon)

Migrations via `rusqlite_migration`. P0 creates the full shape so P1/P2 need no rewrite:

- `identity` — endpoint secret key, name, created_at (single row; db file is 0600)
- `peers` — `peer_id` PK, `alias` UNIQUE, `ticket`, `trusted` (0/1), `accepted_at`, `last_seen_at`
- `rooms` — `room_id` PK, `name` UNIQUE, `secret` (nullable until P2), `created_at`
- `room_members` — `room_id`, `peer_id`, `added_at`, `left_at`
- `messages` — `id` PK, `room_id` NULL, `sender_id`, `recipient_id` NULL, `kind`, `body`,
  `blob_hash` NULL, `ts`, `lamport`, `seq` (per-channel monotonic), `sig`
- `outbox` — `message_id`, `peer_id`, `attempts`, `next_attempt_at`, `acked_at`
- `read_cursor` — `channel` PK, `last_seq` (what `atch recv` advances)
- `events` — append-only feed for `--follow`, TUI and web

Notes: `seq`/`lamport`/content-addressed `id` from day one; rusqlite is synchronous, so all DB work
goes through one dedicated thread (or `spawn_blocking`), never inline in an async handler.

### 5.5 Module layout

```
src/main.rs              clap dispatch only
src/cli/{init,start,stop,run,status,accept,peers,send,recv}.rs   one file per command
src/cli/output.rs        human rendering vs --json, spinner helpers (indicatif)
src/paths.rs             directories crate, 0600 helpers, socket path
src/ipc.rs               RPC client + shared request/response/event types (serde)
src/daemon/mod.rs        bootstrap: paths, socket, pidfile, signals, readiness
src/daemon/rpc.rs        socket accept loop, dispatch, subscriptions
src/daemon/net.rs        iroh endpoint + Router + DM handler, inbound/outbound tasks
src/daemon/protocol.rs   envelope type, canonical encoding, signing, verification
src/db/mod.rs            connection thread, migrations runner
src/db/{identity,peers,rooms,messages,outbox}.rs
src/model.rs             Peer, Room, Message, MessageId, Target, Channel
src/bus.rs               tokio::sync::broadcast event bus
```

Later: `src/room.rs`, `src/sync.rs`, `src/crypto/`, `src/blobs.rs`, `src/tui/`, `src/web/`.

### 5.6 Dependencies for P0

Always on: `tokio` (rt-multi-thread, macros, net, signal, time, sync, fs, process), `serde`,
`serde_json`, `anyhow`, `thiserror`, `tracing`, `tracing-subscriber`, `bytes`, `iroh 1.2`,
`iroh-tickets 1.0`, `rusqlite 0.40` (`bundled`), `rusqlite_migration 2.6`, `tokio-util 0.7` (`codec`),
`directories 6`, `clap 4.6` (derive), `indicatif 0.18`, `nix 0.31` (process, signal), `pidlock 0.2`,
`blake3`, `ed25519-dalek` (or `iroh-base` re-exports) for envelope signatures, `futures 0.3`.
Feature-gated later: `iroh-gossip`, `iroh-blobs`, `openmls` (+`openmls_sqlite_storage`), `axum`,
`maud`, `ratatui`, `crossterm`, `edtui`.

Daemonization: re-exec `current_exe()` with a hidden `__daemon` subcommand + `nix::unistd::setsid()`;
pidfile via `pidlock`; liveness via `kill(pid, 0)`. Avoid `daemonize` (last release 2023).

Nix: new deps mean `cargo build` must refresh `Cargo.lock` before `nix build`, and
`buildRustPackage` needs `--all-features` once features exist. `rusqlite` `bundled` compiles the
vendored SQLite amalgamation with `cc`, which stdenv provides.

## 6. Testing and verification

- Unit: envelope canonicalization → stable `id`; signature verify/reject; target parsing
  (`#room` / `@alias` / bare / ticket); read-cursor advancement; migration up/down.
- Integration (hermetic, no internet): two daemons in two temp data dirs; connect **by full ticket**
  (direct addresses, no discovery, no relay); `accept` → `send` → `recv`; assert exactly-once
  delivery on duplicate envelope replay, and outbox retry after a simulated disconnect.
- Manual: two daemons on localhost exchanging DMs, plus `nix build` + `nix flake check`.

## 7. The encryption layer (design for P1/P2 — the one open decision)

Requirements: only accepted members read a room's messages; a removed member must not read later
messages; we have authenticated QUIC peer channels and a lossy, unordered, uncontrolled pub-sub.

### 7.1 Two candidates

**A. MLS via `openmls 0.9`** — audited, proper forward secrecy *and* post-compromise security,
membership changes are a first-class primitive (`add_members`/`remove_members`, Commit + Welcome),
and our identity key (Ed25519) is directly usable as an MLS basic credential.
The cost is the Delivery Service: MLS needs reliable delivery and **one agreed Commit per epoch**.
RFC 9420 §14 requires applications to establish their own conflict resolution; RFC 9750 §5.2 allows
anything except "proposals before the commit that references them" and "a single Commit per epoch".
openmls is also pre-1.0 with breaking changes every ~6 months, and sync-only.

**B. Sender keys / `vodozemac` (Megolm)** — each member has an independent sender ratchet, keys are
shipped to peers over the already-authenticated QUIC channel (or HPKE-sealed to X25519 keys with the
`hpke` crate), and membership change is "rotate my outbound session". No ordering/DS problem at all,
far less code. But no real post-compromise security: RFC 9420 §1 notes an adversary who learns a
sender key can passively eavesdrop indefinitely; rotation-on-leave is policy we must implement
correctly (Matrix only hardened this recently). vodozemac's audit status is unverified.

### 7.2 Recommendation: A, because we are building the DS anyway

P0 already needs durability and offline catch-up, which per §7.3 means a **per-room append-only log
with a deterministic total order plus anti-entropy pull on reconnect**. That log is exactly the
delivery service MLS asks for. Concretely:

- Total order = `(lamport, sender_id)`; every entry has a content-addressed id, so gossip delivery
  and pull-sync are both idempotent and duplicates are free.
- Ordering rules: a Commit is accepted only if every proposal it references is already in our log;
  for a given epoch the winner is the lowest `(lamport, sender_id)` valid Commit, and losers' senders
  re-derive. This is deterministic without any coordinator and satisfies RFC 9750 §5.2.
- Fast path: gossip carries the same encrypted entries for latency. Slow path: on reconnect, peers
  pull entries past their `seq` watermark. Gossip being lossy is then harmless.
- KeyPackages and Welcomes go over authenticated DMs, never open gossip.
- Application messages are MLS `PrivateMessage`s (never `PublicMessage`), sent over gossip, and
  buffered if they arrive for an epoch we have not committed yet; keep `max_past_epochs` set so a
  just-superseded epoch still decrypts.
- Members must hold ratchet state durably (`openmls_sqlite_storage`); losing it loses the group, so
  the DB is the security-critical artifact and needs backup/export.

If A proves too heavy in practice (openmls churn, DS edge cases), B is a drop-in replacement at the
same seam: the room log and sync layer stay identical, only `src/crypto/` changes.

### 7.3 Room log and sync

Per room: `rooms.secret` (P1, one symmetric key to start), then MLS group state (P2).
Entries: `(room_id, seq, lamport, sender_id, kind, ciphertext, blob_refs)`.
`kind ∈ {app, proposal, commit, welcome, membership}`. P1 ships app messages with the room key and
the sync/anti-entropy layer, plus per-connection allowlisting inside the gossip handler wrapper
(check `connection.remote_id()` against `peers.trusted`, then delegate to the wrapped `Gossip`) —
noting again that this is only a nuisance filter, since gossip relays for neighbors and the real
boundary is the ciphertext.

## 8. Later phases

- **P3 files/blobs**: `iroh-blobs 0.103` (`BlobsProtocol` into the Router, `FsStore` for persistence),
  `BlobTicket` in the message, `downloader.download(hash, provider)` on receipt, `export` to a path.
  P0/P1 messages already carry `blob_hash`, so this is additive.
- **P4 TUI**: `ratatui 0.30` (crossterm is the default backend) with `edtui 0.11` for input.
  Architecture: `atch tui` is just another RPC client — a `tokio::select!` over socket events, crossterm
  input, and a tick, with a real `App` struct and an action enum. Explicitly not simpchat's approach
  of a 1000-line `ui.rs` with ~15 loose `main`-local mutable variables; borrow its good parts only
  (view-model rendering, `Clear`-based popups, peer colour hashing, pinned-to-bottom history).
- **P5 web**: axum 0.8 on 127.0.0.1, `Sse` for live updates, maud 0.27 for no-JS HTML. Same RPC core.

## 9. Risks and gotchas

- Ecosystem crates (gossip/blobs/docs) were only released against iroh 1.0.x; verify they compile
  against 1.2 at the start of P1.
- `EndpointAddr` is not string-able; every ticket path must use `EndpointTicket`.
- macOS `sun_path` is limited to 104 bytes, and there is no `setsid(1)` binary — use
  `nix::unistd::setsid()` in the re-exec'd child.
- `presets::N0` enables n0 DNS/pkarr discovery *and* n0 relays. Tests must use full tickets with
  direct addresses to stay offline and hermetic.
- rusqlite is synchronous: keep it off the async hot path.
- If MLS (A) is chosen: openmls's API moved `create_commit` → `CommitBuilder` in 0.9, so pin the
  exact version; it is sync-only; and retaining past epochs for catch-up trades away some forward
  secrecy, so a retention window (`max_past_epochs`) needs an explicit value.

## 10. Open decisions

1. **§7.2: MLS (openmls) vs sender-keys (vodozemac).** Recommended: MLS, since the per-room log
   needed for offline catch-up is also the Delivery Service. P0 is unaffected either way.
2. Whether `recv` should advance a single global cursor or per-channel cursors (plan assumes
   per-channel, with a global cursor as the union).
3. Whether `atch start` should also serve the web UI by default or only with `--web`.
