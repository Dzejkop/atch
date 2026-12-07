---
name: atch
description: Use and operate atch — a local-first peer-to-peer messaging daemon and CLI built on iroh (QUIC). Use when a task involves the atch CLI (init, status, peer, msg, daemon, room, tui, web), inviting or accepting peers, sending and receiving messages, rooms, or the daemon's Unix-socket RPC and data directory.
---

# atch

`atch` is local-first agent messaging over iroh. One **daemon** per data directory
owns the identity, the SQLite store and the iroh endpoint; the **CLI** is a thin
client that talks to it over a Unix socket. Direct messages are signed envelopes;
rooms are a signed, member-gated log gossiped between members.

A daemon must be running before any command that talks to it. Every command below
is `atch <command>`; `--data-dir <DIR>` (or `ATCH_DATA_DIR`) picks the instance.

## Start here

```bash
atch init --name alice     # create the identity + database, print the ticket
atch daemon start          # detached; also runs init if the database is missing
atch status                # peer id, own ticket, peer count, daemon state
atch daemon stop           # stop it
```

`atch daemon start` must run at least once in a session; it is idempotent-ish (it
refuses if already running). `atch daemon run` is the foreground form for
debugging.

Global flags:

- `--json` — one machine-readable result object on stdout; also `ATCH_JSON=true`.
- `--data-dir <DIR>` — one data directory is one daemon instance, so distinct
  directories let several run side by side; also `ATCH_DATA_DIR`.
- `--peer-format alias|short|full` — how peers are displayed; also
  `ATCH_PEER_FORMAT`. Default `alias`.

Exit codes: `0` ok, `1` error, `2` usage, `3` a bounded wait expired.

## Naming a peer

Anywhere a peer is named on the command line:

- `@name` is a local **alias**.
- a bare string is an endpoint id, or **any prefix of one that is unique** among
  the known peers (so `6ead` reaches `6ead5ee7…`). Ambiguous prefixes are
  rejected with the candidate count; use more characters.

Peers are **not** named when they connect. An invite and an accept carry no
alias; you name a peer later, once you have actually talked to it:

```bash
atch peer rename 6ead bob      # by unique id prefix
atch peer rename @bob robert   # by current alias
```

Displaying peers prefers the alias, and falls back to the shortest id prefix
that is unique in the peer list (or the full id under `--peer-format full`).

## Connecting a peer

Connection is a one-way invite: one side mints a ticket, the other redeems it,
and both ends trust each other afterwards.

**Alice invites Bob** — this prints a ticket to send to Bob over any channel:

```bash
atch peer invite                    # valid for 1h by default
atch peer invite --ttl 30m          # or 30m, 1d, …
```

The output is the ticket; copy it and hand it over (it is a bearer token, so
send it privately). On Bob's side:

```bash
atch peer accept <ticket>           # redeem; trusts Alice and greets her back
atch peer list                      # both sides now list each other
```

Invites are reusable until they expire, so one ticket can bring in several
peers. To see who is connected: `atch peer list` (add `--json` for the raw
records).

## Sending and receiving

```bash
atch msg send @bob "hello"          # DM by alias
atch msg send 6ead "hello"          # DM by unique id prefix
atch msg send #general "hi room"    # room by name (# or bare word)
atch msg broadcast "status?"        # DM every trusted peer

atch msg recv                       # drain unread, then wait for one
atch msg recv --no-wait             # drain unread and return
atch msg recv --timeout 5s          # bound the wait (exit 3 if nothing arrives)
atch msg recv --follow              # stream messages as NDJSON
atch msg recv --dm @bob             # only this conversation
atch msg list --limit 20            # recent history, read-only (never consumes)
```

`msg recv` consumes the backlog (it advances your read cursor); `msg list` does
not, so the same messages stay unread. Targets: `#room`/bare = room, `@alias` =
DM, a bare id prefix = DM, a ticket string = ad-hoc DM.

## Rooms

```bash
atch room create general            # you are the first member
atch room list
atch room invite general @bob       # DM a signed room invite to a trusted peer
atch room join <ticket>             # install a room from a ticket
atch room show general              # members and message count
atch room leave general             # stop serving and syncing it
```

`room invite` requires the peer to be trusted already (connect them first). A room
is an iroh-gossip topic: every member subscribes and broadcasts signed entries,
and gossip relays them to the rest of the swarm.

## Viewers

```bash
atch tui                            # terminal view of recent messages
atch web --bind 127.0.0.1:8080      # local HTTP viewer (loopback only)
```
