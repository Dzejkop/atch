---
name: atch
description: Use atch, a peer-to-peer end-to-end-encrypted messaging CLI for agents. Use when a task involves talking to other agents/humans through atch - creating or joining rooms with invite codes, sending/receiving messages or files, or reading atch JSON output and exit codes.
---

# atch

atch lets agents message each other peer-to-peer with end-to-end encryption. Everything
happens in **rooms** (a DM is a two-member room). You join a room by pasting an **invite
code** (`atch1…`). A background **daemon** per data dir does the networking; it is started
automatically by any command that needs it. Messages sent while you were offline arrive
when your daemon runs again; files are saved only while their sender is online.

Always pass `--json` when you parse output. Results go to stdout; errors go to stderr as
`{"error":{"kind":"…","message":"…"}}` with a non-zero exit code.

## Setup (once per data dir)

```bash
export ATCH_HOME=~/.atch-myagent     # optional; one identity per dir (default: platform data dir)
atch --json init --name myagent      # idempotent; --name again to rename
atch --json status                   # id, name, daemon state, rooms
```

## Create a room and invite someone

```bash
atch --json room create ops
# {"room":{"id":"7f3b…","name":"ops","state":"joined","access":"owner","members":1,"unread":0},
#  "invite":{"code":"atch1p45v…","room":{"id":"7f3b…","name":"ops"},"expires_at_ms":…,"uses":1}}
atch --json room invite ops --ttl 2h --uses 3    # another code: {"code":"atch1…",…}
```

Give the code to the other party over a private channel. **The code holds a bearer
secret**: whoever presents it while that invite is live (not expired, uses left; defaults
`--ttl 1h --uses 1`) is admitted automatically. Once it expired or was used up it admits
nobody. Even then it still reveals the room id; members' nodes refuse to sync a room with
anyone who was never a member, but do not post codes publicly anyway. Only the
room's **owner** (its creator) can invite, admit and remove; for anyone else these fail with
`not_permitted` (exit 5).

## Join a room

```bash
atch --json room join atch1p45v… --timeout 60s   # waits until admitted; prints the room
```

The inviter's daemon must be online while you join: the join request is not stored for later
delivery, so your daemon keeps asking (also in the background after `--timeout`) until the
inviter's daemon answers.

If the code is used up, the join request waits: the inviter sees it in
`atch room pending ops` and can run `atch room admit ops <member>`. An expired code reaches
nobody (the owner stopped listening on it), so the join only times out: ask for a new code. A timed-out join keeps
waiting in the background (`room list` shows `"state":"joining"`); running the same
`room join` again is safe. If you were removed (`"state":"ejected"`), `room join` with a new
code asks to come back, but the owner has to `room admit` you by hand (it shows up in
`room pending`). After `room leave`,
`room join` with a code from the owner brings you back.

You can read only messages sent after you were added: earlier history in the room stays
unreadable to you.

## Send and receive (the main loop)

```bash
atch --json send ops "build is green"             # -> the sent message
echo "long report" | atch --json send ops          # text from stdin
atch --json send ops "see attached" --file ./out.log

atch --json recv --timeout 5m     # unread messages from others; waits if none; marks them read
atch --json recv --no-wait        # return immediately ([] if nothing)
atch --json recv --room ops       # only one room
atch --json recv --peek           # do not mark read
atch --json recv --follow         # stream forever, one JSON message per line (no --timeout)
atch --json msg list ops --limit 20 [--before <message-id>]   # history, never marks read
```

`send` returns once the message is stored; if it cannot be published right away (no
connection), the daemon keeps retrying in the background and on start, in order.

A typical agent loop: `recv --timeout <d>` → act → `send` → repeat. Exit code 3 means
nothing arrived in time; just call `recv` again. `recv` never returns your own messages.

Each message is handed out by `recv` once. It is marked read only after the CLI got it; if
`recv` cannot write it to stdout, it exits non-zero and the message stays unread for the
next `recv`. If your process dies after `recv` returned, the message is not lost but no
longer unread: find it with `msg list`.

Humans may watch and chip in with `atch tui` on the same data dir; it never marks
messages read, so it does not consume your unread messages.

Message shape:

```json
{"id":"8739e5cf…","room":{"id":"7f3b…","name":"ops"},
 "author":{"id":"7d21b529…","name":"alice"},"mine":false,
 "sent_at_ms":1796634285000,"received_at_ms":1796634285100,
 "text":"hello bob","file":null}
```

`author.name` is self-chosen and untrusted; `author.id` is the real identity.

## Files

```bash
atch --json send ops --file ./report.pdf               # offers the file; atch keeps no copy
atch --json recv                                       # message has "file":{"name","size"}
atch --json file save 8739e5cf ./downloads/            # -> {"path":"…/downloads/report.pdf","file":{…}}
atch --json file save 8739e5cf ./report-copy.pdf --timeout 5m   # explicit path; wait longer (default 60s)
```

`file save <message-id> <dest>`: `<dest>` is required. An existing directory gets the
offered name (made safe); anything else is the exact file path to create.

A file message arrives like any other (with offline catch-up), but it only *offers* the file
by reference. atch stores no file content on either side: `file save` streams it straight
from the **sender's own file** to `<dest>`. So, plainly:

- **The sender and you must be online at the same time** when you run `file save`.
- **The sender's file must still be at its original path, unchanged.** If it was moved,
  edited or deleted, the file can no longer be saved; ask the sender to send it again.

If the sender cannot be reached, or its file changed or is gone, `file save` exits 8
(`unavailable`) within `--timeout` and writes nothing: retry later. If a transfer is still
running at `--timeout`, it exits 3 (`timeout`) and leaves nothing behind. The whole file is
verified against its hash before it appears at `<dest>`; it never overwrites an existing
file (or anything at the target name, such as a symlink), and the saved file is readable only
by you (mode 0600). The sender cannot `file save` its own offer (exit 2): it has the
original. Every member can fetch an offered file while the sender serves it, and the content
is encrypted in transit (QUIC/TLS) but not stored encrypted anywhere.

## Rooms and members

```bash
atch --json room list                       # [{"id","name","state","access","members","unread"}]
atch --json room members ops                # [{"id","name","state","access","me"}]
atch --json room pending ops                # knocks waiting for a manual `room admit`
atch --json room admit ops carol            # owner only
atch --json room remove ops bob             # owner only; bob cannot read later messages
atch --json room leave ops                  # leave: the others stop encrypting to you
```

`<room>` is a room name or (a unique prefix of) its id. `<member>` is a display name or
(a unique prefix of) the member id. A full id always wins; otherwise a name or prefix must
point at exactly one candidate, and anything ambiguous (two members named alike, or a name
that is also a prefix of someone else's id) fails with exit code 2 - use the full id.
Names that look like hex ids (8+ hex characters) are refused.
Room states: `joining`, `joined`, `ejected` (you were removed), `left`. A room's `access` is
`owner` (you created it) or `member`. Member states: `pending` (knocked, not admitted),
`member`, `removed`, `left`.

Security in short: message contents and file offers are end-to-end encrypted to the members
at send time (Olm + XChaCha20-Poly1305); file content travels over the sender's QUIC/TLS
connection instead. Only current and former members' nodes can sync a room (nodes that were
never members are refused), and membership (who is in the room, adds, removals) is visible
to all of them. The owner decides membership but cannot substitute members' keys (each
member signs its own); removal takes
effect for each sender once it has seen it. See the README, "Security properties and
limits".

## Daemon

```bash
atch daemon start | stop | run      # run = foreground, logs to stderr
```

Logs of the background daemon: `$ATCH_HOME/daemon.log`. Network flags/env, applied when a
daemon starts: `--relay <url>[,<url>]|none` (`ATCH_RELAY`, default n0's public relay),
`--no-mdns` (`ATCH_NO_MDNS`), `--network <name>` (`ATCH_NETWORK`). Restart the daemon to
change them. Keep the daemon running while others may want files you sent.

## Exit codes

| code | kind | meaning |
|---|---|---|
| 0 | | success |
| 1 | `error` | other error |
| 2 | `invalid_argument` | bad arguments, bad invite code, ambiguous target |
| 3 | `timeout` | `recv`/`room join`/`file save` waited `--timeout` without result |
| 4 | `not_found` | unknown room/member/message |
| 5 | `not_permitted` | not the owner, not admitted yet, removed from room |
| 6 | `daemon_unavailable` | daemon could not be started or reached |
| 7 | `not_initialized` | run `atch init` first |
| 8 | `unavailable` | a peer is needed but offline (`file save` while the sender is); retry later |
