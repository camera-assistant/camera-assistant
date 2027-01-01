# Public API version 1

The listener is off by default. Set `--api-listen 127.0.0.1:18557`,
`CA_API_LISTEN` or the top-level TOML field `api_listen` on `ca-server serve`.
It serves plain HTTP and WebSocket. Keep it on a trusted interface.
Core retains a random server ID in `config.json` under `settings.server_id`
when a data directory is configured. Stateless core launches generate a fresh ID.

## First start and access

Open `/setup` from a browser on the server using a loopback address or through
trusted Supervisor ingress. Choose a username and a Camera Assistant password
of 12 to 1024 bytes. Setup closes after the first account is saved. Core stores
the salted Argon2id hash under `settings.users` in `config.json`. A missing,
null or empty user map leaves setup available. With the public listener
enabled, malformed account records or hashes outside the setup Argon2id
profile stop startup so the operator can restore the original data. All Preview
users are administrators. Never enter Home Assistant credentials here.

If setup reports that the administrator is active but storage is unconfirmed,
try signing in with the submitted credentials. Check again after restart.
Restore configuration and secrets together. Core rejects inconsistent token
IDs and duplicate token digests so each listed token can be revoked by its ID.

Setup and token edits require a private data directory and files owned by
the service user. With read-only storage, existing accounts and tokens still
work. Without storage, clients can still read the greeting and `GET /health`.
Health returns 200 while the core loop responds, even if a camera is down.

To trust Home Assistant Supervisor, set `--ingress-peer`, `CA_INGRESS_PEER`
or TOML `ingress_peer` to its exact IP address. Only that TCP peer can assert
a user via `X-Remote-User-Id`. Forwarded addresses never establish trust.
Use a dedicated peer that strips client-supplied identity headers. Never
expose loopback setup through a reverse proxy. Use TLS termination before
sending credentials over a network.

For ingress WebSocket login, also set `--ingress-origin`, `CA_INGRESS_ORIGIN`
or TOML `ingress_origin` to the exact origin shown by the Home Assistant
browser, such as `https://ha.example:8123`. Use the scheme and host with
any non-default port, without a trailing slash or path. The upgrade must
carry exactly one matching `Origin` header. Without this setting, ingress
WebSocket login is disabled. Password and token login remain available.

HTTP clients can use `Authorization: Bearer <token>`. The reserved web and
media routes return 401 without authentication and 404 until their content
ships. A player can also GET a signed `/media/` URL for one minute. The
HMAC-SHA256 covers the exact encoded path followed by the eight-byte
big-endian Unix expiry. The signing key lives in `secrets.json`. Keep signed
URLs out of logs. Supply an encoded path without dot segments, raw spaces,
a query or a fragment. The signer rejects paths that a browser would rewrite.

## WebSocket

Connect at `/ws`. The first text frame carries `server_id`, `server_version`,
`schema_version` and `min_supported_schema_version`. Send JSON text frames
of at most 64 KiB, one command per frame. Send `auth/login` first. A failed
login or any other first command closes the connection after the error reply.
Complete sign-in within 15 seconds of the greeting. Ping and pong frames
do not extend the deadline. Password checks wait for a single hashing slot
within this deadline. Wait for a successful reply before sending further
commands.

Choose exactly one login method. Password attempts across all sockets
share a rolling 60-second window. Core admits up to five per TCP peer,
or 15 for the configured Supervisor peer, with a global maximum of 30.
Both successful and failed attempts count. Excess attempts receive
`unauthorized` before entering the hashing queue. Wait a minute before
retrying. Token and trusted ingress login remain available.

```json
{"message_id":"1","command":"auth/login","args":{"token":"<your token>"}}
```

Each command gets one reply with the same `message_id` and either `result` or
`error_code` and `details`. Use a string of 1 to 128 characters for the ID.
Malformed requests without a usable ID receive an empty ID. The schema defines
the fixed error codes. Clients should branch on the code and treat details as text.

See the [generated reference](api-reference.md) for a complete example session,
commands, results, events and field types.

For the Home Assistant integration, create a token manually with
`home_assistant: true` so its cameras have Home Assistant ownership. Copy
the token into the integration when issued. Core stores only a SHA-256
digest and metadata in `secrets.json`. Up to 128 tokens can remain active
until revoked.

A storage error or lost reply can leave a token change in effect. Before
retrying, reconnect if necessary and check `auth/tokens_list`. Revoke any
new token whose secret you did not receive. Use a distinct name for each
creation so you can identify it. If storage reported a failure, check
again after restart because the change may not have reached disk.

Every Preview token grants administrator access, including permission to
issue and revoke other tokens. The Home Assistant flag selects camera
ownership only. Revoking a token closes its sessions. Tokens created through
those sessions remain valid until individually revoked.

For Matter cameras, `streams.node_id` is a decimal string from `"1"` through
`"18446744073709551615"`. Send digits without a sign or leading zeros. Keep
the string intact when editing a camera, since JavaScript numbers lose
precision for large IDs. Stored records still use unsigned integers.

The authenticated identity supplies the actor for registry ownership checks.

### Logging

For example, `{"level":"info","overrides":{"worker":"debug"}}` enables debug
output for all workers. Levels are `off`, `error`, `warn`, `info`, `debug` and
`trace`. Each command replaces all overrides for `core`, `supervisor` and
`worker`. Children check for changes every 200 ms. Replacement processes
inherit the setting until the server restarts.

`ca-server serve` writes to stdout. Main keeps its startup filter and stays
outside the API buffer. Supervisor and worker events reach core over a
nonblocking socket and may be dropped under load.
Log entries retain level, target, a safe message or call site, and an optional
camera ID. The supervisor attaches each worker’s assigned camera ID and
uses `ca_worker` for targets outside the known worker modules.
The buffer omits arbitrary fields, formatted user input and third-party
events. It resets when core restarts.

Subscribers receive `camera_added`, `camera_updated` and `camera_removed`
with `data.id`. Fetch the record again to see its new state. A client can
have one reply in flight and a bounded backlog of registry events. If it falls
behind or a write takes longer than five seconds, reconnect, subscribe and
refresh the list. The listener allows 64 WebSocket sessions and separately
limits HTTP requests and pending handshakes to 64 connections. At the session
limit, new upgrades receive HTTP 429 and `/health` remains available.

### Live view

`live/offer` starts a WebRTC session that plays the main stream of a camera.
Send the browser's SDP offer with a video section that receives. The reply
carries the `session_id`. The rest arrives as events on the same connection,
without `subscribe_events`:

```json
{"message_id":"4","command":"live/offer","args":{"camera_id":"<camera id>","sdp":"v=0…","ice_servers":[{"urls":["stun:stun.example:3478"]}]}}
{"message_id":"4","result":{"session_id":"<session id>"}}
{"event":"live_answer","data":{"session_id":"<session id>","sdp":"v=0…"}}
{"event":"live_candidate","data":{"session_id":"<session id>","candidate":"candidate:…","sdp_mid":"0"}}
```

- The answer comes once the camera is connected, which can take seconds. Other
  commands work meanwhile.
- Send the browser's own candidates with `live/candidate` after the reply to the
  offer. An empty `candidate` ends the list, in both directions.
- The server uses the `ice_servers` of the offer for that session only. Without
  them it offers its own addresses alone.
- End the session with `live/close`. No event for it follows the reply.
- A session belongs to the connection that opened it. Another connection gets
  `not_found`. The session ends when its connection closes.

An unknown camera gives `not_found`. A camera that is disabled, or has no stream
the server can play, gives `stream_unavailable`. `limit_reached` means too many
sessions, for this camera or in total, or too many candidates for one session.

A session that ends for another reason sends `live_closed` with a `code` and
`details`. A camera that cannot be reached ends it this way too, for example with
`source_unreachable`. `stream_deleted` means that the camera was removed or disabled.
After `stream_changed` or `worker_crashed`, a new offer can work again.
`video_codec_unsupported` means that the offer lists no codec the camera sends.

## Health and metrics

`GET /health` returns 200 while the core API is responsive. It requires no
credentials and stays available when a camera or the supervisor goes down.

After login, subscribe and call `health/get`. Each item has a stable `key`,
a `state` of `ok`, `warning` or `error`, a human-readable `message` and optional
`numbers`. A `health_changed` event has empty `data`. Fetch the full list again
because changes may be combined. The initial list can be empty until core
finishes its first sample. Core waits two seconds between samples.

- `server.version` gives the build version.
- `process.main`, `process.core`, `process.supervisor`, `process.worker.<connection>`
  and `process.helper.<role>` report PID, uptime and cumulative CPU time in
  seconds, CPU percent (100 per logical CPU), and kernel RSS and PSS in bytes.
  The first CPU percentage averages over the process lifetime. Later samples
  measure the interval since the previous reading. A shared worker appears
  once, under its first active connection ID as in supervisor metrics. Unavailable counters are
  omitted. Main passes core a read-only handle to its own `smaps_rollup`.
- `sandbox.<role>.<layer>` reports each supervisor and worker protection.
  A warning explains why a layer is unavailable or only partially enforced.
  Workers also report `rlimit` when a resource limit is skipped and
  `setpriority` when they cannot lower their scheduling priority.

Scrape `GET /v0/metrics` with `Authorization: Bearer <API token>`, including
through Supervisor ingress. The response contains the supervisor's Prometheus
text exposition plus `ca_process_*` metrics labelled by role. A missing or
invalid token returns 401. A sample without supervisor data returns 503.

The supervisor's `id` and `type` protocol, private metrics and existing media endpoints
remain on private Unix sockets. Core uses that protocol to reconcile registry
state after changes and supervisor restarts.

## Compatibility and generation

Version 1 is the unreleased Preview contract. It requires login immediately
after the greeting. Clients built against the earlier anonymous prototype
must update before connecting.

After release, raise `schema_version` for a change that would break
an older client, including removal or incompatible changes to commands, fields
or events. Adding an optional field leaves it unchanged. Raise
`min_supported_schema_version` only when dropping support for older clients.
A client that needs a newer version should ask the user to update the server.
A client below the minimum needs a client update.

Edit the Rust message types, then run `python3 scripts/public-schema.py`.
Commit the [reference](api-reference.md), [JSON Schema](../crates/ca-public/schema/api.json) and
[TypeScript declarations](../crates/ca-public/schema/api.ts) alongside the
Rust changes. CI and the commit hook run the generator with `--check`.
The bundle names four frame types under `properties`. Each reference describes
one frame, and the bundle itself never travels over the socket.
