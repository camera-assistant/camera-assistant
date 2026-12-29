# Public API version 1

The listener is off by default. Set `--api-listen 127.0.0.1:18557`,
`CA_API_LISTEN` or the top-level TOML field `api_listen` on `ca-server serve`.
It serves plain HTTP and WebSocket. Keep it on a trusted interface.
Core retains a random server ID in `config.json` under `settings.server_id`
when a data directory is configured. Stateless core launches generate a fresh ID.

Until sign-in ships in foundation step 6, clients can only read server information
and check `GET /health`. Health returns 200 while the core loop responds, even if
a camera is down. The router reserves `/media/*` and the web interface on the
same port. These paths return 401 to anonymous clients. Their content comes
with playback and the frontend. There is no identity header or launch flag that
enables privileged commands.

## WebSocket

Connect at `/ws`. The first text frame carries `server_id`, `server_version`,
`schema_version` and `min_supported_schema_version`. Send JSON text frames
of at most 64 KiB, one command per frame.

```json
{"message_id":"7","command":"server/info","args":{}}
```

Each command gets one reply with the same `message_id` and either `result` or
`error_code` and `details`. Use a string of 1 to 128 characters for the ID.
Malformed requests without a usable ID receive an empty ID. The schema defines
the fixed error codes. Clients should branch on the code and treat details as text.

| Command | Arguments | Result |
| --- | --- | --- |
| `server/info` | Empty object | Same information as the greeting |
| `subscribe_events` | Empty object | Empty object, then camera events |
| `cameras/list` | Empty object | Camera records without credentials |
| `cameras/get` | `id` | One camera |
| `cameras/add` | `camera`, optional `credentials` | New camera with assigned ID and owner |
| `cameras/update` | `id` and either a replacement `camera` with optional `credentials`, a `recording` policy, or `clear_credentials: "yes"` | Updated camera on replacement, otherwise an empty object |
| `cameras/remove` | `id` | Empty object |
| `logs/get` | Empty object | Up to 256 recent core log entries, oldest first |

For Matter cameras, `streams.node_id` is a decimal string from `"1"` through
`"18446744073709551615"`. Send digits without a sign or leading zeros. Keep
the string intact when editing a camera, since JavaScript numbers lose
precision for large IDs. Stored records still use unsigned integers.

The authenticated identity supplies the actor for registry ownership checks.
Log entries retain level, target, a safe message or call site, and an optional
camera ID. The buffer omits arbitrary fields, formatted user input and third-party
events. It resets when core restarts.

Subscribers receive `camera_added`, `camera_updated` and `camera_removed`
with `data.id`. Fetch the record again to see its new state. A client can
have one reply in flight and a bounded backlog of registry events. If it falls
behind or a write takes longer than five seconds, reconnect, subscribe and
refresh the list. The listener allows 64 WebSocket sessions and separately
limits HTTP requests and pending handshakes to 64 connections. At the session
limit, new upgrades receive HTTP 429 and `/health` remains available.

The supervisor's `id` and `type` protocol, metrics and existing media endpoints
remain on private Unix sockets. Core uses that protocol to reconcile registry
state after changes and supervisor restarts.

## Compatibility and generation

The schema starts at 1. Raise `schema_version` for a change that would break
an older client, including removal or incompatible changes to commands, fields
or events. Adding an optional field leaves it unchanged. Raise
`min_supported_schema_version` only when dropping support for older clients.
A client that needs a newer version should ask the user to update the server.
A client below the minimum needs a client update.

Edit the Rust message types, then run `python3 scripts/public-schema.py`.
Commit both [JSON Schema](../crates/ca-public/schema/api.json) and
[TypeScript declarations](../crates/ca-public/schema/api.ts) alongside the
Rust changes. CI and the commit hook run the generator with `--check`.
The bundle names four frame types under `properties`. Each reference describes
one frame, and the bundle itself never travels over the socket.
