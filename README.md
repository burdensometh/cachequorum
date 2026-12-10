# CacheQuorum

CacheQuorum is a loopback service for reading immutable build artifacts from a cache backed by three independent mirrors. Mirrors hold real artifact files and publish a generation for each key. The cache groups source responses by generation, size and SHA-256, verifies a matching body before installing it, and keeps the latest verified copy available within an explicit age policy. Readers can keep HTTP/1.1 connections open while operators change the policy and mirrors publish.

When one batch release gives different keys byte-identical bodies (possibly under different generations), concurrent refreshes coalesce on the body identity `(size, SHA-256)`: the complete verified body is transferred from the mirrors only once and promoted into the content-addressed object pool. Each key still runs its own mirror ballot for its own generation and wins its own quorum of source tickets before joining, and each key installs its own verification receipt (its generation, source list and verified timestamp). The shared transfer is run by a hub-owned state machine whose candidate sources are the union of all participants' valid tickets, with failover between them; it is not bound to any one key's request context or wait budget, so the initiating request disconnecting or one key's wait expiring only detaches that key while other ticket-holding keys complete. A key that never wins a quorum cannot join the share and cannot read success through a body another key transferred. `GET /ops/status` exposes active `refresh.shares`, and the `share-join` / `share-complete` events record participation and the single shared transfer.

## Running the lab

Use Go 1.23 or newer and the standard library. The demonstration needs Linux and Python 3.9 or newer.

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/cachequorum ./cmd/cachequorum
python3 -B scripts/smoke.py --binary /tmp/cachequorum
```

`python3 -B scripts/share_check.py --binary /tmp/cachequorum` exercises the cross-key sharing rules end to end: one transfer for identical bodies across keys with different generations, failover from a truncating candidate, survival of the initiator's detachment, and denial of a key without a quorum ticket.

The demo starts three mirror processes and one cache process with separately assigned loopback ports. It writes reproducible binary contents, checks hashes, changes profiles and policy, and keeps two readers connected during recovery. It prints original connection and process identities, mirror requests and bytes, physical file count, and Linux process I/O.

For a manual run, give each process a private writable directory and use the same network namespace.

```sh
/tmp/cachequorum mirror --name ash --root ./local/ash --listen 127.0.0.1:9201
/tmp/cachequorum mirror --name birch --root ./local/birch --listen 127.0.0.1:9202
/tmp/cachequorum mirror --name cedar --root ./local/cedar --listen 127.0.0.1:9203
/tmp/cachequorum cache --root ./local/cache --listen 127.0.0.1:9300 \
  --source ash=http://127.0.0.1:9201 \
  --source birch=http://127.0.0.1:9202 \
  --source cedar=http://127.0.0.1:9203
```

Use `--ready-file` to discover an assigned port. Pass that receipt or an address to `cachequorum ctl --at http://127.0.0.1:9300 status`. Numeric loopback interfaces are trusted. Mirror profiles are transient. Published mirror content, cache receipts and the active policy survive process restart.

## Reading and publishing

| Method and path | Result |
| --- | --- |
| Mirror `PUT /control/artifacts/{key}/{generation}` | Install the exact bytes. Send `Content-Length` and `X-Cq-SHA256`. Repeated identical publication is idempotent. Lower or contradictory generations conflict. |
| Mirror `GET /control/inventory` | Page through on-disk current metadata using `after` and `limit`. |
| Mirror `PUT /control/profile` | Compare and swap a profile using `if_revision` and `profile`. Modes are `ready`, `offline` and `truncate`. Set `header_delay_ms`, `body_delay_ms`, `chunk_delay_ms` or `cut_bytes` as needed. |
| Cache `GET /v1/artifacts/{key}` | Deliver a body under the read policy. Supports HEAD, If-Match, If-None-Match, and a single byte range with strong If-Range. |
| Cache `GET /v1/catalog` | List cached keys with `after`, `prefix` and `limit`. |
| Cache `GET /v1/catalog/{key}` | List retained receipts in descending generation order with `before` and `limit`. |

A key is one to 112 lowercase ASCII letters or digits, with dot, dash and underscore allowed after the first character. Generation numbers are positive integers, the body may be empty, and mirror uploads are limited to 64 MiB.

Use `mode=available` (the default), `mode=fresh`, or `mode=cached`. A fresh hit uses its existing verification. Available mode can serve an eligible stale copy while refresh runs. Fresh mode can wait for a refresh. Cached mode looks on disk and avoids upstream requests. Readers can tighten policy with `max_age_ms`, require a minimum generation with `min_generation`, and bound a foreground wait with `wait_ms`. Strict unavailability is 503, confirmed absence or a local-only miss is 404, and a full admission or stream queue is 429. Conditional and range processing apply after choosing an eligible version.

Read headers include `X-Cq-Generation`, `X-Cq-SHA256`, `X-Cq-Sources`, `X-Cq-Age-Ms`, `X-Cq-Verified` and `X-Cq-Freshness`. Age is measured since the last successful verification. `X-Cq-Policy` identifies the read policy and `X-Cq-Verified-Policy` the verification policy. `X-Cq-Connection` and `X-Cq-Pid` let independent clients verify continuity. A policy change governs subsequent refresh admission. A queued or running refresh uses the revision captured when the job was accepted. Prefix rules choose the longest matching prefix.

## Operator endpoints

| Path | Behavior |
| --- | --- |
| `GET /ops/status` | PID, uptime, connections, refresh work, cache usage and last sweep. |
| `GET /ops/io` | Real Linux process I/O, CPU ticks, descriptors and resident memory. |
| `GET /ops/metrics` | Counters and latency bins for origin traffic, admissions, reads, refreshes and disk. |
| `GET /ops/events` | Filtered cursor pages of events. Use `wait_ms` for a bounded long poll. |
| `GET /ops/window` | Counts and actual transfer bytes over an event cursor interval. Reports lost events and remaining work. |
| `GET /ops/dependencies` | Contact and identify the three mirror control processes. |
| `GET /ops/origins` | Compare mirror inventories to the cache without refreshing. Follow `next` after a complete page. A partial result leaves the shared cursor unchanged. |
| `GET /ops/decision/{key}` | Preview read eligibility and refresh admission without contacting mirrors. |
| `GET /ops/backoffs` | Show which keys are temporarily waiting before another attempt. |
| `PATCH /ops/policy` | Apply `if_revision`, `patch`, optional `rules` and `note` as a compare-and-swap. |
| `GET /ops/policy/history` | List retained policy revisions. `POST /ops/policy/rollback` restores settings from `from_revision` as a new revision subject to `if_revision`. |
| `POST /ops/refresh/{key}` | Refresh one key. `wait_ms` optionally waits for the operational result. `force=true` bypasses a failed-key retry delay and still shares an active job. |
| `POST /ops/warm` | Refresh a batch of explicit `keys` through the same queue. |
| `POST /ops/revalidate` | Preview or admit one page of known keys by age, prefix and lookahead. Use the preview revision as `if_revision` for execution. |
| `GET /ops/inspect/{key}` | Borrow and independently hash the body, optionally using a retained `generation`. |
| `POST /ops/scrub` | Hash cached bodies within byte and time budgets and report missing or corrupt files. |
| `POST /ops/sweep` | Preview or reclaim retired objects using `keep`, `min_age_ms`, `limit`, `prefix` and `dry_run`. |

Staged bodies, content-addressed objects and current receipts have separate disk paths. A replacement preserves the previous receipt as history. Each response borrows an open file for its selected generation. Sweep removes an unreferenced body after its retained versions and active read leases are gone. An event cursor gap signals overwritten events. The application counters describe attempts and transfers. Procfs measures process operations, including data served from the page cache.
