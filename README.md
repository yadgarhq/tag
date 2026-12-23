# tag

The `tag` module's **logic service**: tag-name normalisation and the
`yadgar.tagapi.v1.TagService` API, no store.

The plan is `plans/the-tag-module.md` in
[`yadgarhq/docs`](https://github.com/yadgarhq/docs). Decisions: D4 (the twin
split), D23 (client-side balancing), D51 (one estate-wide tag vocabulary), D70
(how the protos get here), ADR-1621, ADR-1624, ADR-1643, ADR-1644, ADR-1795,
ADR-1796, ADR-1799.

## It holds no store, and that absence is the design

There is no `sqlx` and no `yadgar-store` in this crate's dependency tree. A logic
service reaches its data only over the `-db` API — which is what makes the twin a
**connection concentrator** rather than merely a boundary. N replicas of this
service with embedded pools would multiply connections against an engine with
hard limits (D4).

`proto-contract-design.md` keeps a per-repo check that the binary has no store
SDK in its dependency tree, for exactly this reason.

## What it adds over `tag-db`

`tag-db` does not normalise; it refuses a name that is not already normalised.
`tag` turns a spelling into a name, and refuses what the plan gives the logic
tier to refuse:

- **Normalisation.** Unicode NFC, then a trim of Unicode white space, then
  lowercase. A name that is empty, has a character outside `[a-z0-9.:-]` (no
  underscore, ADR-1624) or is longer than 64 characters refuses the whole
  request `INVALID_ARGUMENT`, naming it. More than 32 entries, counted before
  duplicates collapse, is `INVALID_ARGUMENT` too.
- **The collapse.** Entries that normalise to one name reach `tag-db` once, in
  first-occurrence order. Each `ResolvedTag.submitted` in the answer is the
  first spelling the caller sent; `tag-db` saw only the name.
- **The key.** A writing `ResolveTags` (`reject_unknown = false`) without an
  idempotency key is `INVALID_ARGUMENT` (ADR-1643). A read-only call may omit
  it (ADR-1795). The key is forwarded as sent; the `<module>:` prefix is the
  writer's to add.
- **`allow_propose` is never set** (ADR-1621): it is deprecated and ignored.
- **`BatchGetTags`** takes 1-500 ids, each a `yadgar:tag:` URN.
  **`ExpandTags`** takes 1-32 names and normalises them as `ResolveTags` does
  (ADR-1799).

Everything else is forwarded. `ListTags`, `PromoteTag`, `AliasTag` and
`RetireTag` reach `tag-db` with their fields unchanged, and every answer and
every refusal comes back unchanged: code and message, reason tokens
(`VERSION_MISMATCH:`, `UNKNOWN_TAG:`) included. There is no admin decision in
`tag`; the gateway decides who is an administrator. When `tag-db` cannot be
reached the call answers `UNAVAILABLE`, the class every tagging module passes on
(ADR-1644). Each call to `tag-db` is bounded by the caller's own deadline, read
with `Deadline::of` (ADR-1019), and by `tagDb.requestTimeoutSeconds`.

## The read cache (S10)

The answers of a read-only `ResolveTags`, `BatchGetTags` and `ExpandTags` are
kept in the shared Valkey through the D19 cache library `yadgar-cache`
(ADR-1799, ADR-1800). The key is the RPC and the normalised names or ids, in
order. The value is `tag-db`'s answer, so each caller still gets its own
spelling back. A writing `ResolveTags`, `ListTags` and the curation RPCs never
use the cache. An answer that holds an unknown name, an unknown id, an empty
`id` or an empty expansion is not cached: a new row can make it known, and a
new row bumps nothing.

Every entry is written at the vocabulary epoch, a random token in Valkey
(ADR-1811). After each `PromoteTag`, `AliasTag` or `RetireTag` that `tag-db`
answers OK, `tag` replaces the token and waits for the reply before it
answers. Every replica reads the token from Valkey, so the next read on any
replica goes to `tag-db`. If the bump fails, the caller still gets OK,
`yadgar_tag_cache_epoch_bump_failures_total` rises, and `cache.ttlSeconds`
bounds how long a stale answer lives.

The cache fails open: an unreachable Valkey is a read of `tag-db`, never an
error and never a refused boot. The chart ships it off (`cache.enabled:
false`) until the parent wires the hop. Metrics are the library's
`yadgar_tag_cache_*`.

## Client-side balancing, and the part that gets forgotten

gRPC holds **one** long-lived HTTP/2 connection. A normal Service balances at
connection time, so a client would open one connection, get one pod, and send
everything there for the life of the process — the other replicas idle while
looking healthy, and D68's autoscaler responding to the latency by adding more
pods that also receive nothing.

So `tag-db`'s Service is **headless**: DNS returns every pod address and this
service balances across them itself.

**Re-resolution is the half that must not be forgotten**, and it is wired up: a
background task re-resolves every 5s and applies the difference to the channel's
endpoint set. Resolving once at startup would pin the client to whichever pods
existed then — new replicas getting no traffic, and a rolling update leaving it
talking to addresses that no longer exist.

Two things the loop deliberately does not do:

- **It never acts on an empty resolution.** A headless Service briefly returns
  nothing during some rollouts, and removing every endpoint on that basis is a
  self-inflicted outage from a transient DNS answer.
- **It never tears down a working channel because DNS failed.** A blip is not a
  reason to stop using endpoints that currently work.

**The balancing itself is no longer in this repository.** It began here as
`src/balance.rs`; the gateway needed the identical logic, and anything every
service needs is implemented once — so it lives in the
[`yadgar-dial`](https://github.com/yadgarhq/dial) crate, pinned by revision in
`Cargo.toml`. What remains here is `src/upstream.rs`: this service's decision
about which transport to reach `tag-db` over, handed to `yadgar_dial::connect`
or `yadgar_dial::connect_tls`.

## It does not wait for `tag-db` to be ready

Deliberately — and this heading was **false until `yadgar-dial` v0.2.0**, which
is worth writing down rather than quietly correcting. The twin gates its own boot
— probe, migrate, then listen (D69) — so a `-db` that is not ready has no
endpoint behind the headless Service; `yadgar_dial::connect` returned
`BalanceError::Dns` for that — CoreDNS answers NXDOMAIN for a headless Service
with no ready endpoint, and the resolver's error was propagated before the
empty-answer branch was ever reached — and `main` propagated it with `?`. This service therefore
DID wait for `tag-db`, by exiting. ADR-0532 made the boot dial lazy: the name is
seeded into the balancer and dialled until an address answers, so `connect`
returns a channel and the failure moves to the request.

Blocking this service's startup on the twin would turn one module's slow
migration into a cascading outage, and under D68 a pod stuck in startup is one
the autoscaler cannot help. A request that cannot reach the store fails with
`UNAVAILABLE`, which is recoverable; refusing to start is not.

That last sentence is a CONTRACT rather than a description, and `forwarded` in
`src/service.rs` is where it is kept: every `tag-db` status reaches the caller as
itself, code and message, so `UNAVAILABLE` stays `UNAVAILABLE` and
`DEADLINE_EXCEEDED` stays `DEADLINE_EXCEEDED`.

**What the contract costs now that it is real, said plainly.** The readiness
probe is a `tcpSocket` on the gRPC port, so this pod is Ready as soon as it is
listening — and with `tag-db` absent it is Ready and answers `UNAVAILABLE` to
every RPC it serves, because this service is a facade over its twin and holds no
state of its own. The probe is deliberately not changed to gate on the upstream,
and the reason is D69's own scope rather than a preference: D69's boot-failure
rule is about a capability of an engine the module OWNS, which is why the
sequence it names is probe, migrate, then listen and why `tag-db` is where that
sequence lives. This service owns no engine and has nothing to migrate, so the
only thing it could gate on is an RPC asking `tag-db` whether `tag-db` is up —
inference by proxy, which D69's first rule refuses by name. The discriminator
that generalises is whether a restart could change the outcome: a permanent gap
(an unusable CA bundle, a missing client certificate, a host that is not a URI
authority) still fails boot, and a transient absence dials lazily.

`yadgar-dial`'s re-resolution loop logs at ERROR on every tick while a host has
NEVER resolved, distinctly from the warning a blip gets. `dial` also publishes
the state as the gauge `yadgar_dial::UPSTREAM_NEVER_RESOLVED`
(`yadgar_dial_upstream_never_resolved`), keyed by upstream. This chart ships no
`PrometheusRule` on it yet, so the signal is scrapeable but not yet alerted on.

## SIGTERM, not SIGINT

Kubernetes ends a pod by sending **SIGTERM**, then waits out
`terminationGracePeriodSeconds` before SIGKILL. It never sends SIGINT. So
`yadgar_lifecycle::shutdown` listens for both, and it installs the handlers when
it is CALLED rather than when the future is first polled — a signal arriving in that
window would otherwise take SIGTERM's default disposition and kill the process
mid-request.

D23 sets the blast radius. Each caller holds ONE long-lived HTTP/2 connection, so
what a skipped drain loses is not a slice of traffic but everything that
connection was carrying.

**The drain is bounded now, because something other than a signal can start
one.** `rotate` ends the serve itself, and nothing outside the process bounds a
drain the process began: `terminationGracePeriodSeconds` never runs for a
self-exit, and tokio keeps its signal handler installed after the rotation arm
wins the `select!`, so a later SIGTERM is swallowed and only SIGKILL is left.
`yadgar_lifecycle::DRAIN_BUDGET` is 25s against the default 30s grace period; on
expiry the process logs an error and ends anyway. Its clock starts when shutdown
is REQUESTED, and the crate's `tests/drain.rs` is the regression that keeps a
budget measuring the server's whole life from coming back.

## A renewed certificate arrives by restart, not by reload

The certificate this service presents is read ONCE, when the listener is built,
and the client certificate it presents to `tag-db` is read ONCE, inside the
dial. `tonic 0.14` cannot swap a running server's TLS configuration, and nothing
re-reads a dialled channel's identity. cert-manager renews 30 days before expiry
and kubelet refreshes the mounted files — the chart mounts those Secrets as
DIRECTORIES rather than with `subPath` precisely so it does — but nothing would
make the process read them again (ADR-0523).

So `rotate` hashes the files `main` opened, one digest per file, as each is read:
the serving certificate, its key, the CA bundle `tag-db` is verified against, and
the client certificate and key this service presents to `tag-db` (ADR-0516).
When one of them changes it logs which file, and the old and new leaf
fingerprint, waits out this pod's splay, drains, and returns. **A rotated
certificate is not an error, so the process exits 0.**

**The client certificate is the member of that set with the worst failure.**
ADR-0516 records that an expired CLIENT leaf STOPS a hop rather than weakening
it, so this service would keep serving and stop being able to reach its own
store. Both files are mounted as a directory and both are watched, in the same
change that mounted them.

**A hash, never a modification time.** Kubelet rotates a mounted Secret by
renaming a new `..data` symlink over the old one, so every path resolves to a new
inode with a fresh mtime on every resync, changed or not. An mtime check would
restart both replicas for nothing. `yadgar-lifecycle`'s `tests/rotation.rs`
performs that exact swap, including the case where the new generation holds
identical bytes.

**The splay is the only thing separating the replicas.** They see the refreshed
file inside the same kubelet sync window, and a PodDisruptionBudget constrains
eviction — it does not govern a process that exits on its own.

**And if the watcher dies you get the old behaviour, never worse.** An unreadable
file is not a changed one, and an empty watch set means no watch — which, unlike
`iam`, is exactly what a cleartext deployment of this service has.
`yadgar_tls_certificate_not_after_seconds` is the half that makes the failure
loud: one series per certificate this process loaded, told apart by a `kind`
label carrying `serving` or `client`.

**The watcher itself is `yadgar-lifecycle`'s now**, pinned by tag per ADR-0526.
`src/rotate.rs` was a near-byte-identical copy of `iam/src/rotate.rs`, with
`gateway` carrying a third, which is the state ADR-0523 asked to be ended before
it existed. What is left in this repository is `rotate::watch_set` — the one
expression naming what a `tag` reads at boot — and the two `Material`
implementations that say which files its listener and its upstream each read.

**That function is the point of the lift, not the de-duplication.** The set used
to be two builder calls in `main.rs`, and no test here spawned the binary then: either
could be deleted and every test still passed. `main.rs` calls `watch_set` now and
`tests/assembly.rs` calls the same function, so that edit turns a test red.

## The D51 contract helper: `yadgar-tag-contract`

D51 says a module that tags a record calls `tag` on its write path, and that a module without the contract test does not ship. `contract/` is the shared half of that test: the package `yadgar-tag-contract`, a second member of this repository's workspace (tag S7). A tagging module takes it as a dev-dependency, pinned at a release tag of this repository (ADR-0526):

```toml
[dev-dependencies]
yadgar-tag-contract = { git = "https://github.com/yadgarhq/tag.git", tag = "v<release>" }
```

It holds two things:

- `Stub`, an in-process `TagService` on loopback. It runs this crate's real `Tag` handler, normalisation included, over a small in-memory `tag-db`. The reserved seed answers with tag-db's own UUIDv5 ids (`seed::RESERVED`), and each new PROPOSED name gets a fresh `yadgar:tag:<uuidv7>`.
  - `ResolveTags` does exact match or propose.
  - `BatchGetTags` answers the rows the stub holds (name, status, `is_prefix`, `is_reserved`), in request order and once per id. An id that no row has is listed in `unknown_ids`, not refused. The other RPCs answer `UNIMPLEMENTED`.
  - `calls()` logs every RPC, with its request and its answer, in arrival order. `resolve_calls()` and `batch_get_calls()` filter the log.
  - `fail(rpc, code, message, Times::Next | Times::Always)` makes an RPC answer a chosen status, and `heal(rpc)` removes the fault. A faulted call reaches neither `Tag` nor the store, and the log records it with that status (ADR-1804).
- `assert_unknown_tag_proposed(module, write, read_back)`, and `check_unknown_tag_proposed`, which returns the failure instead of panicking. The helper gives `write` the stub's endpoint and a fresh unknown tag. Then it asserts four things: a writing `ResolveTags` call (`reject_unknown = false`) received that tag, the key starts with `<module>:` (ADR-1643), the write's response carries the tag as PROPOSED with the id the stub answered, and `read_back` returns exactly the answered ids and no submitted string (ADR-1796). When `tag` refused the call that carried the tag, the failure shows the refusal's code and message.

The boundary is the wire, not Rust types. A module dials `Stub::endpoint()` with its own generated client. `Resolved::from_message` reads its own generated `ResolvedTag` through the wire encoding.

`Cargo.toml` lists both packages in `default-members`, so a plain `cargo test` or `cargo clippy` at the root covers `contract/` as well.

## Installing

Install tag from the published OCI chart: `helm install tag oci://ghcr.io/yadgarhq/charts/tag --version <version>`. The release pins that chart to the image digest.

A checkout of `chart/` renders `image.tag: latest`, a moving tag. Use a checkout for development only.

## Local development

```bash
make proto     # refresh the vendored protos from PROTO_VERSION (D70)
cargo test     # the rules, over a fake tag-db; they need no engine
```

`protoc` must be on `PATH` — types are generated, never hand-written (D16).

## Configuration

| variable                                                                            | required? — and what the chart renders                                                                  |                                                                                                                                                                                                                                                                                                   |
| ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TAG_DB_HOST` / `TAG_DB_PORT`                                                       | required — from `tagDb.host` / `tagDb.port`                                                             | the twin's headless Service                                                                                                                                                                                                                                                                       |
| `LISTEN`                                                                            | required — `0.0.0.0:50052`, matching the chart's `containerPort`                                        | the gRPC address this service binds                                                                                                                                                                                                                                                               |
| `METRICS_LISTEN`                                                                    | required — `0.0.0.0:9090`                                                                               | the Prometheus endpoint (D67)                                                                                                                                                                                                                                                                     |
| `LISTEN_MAX_CONCURRENT_STREAMS`                                                     | required, no default — from `server.limits.maxConcurrentStreams`                                        | HTTP/2 streams per connection (ADR-1006); 1..=10000                                                                                                                                                                                                                                               |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                                                    | required, no default — from `server.limits.keepaliveIntervalSeconds`                                    | idle-connection PING interval, seconds (ADR-1006); 1..=3600                                                                                                                                                                                                                                       |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                                                     | required, no default — from `server.limits.keepaliveTimeoutSeconds`                                     | PING timeout, seconds (ADR-1006); 1..=600 and below the interval                                                                                                                                                                                                                                  |
| `LISTEN_MAX_HEADER_LIST_BYTES`                                                      | required, no default — from `server.limits.maxHeaderListBytes`                                          | largest HTTP/2 header list, bytes (ADR-1006); 1024..=1048576                                                                                                                                                                                                                                      |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                                                    | required, no default — from `server.limits.maxConnectionAgeSeconds`                                     | how long a connection lives before the server sends GOAWAY, in seconds (ADR-1006); 1..=86400. Read by `yadgar-lifecycle` from v0.4.0 on; older releases ignore it                                                                                                                                 |
| `RUST_LOG`                                                                          | the binary falls back to `info` (an argued ADR-0569 exception)                                          | a DEFAULT, not `from_default_env`'s silence                                                                                                                                                                                                                                                       |
| `LISTEN_TLS_ENABLED`                                                                | required, no default (ADR-0845) — from `tls.enabled`                                                    | exactly `1` (TLS) or `0` (cleartext); absent or anything else refuses to boot                                                                                                                                                                                                                     |
| `LISTEN_TLS_CERT_FILE`                                                              | unset                                                                                                   | PEM certificate this service PRESENTS                                                                                                                                                                                                                                                             |
| `LISTEN_TLS_KEY_FILE`                                                               | unset                                                                                                   | its private key                                                                                                                                                                                                                                                                                   |
| `LISTEN_TLS_CLIENT_AUTH`                                                            | required, no default (ADR-0854) — from `tls.clientAuth`                                                 | exactly `off`, `optional` or `required`: whether a CALLER's certificate is verified. Absent or anything else refuses to boot; `optional`/`required` with `LISTEN_TLS_ENABLED=0` refuses too                                                                                                       |
| `LISTEN_TLS_CLIENT_CA_FILE`                                                         | required by `optional`/`required` — from `tls.clientCaSecret`                                           | PEM bundle a caller's certificate is VERIFIED against; read at boot and watched (ADR-0523). Ignored, with a warning, under `off`                                                                                                                                                                  |
| `TAG_DB_TLS_ENABLED`                                                                | required, no default (ADR-0845) — from `tagDb.tls.enabled`                                              | exactly `1` (TLS) or `0` (cleartext); absent or anything else refuses to boot                                                                                                                                                                                                                     |
| `TAG_DB_TLS_CA_FILE`                                                                | unset                                                                                                   | PEM bundle `tag-db` is VERIFIED against                                                                                                                                                                                                                                                           |
| `TAG_DB_TLS_DOMAIN`                                                                 | unset                                                                                                   | only when the certificate names something else                                                                                                                                                                                                                                                    |
| `TAG_DB_TLS_CLIENT_CERT_FILE`                                                       | unset                                                                                                   | the certificate this service PRESENTS to `tag-db` — mutual TLS (ADR-0516)                                                                                                                                                                                                                         |
| `TAG_DB_TLS_CLIENT_KEY_FILE`                                                        | unset                                                                                                   | its private key. Both or neither: half an identity is refused at boot                                                                                                                                                                                                                             |
| `TAG_CACHE_ENABLED`                                                                 | required, no compiled-in default — from `cache.enabled`                                                 | exactly `1` or `0`: the read cache (S10). `0` reads no `YADGAR_VALKEY_*` or `VALKEY_TLS_*` variable                                                                                                                                                                                               |
| `TAG_CACHE_TTL_SECONDS` / `TAG_CACHE_MAX_ENTRY_BYTES` / `TAG_CACHE_TIMEOUT_MS`      | required, also with the cache off — from `cache.ttlSeconds` / `cache.maxEntryBytes` / `cache.timeoutMs` | entry lifetime 1..=2592000 s; largest cached answer 64..=1048576 bytes; bound on one cache call 1..=1000 ms                                                                                                                                                                                       |
| `YADGAR_VALKEY_ADDR`                                                                | required with the cache on — from `valkey.addr`                                                         | `host:port` of the shared Valkey; over TLS the host is dialled on 6380                                                                                                                                                                                                                            |
| `YADGAR_VALKEY_PASSWORD_FILE`                                                       | from `valkey.passwordSecret`                                                                            | the Valkey password, as a file; read at boot and watched (ADR-0523)                                                                                                                                                                                                                               |
| `VALKEY_TLS_ENABLED`                                                                | required with the cache on, no default (ADR-0845) — from `valkey.tls.enabled`                           | exactly `1` or `0`                                                                                                                                                                                                                                                                                |
| `VALKEY_TLS_CA_FILE` / `VALKEY_TLS_CLIENT_CERT_FILE` / `VALKEY_TLS_CLIENT_KEY_FILE` | from `valkey.tls.caSecret` / `valkey.tls.clientCertSecret`                                              | the CA Valkey is verified against and the leaf this service presents; read at boot and watched (ADR-0523)                                                                                                                                                                                         |
| `TLS_ROTATION_POLL_SECS` / `TLS_ROTATION_SPLAY_MAX_SECS`                            | deleted (step 2b)                                                                                       | no longer an environment variable. This binary reads the rotation schedule from `yadgarhq/config`'s `shared.yaml` (`tlsRotation.pollSeconds` / `splayMaxSeconds`), mounted at `/etc/yadgar/config/shared/shared.yaml`. No compiled-in default: an absent or empty knob refuses to boot (ADR-0569) |

**Three directions, and the prefix says which.** `LISTEN_TLS_*` configures the
listener — `LISTEN` is already the variable naming the address it binds.
`TAG_DB_TLS_*` configures the dial, and a dial is named for the upstream it
reaches. Within the dial, `TAG_DB_TLS_CA_FILE` is how this service VERIFIES
`tag-db` and `TAG_DB_TLS_CLIENT_*` is what it PRESENTS to `tag-db` — the same
word, opposite directions. The rule holds across every service: `iam` reads
`LISTEN_TLS_*` and `IAM_DB_TLS_*`.

Both enable flags are **required, with no default** (ADR-0845): each is exactly
`1` (TLS) or `0` (cleartext), and anything else refuses the boot — a permissive
parse is how a setting meant to be off ends up on, and how a revert lever stops
moving. A flag that is on with a file that is missing,
unreadable or unusable **refuses the boot naming the file**. It never falls back
to cleartext.

`RUST_LOG` is listed because the default is this binary's own, not the library's:
`EnvFilter::from_default_env()` with `RUST_LOG` unset enables NOTHING, and a
service nobody can observe is one D67 cannot measure either.

## Releases

The first release, `v0.1.0`, is cut by the release App from the first merge
that carries a readable Changelog (yaadgaar 1105). Every later version is derived
from the Changelog of each merge.
