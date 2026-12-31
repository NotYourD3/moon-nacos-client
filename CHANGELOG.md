# Changelog

All notable changes to this project are documented here. Versions follow the
`0.y.z` scheme used on mooncakes.io; `0.1.3` was the December 2026 maintenance
release, and `0.2.0` adds persistent instances, service catalogue queries and the
reconnect/auth fixes listed below.

## 0.2.0 — 2026-12-31

Persistent instances (`ephemeral = false`) now work end to end.

### Added

- `Instance::with_ephemeral(instance, false)` registers through Nacos'
  `PersistentInstanceRequest` instead of `InstanceRequest`. The server stores the
  instance in its persistent store, keyed by `ip:port`, independently of the gRPC
  connection: it survives client disconnects and Nacos restarts, needs no client
  heartbeat, and `deregister_instance` uses the persistent path so removal actually
  works. The server health-checks it by TCP against the advertised port when health
  checks are enabled.
- `cmd/persistent` — `serve` (register + TCP listener), `register`, `query`,
  `deregister` modes for auditing a persistent instance in separate processes.
- `scripts/e2e_persistent.sh` — starts Nacos, registers through `serve`, checks an
  independent query sees `ephemeral=false healthy=true`, kills the provider, waits
  past the ephemeral heartbeat window, restarts Nacos, and finally deregisters.
- `NamingClient::list_services(group_name, page_no, page_size)` — one page of service
  names in a group plus the group's `total_count` (`ServiceList`). `group_name == ""`
  means `DEFAULT_GROUP`; `page_no` is 1-based. Stateless query, not replayed.
- `NamingClient::get_service_detail(key)` — the server's `clusters` label and every
  instance (healthy or not) as `ServiceDetail`, with `instance_count()` /
  `healthy_count()` helpers. A service with nothing registered returns zero instances.
- `cmd/catalog` — self-checking example for listing, paging and detail against a live
  Nacos (prints `RESULT: PASS`); unit tests grew from 162 to 179.
- `cmd/flap` + `scripts/e2e_flap.sh` — restart-under-traffic audit: a client keeps a
  registration, a config listener and a request loop alive across three Nacos restarts;
  the script verifies via HTTP that the instance is back in the server registry each time.
- `cmd/auth_refresh` + `scripts/e2e_auth.sh` — token-refresh audit: an auth-enabled Nacos
  with a 15 second token TTL; the client keeps reading config and querying naming for
  40 seconds and a config change published after the first expiry must arrive as a
  callback. Also documents the Nacos 2.4 embedded-auth setup needed for the audit
  (`/v1/auth/users/admin` for the first admin, `nacos.core.auth.caching.enabled=false`
  so the empty user cache does not reject valid accounts).

### Changed

- `NamingRegistry::replayable_registrations()` (internal) returns only ephemeral
  registrations: persistent instances are recorded for counting and deregistration
  but never replayed after a reconnect, matching the Java client's redo service.
  Replaying one would resurrect an instance removed while this client was offline.
- `NacosClient`/`Instance` docs and README no longer list persistent instances as
  unsupported. `moon test` now counts 179 tests.
- CI matrix is Ubuntu + Windows: the hosted macOS arm64 pool repeatedly failed to
  acquire a runner, and `setup-moonbit` does not support the Intel macOS image.

### Fixed

- Transport: when a link is lost or replaced, its pump task and channel are now closed
  instead of being left parked on a blocking read, and every reconnect candidate logs in
  against the address it is about to dial (with a bounded login timeout). Heartbeats and
  control requests refresh the access token and treat a non-success `ResponseMeta` as a
  dead link.
- JSON encoding: `json_escape` escapes every C0 control character, so metadata values
  cannot produce invalid JSON.
- Config and naming services no longer advance their synced generation when a request
  completed on a link that had already been replaced; a 250 ms reconciler replays
  registrations/listeners again if a reconnect raced with an API call. Failed
  `add_listener` calls roll back the callback, `Absent` config reads clear stale snapshot
  entries, and callbacks are restored/replayed safely.
- Windows: `internal/transport/win_link.c` carries `#pragma comment(lib, "ws2_32.lib")`
  so test binaries that reference `close_fd` (from `moonbitlang/async` 0.22.5) link
  without `LNK2019: __imp_closesocket`.
- Token refresh now logs in against the link's actual server address, which matters
  after a `ConnectResetRequest` redirect; previously it used the configured list entry.
- `subscribe` / `register_instance` force the sync marker stale when a reconnect raced
  with an in-flight call, so a concurrent replay cannot leave the new listener or
  registration unsent while `is_synced()` reports true. `add_listener` only rolls back a
  subscription it created, and deregister/unsubscribe retry on the replacement link to
  clear state replayed during the race.
- `save_snapshot` prunes snapshot files whose entries are no longer in memory, so a
  deleted config cannot be resurrected by `load_snapshot`; unrelated JSON files in the
  directory are left untouched.
- Naming now defaults to the server's `public` namespace when no namespace is
  configured. Nacos spells the default namespace as `public` for naming and `""` for
  config; sending `""` in naming requests registered services in a namespace invisible
  to the console, the HTTP API and other Nacos clients.

## 0.1.5 — 2026-12-27

Adds callback-style config listeners.

### Added

- `ConfigClient::add_listener(key, listener)` / `remove_listener(key)` / `listener_count()`
  and the `ConfigListener = (ConfigKey, ConfigValue?) -> Unit` type. The listener is called
  with the value re-read after the change; `None` means the config was deleted. The current
  value is delivered once immediately when it exists. One callback per key (adding again
  replaces it); `remove_listener` also unsubscribes the key.
- `NacosClient::connect` now starts a config dispatcher task that owns the push stream: it
  feeds `next_change` and invokes callbacks, so both styles work on the same client and
  callbacks survive a reconnect (the subscription is restored like any other).
- Whitebox tests for the callback registry; `cmd/listener` example; `cmd/listener_watch`
  plus `scripts/e2e_listener.sh` for the external-edit + server-restart audit.

### Changed

- `ConfigClient::next_change` now reads from the dispatcher's queue instead of the raw push
  stream; semantics are unchanged (timeout → `None`, closed → `NacosError::Closed`).
- `NacosClient::close` also wakes a `next_change` waiter immediately.
- Docs and test count updated (158 tests).

## 0.1.4 — 2026-12-27

Patch release with no API changes: includes the `moonc 1.0.0-rc3` warning fix
(`Connection` is declared as a plain opaque `struct`, E0102) so the published
package is clean under `moon check --deny-warn`, and ships the real `cmd/main`
quick-start example and the refreshed README.

## 0.1.3 — 2026-12-27

Fixes the failure found in the November review and hardens the reconnect path.

### Fixed

- **Registrations and subscriptions are restored on reconnect itself**, not on the
  next API call. A process that registers a service and then only serves traffic
  used to stay unregistered after a server restart, so an independent client could
  not discover it until someone manually replayed. The transport now publishes a
  generation event for every installed link; `NacosClient::connect` starts a
  recovery task that replays `naming.replay_all()` and `config.resubscribe_all()`
  immediately and retries until both succeed. The lazy `restore` checks remain as
  a backstop. Regression test: `scripts/e2e_recovery.sh` (two processes + a Nacos
  restart), also available as the manual `Recovery E2E` workflow.
- **`close()` wakes blocked push readers.** The push queues are closed, so a
  `next_push` / `next_naming_push` parked on them raises `NacosError::Closed`
  immediately instead of waiting out its timeout. (The socket read pump itself
  still cannot be unblocked early — a `moonbitlang/async` limitation, see
  `docs/DESIGN.md` §9.1.)
- **Naming views clear when a service shrinks to zero.** On an empty push the
  client re-queries the server to disambiguate "not loaded yet" from "really
  empty"; a confirmed empty result clears the cached view. The same applies to
  the list returned by a re-subscribe after a reconnect.
- **Access tokens renew before expiry.** `token_ttl_seconds` was parsed but never
  used; the client checked the token only on connect/reconnect. Requests now check
  the TTL and re-login before presenting an expired token.

### Added

- `NacosClient::replay_failures()` and `NacosClient::last_replay_error()` expose
  replay failures that transport-level health checks cannot see.
- `Connection::next_generation()`: wait for the next installed link.
- `cmd/recovery_provider` / `cmd/recovery_observer`, `scripts/e2e_recovery.sh`,
  and `.github/workflows/recovery-e2e.yml`.
- README: installation, testing layers and the published package link.

### Changed

- Verified with `moonc v1.0.0-rc3` and `moon check --deny-warn`: an opaque public struct
  with only private fields (`Connection`) now uses the plain `struct` form required by
  compiler warning E0102. CI runs on Linux, macOS and Windows with the latest toolchain.
- README / DESIGN status and test count brought in line with the code (154 tests).
- `Instance::with_ephemeral` and docs now state explicitly that persistent
  instances are not supported end to end yet.

## 0.1.2 — 2026-11-29

- Published package with config centre and service discovery over a single gRPC
  long connection; 149 tests, examples under `cmd/`.

## 0.1.0 / 0.1.1

- Initial releases; superseded by 0.1.2.
