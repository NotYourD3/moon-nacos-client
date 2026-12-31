# moon-nacos-client

[![MoonBit](https://img.shields.io/badge/MoonBit-1.0.0--rc3-6f4cff)](https://www.moonbitlang.com/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![MoonBit CI](https://github.com/NotYourD3/moon-nacos-client/actions/workflows/check.yml/badge.svg)](https://github.com/NotYourD3/moon-nacos-client/actions/workflows/check.yml)

A **MoonBit client SDK for [Nacos](https://nacos.io)** — lets a MoonBit service use an
existing Nacos deployment for dynamic configuration and service discovery. It speaks the
official Nacos 2.x gRPC protocol over a long-lived connection; it is not another registry.

Published as **`NotYourD3/moon-nacos-client@0.2.0`** on [mooncakes.io](https://mooncakes.io/docs/NotYourD3/moon-nacos-client).

## Installation

Add it to an existing MoonBit module:

```bash
moon add NotYourD3/moon-nacos-client
```

The package targets the **native** backend (`preferred_target = "native"`) and needs
`moonc >= 1.0.0-rc3` (CI installs the latest toolchain; the tree is verified with moon
`0.1.20261218`). Its only dependencies are `moonbitlang/async` (sockets, structured
concurrency) and `moonbitstack/moonrpc` (HTTP/2 framing).

To build from source instead:

```bash
git clone https://github.com/NotYourD3/moon-nacos-client.git
cd moon-nacos-client
moon update
moon check
moon test
```

## Why

The MoonBit ecosystem has service frameworks such as `moonzero` that ship their own
etcd/consul/redis registries, but **no client that talks to an existing Nacos server**.
Teams that already run Nacos for config and discovery cannot bring a MoonBit service into
that setup without one.

This is a **client SDK** — the same artifact class as `nacos-sdk-go` or `nacos-sdk-nodejs`,
not a framework and not a server. It configures and registers with Nacos; it does not
implement one.

## Status

| Phase | Capability | State |
|-------|------------|-------|
| P1 | gRPC long connection, address resolution, handshake, username/password login with token renewal before expiry, request–response correlation | done |
| P1 | Automatic reconnect: exponential backoff with jitter, server failover, liveness heartbeat, subscription restore | done |
| P2 | Config: `get_config` / `publish_config` / `publish_config_cas` / `remove_config`, `subscribe` + push-driven change events, `add_listener` / `remove_listener` callback listeners, in-memory snapshot fallback | done |
| P3 | Naming: register/deregister (ephemeral and persistent), `list_services` / `get_service_detail`, `get_all_instances` / `select_instances` / `select_one`, weighted pick, instance pushes, empty-push guard, automatic replay on reconnect | done |
| — | Stretch: on-disk snapshot (`save_snapshot` / `load_snapshot`) | done |
| — | Stretch: HTTP fallback transport, TLS | not started |

Verified against a live **Nacos 2.4.3** (standalone): the config round trip, the naming
round trip (register → query → subscribe → two-instance push → deregister), and a full
outage — server killed, restarted, client reconnected on its own and both the registration
and the subscription came back for an **independent process** (see `scripts/e2e_recovery.sh`).
Persistent instances (`ephemeral = false`) travel through `PersistentInstanceRequest` and are
stored by the server independently of the connection: an independent client discovers them,
they outlive the registering process and a Nacos restart, and deregistration removes them
(see `scripts/e2e_persistent.sh`). Service listing and detail (`list_services`,
`get_service_detail`) are checked against the live server by `cmd/catalog`. 179 tests run
without a server; the `cmd/*` examples are the ones that need one.

A separate consumer, [nacos-greeter-demo](https://github.com/NotYourD3/nacos-greeter-demo),
is built entirely from the published mooncakes package (`moon add
NotYourD3/moon-nacos-client`) — it exercises config hot reload, registration, discovery
and weighted calls as an external user of this SDK.

## Quick start

```mbt nocheck
///|
async fn main {
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    )
    let config = client.config()
    let key = @moon-nacos-client.ConfigKey::new("application.yaml")

    // `None` means the server answered and the config is absent — not an error.
    match config.get_config(key) {
      Some(value) => println(value.content)
      None => println("not configured")
    }

    // Subscribing returns the keys that already differ from what you hold.
    // Read them: that is your initial value.
    let stale = config.subscribe(key)
    for changed in stale {
      println("needs a read: " + changed.to_string())
    }
    match config.next_change(5000) {
      Some(changed) => println("changed: " + changed.to_string())
      None => println("no change in 5s")
    }

    client.close()
  })
}
```

`server_addr` is the **HTTP** address (`8848`); the gRPC port is derived by adding 1000.
Several addresses may be given comma-separated: the client connects to the first that
answers and walks the list on each reconnect.

`connect` takes a task group because the connection needs tasks reading frames and
supervising the link for as long as it lives — MoonBit has no unstructured spawn, so the
group owns them.

### Callback listeners

`subscribe` + `next_change` is a pull loop. If you would rather be called, attach a
function to the key — the client re-reads the config after each push and passes the new
value:

```mbt nocheck
    let listener : @moon-nacos-client.ConfigListener = (changed, value) => {
      match value {
        Some(current) => println(changed.to_string() + " = " + current.content)
        None => println(changed.to_string() + " was deleted")
      }
    }
    config.add_listener(key, listener)   // current value is delivered once, immediately
    // ... later, to stop:
    let _ = config.remove_listener(key)  // detaches the callback and unsubscribes
```

One callback per key (adding another replaces it); `remove_listener` also unsubscribes the
key. Callbacks run on the client's dispatcher task — keep them short and do not call back
into the client from inside one. Callback and pull styles can be used on the same client:
every change still reaches `next_change`. Subscriptions survive a reconnect, so a callback
keeps firing after a server restart.

## Service discovery

`client.naming()` exposes `register_instance` / `deregister_instance`,
`list_services`, `get_service_detail`, `get_all_instances`, `subscribe` (which **returns
the current instance list** — the subscriber's initial value), `next_instance_change`,
and `select_one` for a weighted pick over healthy, enabled, positive-weight instances.
Registrations are ephemeral by default; both registrations and subscriptions are
replayed after a reconnect, so an outage leaves the service neither invisible nor deaf.

`list_services(group_name, page_no, page_size)` returns one page of service names plus
the group's total count (`total_count`), with **1-based** `page_no` and `""` meaning
`DEFAULT_GROUP` — the same default `ServiceKey::new` uses. `get_service_detail(key)`
returns the server's cluster label and **every** instance (healthy or not, enabled or
not), with `instance_count()` / `healthy_count()` helpers; a service with nothing
registered is a successful answer with zero instances. Both are stateless queries.

Pass `ephemeral = false` (`Instance::with_ephemeral(instance, false)`) to register a
**persistent** instance instead. It is sent as a `PersistentInstanceRequest` and stored by
Nacos in its persistent store:

```mbt nocheck
    let persistent = @moon-nacos-client.Instance::new("10.0.0.8", 8080)
      .with_ephemeral(false)
    naming.register_instance(service, persistent)
```

Persistent instances outlive the client that registered them and a Nacos restart, need no
client heartbeat, and are **not replayed** after a reconnect (the server never lost them;
re-registering would overwrite server-side changes made while the client was offline).
Nacos health-checks them by TCP against the advertised port when its health check is
enabled, so point them at a listening port — `cmd/persistent` does. Deregistering them
takes the same persistent path, and an instance left behind by a crashed process stays
until someone deregisters it.

One Nacos 2.x constraint is worth knowing: **a connection can publish only one instance
per service**. `AbstractClient` stores `Service → InstancePublishInfo`, so registering a
second instance from the same client overwrites the first. To hold several instances of
one service, open several `NacosClient` connections — `cmd/discovery` does exactly that.

## Reconnects

Losing the server is not an error path you have to write. The client notices on its own and
rebuilds the connection, then re-registers everything it had told the server — config
subscriptions included.

```mbt nocheck
client.is_connected()            // false mid-reconnect; requests wait rather than fail
client.generation()              // rises on every successful reconnect
client.consecutive_failures()    // 0 while healthy; climbing means the address is wrong
client.last_reconnect_error()    // the reason the last attempt failed
```

Two things it deliberately does **not** do:

- **Replay requests.** After a timeout nobody can tell whether the server applied a write,
  so replaying could publish the same config twice or resurrect a deletion. A request that
  failed is final; only calls made *while* disconnected wait for the link.
- **Give up.** Retries continue with backoff capped at 30s for as long as the client lives.
  A client that outlives a server restart should not silently stop working.

## Behaviours worth knowing before you use it

These are properties of Nacos itself, not of this client, and each one is easy to get wrong
in a way that only shows up in production.

**A publish is readable a moment later.** Nacos persists asynchronously: the handler writes
through the store and queues a dump that refreshes the memory cache, and reads are answered
from that cache. On a live server the gap is tens of milliseconds. Publishing and
immediately reading races the server, so wait for the value you expect — retry the *read*,
never the *write*.

**A change push carries no content.** `next_change` gives you the key, never the value. Read
the config again before acting on it.

**Every server push needs an acknowledgement.** Nacos queues a notification per client and
waits for the reply; without it the server logs `Push fail` and redelivers on a widening
interval, so one config edit arrives several times. This client answers before delivering,
but it is worth knowing if you implement the protocol yourself — a config notification looks
like plain data, and nothing about it suggests a reply is expected.

**`cas_md5` cannot express "create only if absent".** Nacos compares the digest only when it
is non-blank (`ConfigPublishRequestHandler` guards with `StringUtils.isNotBlank`), so a blank
one means "skip the check". `publish_config_cas` is the read-modify-write guard; there is no
create-if-missing primitive, because a read followed by a CAS is not atomic.

## Architecture

```
moon.pkg, client.mbt     # public surface: NacosClient, ConfigClient, NamingClient
types/                   # ConfigKey, ConfigValue, ServiceKey, Instance, NacosOptions, NacosError
internal/
  protocol/              # Payload envelope (protobuf) + request/response JSON
  transport/             # connection, handshake, reconnect supervisor, heartbeat, dispatch
  auth/                  # HTTP login -> access token
  config/                # reads, writes, subscriptions, snapshot
  naming/                # registrations, subscriptions, replay registry, weighted pick
cmd/main/                # minimal quick-start: config + register + discovery + deregister
cmd/smoke/               # handshake check against a real server
cmd/example/             # full config round trip against a real server
cmd/reconnect/           # config side: survives a server restart
cmd/discovery/           # naming round trip against a real server
cmd/naming_reconnect/    # naming side: survives a server restart
cmd/recovery_provider/   # two-process audit: registers once, then stays silent
cmd/recovery_observer/   # two-process audit: independent discovery client
cmd/listener/            # callback listener lifecycle against a real server
cmd/listener_watch/      # long-running listener used by the restart audit below
cmd/persistent/          # persistent instance: serve / register / query / deregister
cmd/catalog/             # service list (total + paging) and detail against a live server
scripts/e2e_recovery.sh  # kills/restarts Nacos and checks the above pair
scripts/e2e_listener.sh  # external edits + restart against a callback listener
scripts/e2e_persistent.sh # persistent instance lifecycle across client and server death
scripts/e2e_flap.sh      # three Nacos restarts while registration, listener and reads stay active
scripts/e2e_auth.sh      # auth-enabled server with a 15s token TTL, requests past several expiries
```

`metadata.type` on each payload names the request class, and the body is **JSON text**, not
protobuf: `GrpcUtils.convert` runs the request object through Jackson. That removes the
per-message codec an HTTP/2 client would normally need — everything below the envelope is
string building and parsing, pinned by tests to the field names in
`alibaba/nacos/api/.../remote/{request,response}`.

## Compatibility

Nacos **2.x** is the target. The 3.x protocol is unchanged for every call this client makes
— same proto, same port offset, same login endpoint — so no version branching is needed;
2.4.3 is what has actually been exercised.

## Build & test

```bash
moon update
moon check
moon test
moon fmt --check
```

CI runs exactly these four steps on Ubuntu and Windows for every push to `main`; the badge
at the top of this file reflects the latest run. Locally, 179 tests pass without a server.

Server-side state is restored **on the reconnect itself**, not on the next application
call: the transport publishes a generation event for every newly installed link and the
client's recovery task re-registers instances and listeners immediately, retrying until
both succeed. The lazy checks in `restore` remain as a backstop. `NacosClient::replay_failures()`
and `last_replay_error()` expose replay failures that transport health checks cannot see.
`bash scripts/e2e_recovery.sh`
reproduces the strict two-process case (a silent provider + an independent observer across
a Nacos restart) and is the regression test for the failure the November review found.
`bash scripts/e2e_listener.sh` does the same for a callback listener: an edit made with
`curl`, then a Nacos restart, then another edit — the callback fires both times without the
process being restarted. `bash scripts/e2e_persistent.sh` audits a persistent instance:
healthy while its provider listens, still registered after the provider is killed and after
Nacos restarts, gone once deregistered.

The examples need a running server:

```bash
startup.cmd -m standalone            # in the Nacos distribution
timeout 30 moon run cmd/main                # minimal quick-start
timeout 30 moon run cmd/persistent -- query  # persistent instance lookup (see script)
timeout 30 moon run cmd/catalog             # service list + detail (prints RESULT: PASS)
timeout 60 moon run cmd/example
timeout 60 moon run cmd/listener             # callback listener life cycle
timeout 60 moon run cmd/discovery
timeout 400 moon run cmd/reconnect          # kill and restart the server while it runs
timeout 120 moon run cmd/naming_reconnect   # same, on the naming side
```

The examples are run under `timeout` on purpose: `close` detaches the socket without waking
the parked reader, so the enclosing task group waits for the server to hang up. See
`docs/DESIGN.md` §9.1.

## Testing

| Layer | What it checks | How to run |
|---|---|---|
| Unit / whitebox | 179 tests: envelope codec, address parsing, request ids, reconnect state machine, auth token renewal, listen registry, callback registry, naming registry dedup, persistent vs ephemeral replay selection, service list paging, service detail parsing, weighted pick, empty-push guard, snapshot | `moon test` |
| Protocol examples | Config round trip (`cmd/example`), callback listener life cycle (`cmd/listener`), naming round trip (`cmd/discovery`), service list + detail (`cmd/catalog`), server-restart survival on both halves (`cmd/reconnect`, `cmd/naming_reconnect`) | against a live Nacos 2.4.3 |
| Two-process recovery audit | A silent provider re-registers after a Nacos restart; an independent observer discovers it again | `bash scripts/e2e_recovery.sh` (also `.github/workflows/recovery-e2e.yml`) |
| Callback listener audit | External edit delivered to the callback; callback still fires after a Nacos restart | `bash scripts/e2e_listener.sh` |
| Persistent instance audit | Provider killed and Nacos restarted — the instance stays registered; deregister removes it | `bash scripts/e2e_persistent.sh` |
| Restart under traffic | Three Nacos restarts while a client keeps a registration, a config listener and a request loop; HTTP query confirms the instance is back in the server registry each time | `bash scripts/e2e_flap.sh` |
| Token refresh | Auth-enabled Nacos with a 15 second token TTL; a client reads and queries for 40 seconds and receives a callback after the first expiry | `bash scripts/e2e_auth.sh` |
| Service catalogue | Group total, 1-based paging, detail clusters / counts, empty service after deregistration — prints `RESULT: PASS` | `timeout 30 moon run cmd/catalog` |

CI (`.github/workflows/check.yml`) runs `moon fmt --check`, `moon check --deny-warn` and
`moon test` on Linux and Windows for every push. The manual `Recovery E2E` workflow
downloads Nacos 2.4.3 and runs the two-process audit.

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for the released versions and what changed.

## License

Apache-2.0. See [LICENSE](LICENSE).
