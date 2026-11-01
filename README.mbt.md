# moon-nacos-client

[![MoonBit](https://img.shields.io/badge/MoonBit-0.10.18-6f4cff)](https://www.moonbitlang.com/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![MoonBit CI](https://github.com/NotYourD3/moon-nacos-client/actions/workflows/check.yml/badge.svg)](https://github.com/NotYourD3/moon-nacos-client/actions/workflows/check.yml)

A **MoonBit client SDK for [Nacos](https://nacos.io)** — lets a MoonBit service use an
existing Nacos deployment as its dynamic configuration centre. It speaks the official
Nacos 2.x gRPC protocol over a long-lived connection; it is not another registry.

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
| P1 | gRPC long connection, address resolution, handshake, username/password login, request–response correlation | done |
| P1 | Automatic reconnect: exponential backoff with jitter, server failover, liveness heartbeat, subscription restore | done |
| P2 | Config: `get_config` / `publish_config` / `publish_config_cas` / `remove_config`, `subscribe` + push-driven change events, in-memory snapshot fallback | done |
| P3 | Naming: register/deregister, `get_all_instances`, `select_instances`, weighted-random load balancing, instance push | not started |
| — | Stretch: HTTP fallback transport, TLS, persistent instances, on-disk snapshot | not started |

Verified against a live **Nacos 2.4.3** (standalone): the config round trip, the push path,
and a full outage — server killed, restarted, client reconnected on its own and the
subscription kept working. 117 tests run without a server; `cmd/example` and `cmd/reconnect`
are the ones that need one.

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

## Three behaviours worth knowing before you use it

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
moon.pkg, client.mbt     # public surface: NacosClient, ConfigClient
types/                   # ConfigKey, ConfigValue, NacosOptions, NacosError
internal/
  protocol/              # Payload envelope (protobuf) + request/response JSON
  transport/             # connection, handshake, reconnect supervisor, heartbeat, dispatch
  auth/                  # HTTP login -> access token
  config/                # reads, writes, subscriptions, snapshot
cmd/smoke/               # handshake check against a real server
cmd/example/             # full config round trip against a real server
cmd/reconnect/           # survives a server restart; watches generation and re-subscription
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

The examples need a running server:

```bash
startup.cmd -m standalone            # in the Nacos distribution
timeout 60 moon run cmd/example
timeout 400 moon run cmd/reconnect   # kill and restart the server while it runs
```

Both binaries are run under `timeout` on purpose: `close` detaches the socket without waking
the parked reader, so the enclosing task group waits for the server to hang up. See
`docs/DESIGN.md` §9.1.

## License

Apache-2.0. See [LICENSE](LICENSE).
