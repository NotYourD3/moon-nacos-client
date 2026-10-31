# moon-nacos-client

[![MoonBit](https://img.shields.io/badge/MoonBit-0.10.11-6f4cff)](https://www.moonbitlang.com/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

A **MoonBit client SDK for [Nacos](https://nacos.io) 2.x** — letting MoonBit applications
use Nacos as a dynamic configuration center and service registry/discovery, speaking the
official Nacos 2.x gRPC protocol against a real Nacos server.

> Status: **early scaffolding**. Project structure and goals are set; the client implementation
> is being built incrementally. Not yet submitted to any contest.

## Why

The MoonBit ecosystem already has service frameworks (e.g. `moonzero`) that ship their own
etcd/consul/redis-based registries, but there is **no MoonBit client that talks to an existing
Nacos server**. Many teams already run Nacos for config + discovery; this SDK lets MoonBit
services join those ecosystems without standing up a new registry.

This is a **client SDK** (like `nacos-sdk-go` / `nacos-sdk-nodejs`), **not** a service
registry or framework — a different artifact class from `moonzero`.

## Scope (planned)

| Phase | Capability | Status |
|-------|------------|--------|
| P1    | gRPC long-connection transport, server address resolution, login/auth token, request–response correlation by `requestId`, auto-reconnect with redo of registrations/subscriptions | 🚧 |
| P2    | Config: `getConfig` / `publishConfig` / `removeConfig` / `publishConfigCas`, `subscribe` (server push), local snapshot fallback | 🚧 |
| P3    | Naming: `registerInstance` / `deregisterInstance`, `getAllInstances`, `selectInstances` (health + weight filter), `selectOneHealthyInstance` (weighted-random LB), `subscribe` (push) | 🚧 |
| —     | Stretch: HTTP fallback transport, TLS, persistent instances, batch APIs | ⏳ |

## Architecture (planned module layout)

```
src/
  transport/   # gRPC connection, auth, request/response framing (built on moonrpc + moonbitlang/async)
  config/      # ConfigService: get/publish/remove/subscribe + snapshot
  naming/      # NamingService: register/deregister/select/subscribe + local service view + LB
  model/       # shared request/response/instance/config models and (de)serialization
```

## Build & test

```bash
moon update
moon check --target all
moon test  --target all
moon fmt   --check
```

Requires a running Nacos 2.x server for the integration examples.

## License

Apache-2.0. See [LICENSE](LICENSE).
