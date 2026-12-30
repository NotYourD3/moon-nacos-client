# moon-nacos-client 设计文档（v0.3 · P1–P3 已实现）

> 状态：**P1、P2、P3 已实现并在 Nacos 2.4.3 上验证**。本文既是实现依据，也是
> 与真实服务端对照后的偏差记录（见 §8.6、§8.7）。  
> 目标：作为后续实现的唯一依据；任何偏离需先改本文。

---

## 0. 目标与非目标

### 目标

- 用 **MoonBit** 实现 Nacos 2.x 客户端 SDK，对接**真实 Nacos 服务端**（不改服务端）。
- 覆盖两大能力：**动态配置中心（Config）** 与 **服务注册/发现（Naming）**。
- 纯 MoonBit 核心逻辑；第三方依赖仅限 mooncakes.io 上 OSI 许可的包。
- 可测试、可运行示例、可 CI、可发布 mooncakes.io。

### 非目标（明确不做）

- ❌ 不实现 Nacos 服务端 / 控制台 / 存储 / 集群一致性。
- ❌ 不做 Spring 风格的自动装配、注解、DI。
- ❌ 首版不做 Nacos 3.x 新特性、AI endpoint、OpenSergo 治理。
- ❌ 不与 `moonzero` 等框架耦合；本项目是**独立客户端 SDK**。

---

## 1. 总体架构（框架定调）

四层，自下而上，依赖单向：

```
┌─────────────────────────────────────────────┐
│  L4  Public API (facade)                     │  NacosClient / ConfigClient / NamingClient
├─────────────────────────────────────────────┤
│  L3  Service layer                          │  config 服务 · naming 服务 · 本地视图/快照
├─────────────────────────────────────────────┤
│  L2  Protocol layer                         │  请求/响应封装、requestId 关联、payload 编解码
├─────────────────────────────────────────────┤
│  L1  Transport & Runtime                    │  moonrpc/net.MuxChannel · 鉴权 · 重连 · 双向流推送
└─────────────────────────────────────────────┘
```

**分层规则**

- 上层只能调下层；下层不得反向依赖（避免循环）。
- L4 只做「门面 + 参数校验 + 委托」，不含协议逻辑。
- L2 是唯一知道 Nacos 报文结构（headers/requestId/module/payload）的地方。
- L1 是唯一持有 socket / token / 连接状态的地方。

---

## 2. 关键设计决策（D1–D7）

| #  | 决策                                                                                                | 理由                                                                                                                                                         | 备选/风险                                                |
| -- | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| D1 | 传输复用 **`moonbitstack/moonrpc`** 的 **`net.MuxChannel`** 中层封装（Apache-2.0，活跃维护）+ `moonbitlang/async` | moonrpc 已自带 `Channel`/`MuxChannel`/`ManagedChannel` 三层封装，`MuxChannel` 提供「单连接多路复用 + 并发 unary + 交互式双流 + keepalive」，正好匹配 Nacos 2.x 模型；无需自研 HTTP/2 帧层、HPACK、流控 | 已核实 API（见 §2.1）；`ManagedChannel` 留作多服务端 failover 拉伸项 |
| D2 | 首选 **`native`** 目标                                                                                | 客户端需真实 TCP 长连接与双向流，native 最完整                                                                                                                              | ws/wasm 后续再评估                                        |
| D3 | **单连接多路复用**，靠 `requestId` 关联响应                                                                    | 贴合 Nacos 2.x 长连接模型，避免每请求建连                                                                                                                                 | 多连接仅用于多服务端 failover                                  |
| D4 | 服务端下推走**双向流**（配置变更、实例列表）                                                                          | 实时、低延迟，免轮询                                                                                                                                                 | 首版可先 HTTP 长轮询兜底（拉伸项）                                 |
| D5 | 错误统一用 `suberror NacosError`                                                                       | MoonBit 检查型错误，调用方显式处理                                                                                                                                      | —                                                    |
| D6 | 本地 **snapshot / service view** 归 L3 所有                                                            | L1 不关心业务缓存；L3 负责一致性                                                                                                                                        | —                                                    |
| D7 | 公共类型放 `types/`（公开包），实现放 `internal/*`                                                              | 遵循 MoonBit 包组织规范，避免公开类型落在 internal、避免循环依赖                                                                                                                  | —                                                    |

### 2.1 传输层选型细化（moonrpc 的实际分层）

`moonbitstack/moonrpc@0.21.2` **不是**只有帧引擎——它已按层拆成子包，`net` 包（native）直接提供可直接调用的网络通道，L1 只需选一层来用：

| moonrpc 包                                | 提供什么                                                                                                               | 本项目是否使用                                              |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------- |
| `moonrpc/wire`·`proto`·`stream`·`server` | 报文/状态码/protobuf 运行时/流状态机/服务端                                                                                       | `proto` 的 `PbReader`/`PbWriter` 用于 Nacos Payload 编解码 |
| `moonrpc/client`                         | `H2Client` 引擎（**纯帧函数，需自己驱动**）                                                                                      | ❌ 不直接用——这是底层                                         |
| `net.Channel`                            | 一条长连接，**一次一个 call**（串行），带 deadline                                                                                 | ❌ 串行，不满足并发                                           |
| **`net.MuxChannel`**                     | **一条 h2c 连接多路复用**：后台 `read_pump` + 并发 `unary` + `open_bidi → BidiStream{send, close_send, recv}` + `run_keepalive` | ✅ **本项目采用**                                          |
| `net.ManagedChannel`                     | 多后端拨号、连接状态机、`pick_first`/`round_robin` LB、重试/对冲                                                                    | 🟡 拉伸项（多服务端 failover）                                |
| `moonrpc/balance`                        | retry / hedging / throttling / connectivity / DNS resolver / channel pool                                          | 🟡 按需                                                |

**结论**：Nacos 2.x 客户端 = 「一条 `MuxChannel` 上跑 unary 请求 + 一条 `open_bidi` 流收推送」，与 moonrpc 的 API 形状**一一对应**，无需任何底层帧操作：

```moonbit
// L1 初始化
let ch = @net.MuxChannel::connect(host, 9848)
@async.spawn(() => ch.read_pump())        // 常驻读泵
@async.spawn(() => ch.run_keepalive(keepalive_time=30000L, keepalive_timeout=10000L))

// 请求/响应（Nacos 只有一个 unary 方法，用 requestId 区分业务）
let reply = ch.unary("/Request/request", payload_bytes, timeout_millis=3000)

// 服务端推送（BiRequestStream，bidi）
let push = ch.open_bidi("/BiRequestStream/requestBiStream")
@async.spawn(() => { while push.recv() is Some(msg) { dispatch(msg) } })
```

这也把原风险项「moonrpc 双向流是否满足 Nacos」**降级为已消除**——`BidiStream` 的 send/recv 可交错，正是推送所需。

### 2.2 版本兼容：2.x 与 3.x 同时适配

**结论：可以，而且首版就这么做，几乎零额外成本。** 依据是逐项核对源码后确认的「不变」：

| 关注点 | 2.3.0 | 3.x (develop) | 结论 |
| --- | --- | --- | --- |
| gRPC proto（`Payload`/`Metadata`/`Request`/`BiRequestStream`） | metadata=2, body=3, type=3, clientIp=8, headers=7 | **完全一致** | 信封不变 |
| body 编码 | Jackson JSON 塞进 `Any.value` | **完全一致** | 协议层不变 |
| 握手 | `ServerCheckRequest` → bi-stream → `ConnectionSetupRequest` → `SetupAckRequest` | 同一套 acceptor | 连接层不变 |
| 未握手连接的处理 | `UN_REGISTER` | `UN_REGISTER` | 同一个坑 |
| gRPC 端口 | http + 1000 | `SDK_GRPC_PORT_DEFAULT_OFFSET`（仍 1000） | 端口推导不变 |
| 登录 API | `POST /nacos/v1/auth/login` | 新增 `/v3/auth/user/login`，但 v1 的 `UserController` 仍被 `NacosAuthPluginWebConfig` 注册（标了 `@Deprecated` 未移除），且两者返回同一 JSON 形状 | **打 v1，两边都能用** |

因此不做版本探测、不写版本分支。真正需要注意的不是「版本」，而是**部署形态**：

- **3.x 把 Console 拆成独立进程（8080）**，服务端 API 仍在 8848 + `/nacos`。我们只用服务端 API，不受影响。
- **认证不是必然可用**：若服务端配了 `nacos.core.auth.system.type=oauth2`，v1/v3 的用户名密码登录都会失败，需要 OAuth2 客户端凭证——这超出首版范围，遇到时明确报错而不是静默降级。
- 3.x 新增的 `/v3/admin/*` 等接口首版不用（命名空间管理除外，见拉伸项）；不影响 gRPC 数据面。

---

## 3. 包结构（目标目录树）

```
moon-nacos-client/
├── moon.mod                         # name = NotYourD3/moon-nacos-client, target native
├── moon.pkg                         # 根门面包：依赖 types + internal/*
├── client.mbt                       # NacosClient::connect/close、config()/naming()
├── types/                           # 公开类型（可被外部 @moon_nacos_client.types 直接命名）
│   ├── moon.pkg
│   ├── error.mbt                    # NacosError (suberror)
│   ├── config.mbt                   # ConfigKey, ConfigValue
│   ├── instance.mbt                 # Instance, ServiceInfo, InstanceList
│   ├── auth.mbt                     # AuthConfig
│   └── envelope.mbt                 # NacosRequest, NacosResponse（对外可不暴露构造）
├── internal/
│   ├── transport/
│   │   ├── moon.pkg                 # 依赖 moonrpc, moonbitlang/async, types
│   │   ├── channel.mbt              # 连接建立/健康检查/关闭
│   │   ├── auth.mbt                 # login + token 缓存/刷新
│   │   ├── codec.mbt                # envelope 编解码 + requestId 生成
│   │   └── reconnect.mbt            # 断线重连状态机 + redo 钩子
│   ├── config/
│   │   ├── moon.pkg
│   │   ├── impl.mbt                 # get/publish/remove/cas
│   │   ├── listener.mbt             # 监听注册表 + 回调派发
│   │   └── snapshot.mbt             # 本地快照读写
│   └── naming/
│       ├── moon.pkg
│       ├── impl.mbt                 # register/deregister/query
│       ├── service_view.mbt         # 本地服务视图 + 推空保护
│       ├── loadbalance.mbt          # 加权随机选择
│       └── push.mbt                 # 推送处理
└── cmd/main/                        # 可运行最小示例（register + subscribe + config）
    ├── moon.pkg                     # options("is-main": true)
    └── main.mbt
```

**循环依赖规避**：`types/`（公开）← `internal/*` ← 根门面。`internal/*` 只依赖 `types`，根门面同时依赖两者；`internal/*` 返回内部 handle（不返回门面类型），由门面包一层。

---

## 4. 公开 API 设计（MoonBit 签名）

### 4.1 类型（`types/`）

```mbt
///|
pub(all) suberror NacosError {
  Transport(String)                              // 网络/连接层失败
  ServerError(code~ : Int, message~ : String)    // 服务端返回的错误码
  AuthFailed(String)                             // 登录/token 失败
  NotFound(String)                               // 配置/服务不存在（语义化）
  Timeout(String)                                // 超时
  Protocol(String)                               // 编解码/报文非法
  Closed                                         // 客户端已关闭
} derive(Debug)

///|
pub(all) struct AuthConfig {
  username : String
  password : String
} derive(Debug, Eq)

///|
pub(all) struct ConfigKey {
  data_id : String
  group : String        // 默认 "DEFAULT_GROUP"
  tenant : String       // 命名空间，默认 ""
} derive(Debug, Eq, ToJson, FromJson)

///|
pub(all) struct Instance {
  ip : String
  port : Int
  weight : Double          // 默认 1.0
  healthy : Bool
  enabled : Bool
  ephemeral : Bool         // 默认 true
  cluster_name : String    // 默认 "DEFAULT"
  service_name : String
  metadata : Map[String, String]
} derive(Debug, ToJson)
```

### 4.2 门面（根包）

```mbt
///|
pub struct NacosClient { .. }   // opaque，内部持有 transport handle

///|
pub async fn NacosClient::connect(
  server_addr~ : String,            // "127.0.0.1:8848"（客户端据此推导 gRPC 端口）
  auth? : AuthConfig,
  namespace? : String,
) -> NacosClient raise NacosError

///|
pub fn NacosClient::config(self : NacosClient) -> ConfigClient
///|
pub fn NacosClient::naming(self : NacosClient) -> NamingClient
///|
pub async fn NacosClient::close(self : NacosClient) -> Unit
```

```mbt
///| 配置中心
pub async fn ConfigClient::get_config(self : ConfigClient, key~ : ConfigKey) -> String? raise NacosError
pub async fn ConfigClient::publish_config(
  self : ConfigClient, key~ : ConfigKey, content~ : String, cas_md5? : String,
) -> Bool raise NacosError
pub async fn ConfigClient::remove_config(self : ConfigClient, key~ : ConfigKey) -> Bool raise NacosError
pub async fn ConfigClient::subscribe(
  self : ConfigClient, key~ : ConfigKey, listener~ : (String) -> Unit,
) -> Subscription raise NacosError
```

```mbt
///| 服务发现
pub async fn NamingClient::register_instance(
  self : NamingClient, service~ : String, instance~ : Instance,
) -> Unit raise NacosError
pub async fn NamingClient::deregister_instance(
  self : NamingClient, service~ : String, instance~ : Instance,
) -> Unit raise NacosError
pub async fn NamingClient::get_all_instances(
  self : NamingClient, service~ : String, group? : String, clusters? : String,
) -> Array[Instance] raise NacosError
pub async fn NamingClient::select_instances(
  self : NamingClient, service~ : String, healthy? : Bool = true,
) -> Array[Instance] raise NacosError
pub async fn NamingClient::select_one_healthy_instance(
  self : NamingClient, service~ : String,
) -> Instance? raise NacosError
pub async fn NamingClient::subscribe(
  self : NamingClient, service~ : String, listener~ : (Array[Instance]) -> Unit,
) -> Subscription raise NacosError
```

`Subscription`：`pub fn Subscription::unsubscribe(self) -> Unit`，用于取消监听/订阅。

---

## 5. P1 详细设计 —— 连接与鉴权（地基）

### 5.1 地址与端口

- 入参 `server_addr` 形如 `host:8848`（HTTP 主端口）。
- **gRPC 端口推导**：`grpc_port = http_port + 1000`（默认 8848→9848）。规则写成 `derive_grpc_port`，可被配置覆盖（`grpc_port?`）。
- 支持 `server_addr` 传逗号分隔的地址列表，用于 failover（首版实现「按序尝试 + 记住可用地址」）。

### 5.2 连接建立序列（已对照官方源码核对）

这是最容易做错的一步。官方服务端 `GrpcRequestAcceptor.request()` 在**没有完成 setup 的连接**上会直接返回 `ErrorResponse(UN_REGISTER, "Connection is unregistered.")`——也就是说，**不先跑握手，任何业务请求都不可用**。

正确序列（与官方 `GrpcClient.connectToServer()` 一致）：

1. **建连**：TCP → h2c，端口 = `http_port + 1000`（`moonrpc` 的 `MuxChannel::connect`）。
2. **`ServerCheckRequest`（unary `/Request/request`）**：服务端**在连接有效性检查之前**就处理它，返回 `ServerCheckResponse{connectionId, supportAbilityNegotiation}`。拿到 `connectionId` 说明链路通；不返回该类型 → 判定为非 Nacos 服务端。
3. **开双向流 `/BiRequestStream/requestBiStream`**。
4. **在这条流上发 `ConnectionSetupRequest`**（`clientVersion` / `tenant` / `labels` / `abilityTable`）——注意：setup 走**流**，不是 unary。
5. **等服务端回 `SetupAckRequest`**（服务端注册成功后无 ack 请求直接推送；仅在客户端带了非 null 的 `abilityTable` 时才发）。收到即 `Ready`。
   - 兼容老服务端：超时未收到 ack 也进入 `Ready`（对应官方 `Thread.sleep(100)` 的降级路径），首个业务请求若拿到 `UN_REGISTER` 再重试一次。
6. `Ready` 后推送读取泵接管这条流的后续报文（见 §5.5）。

```
TCP ──▶ ServerCheckRequest(unary) ──▶ connectionId
     └─▶ BiRequestStream ──▶ ConnectionSetupRequest ──▶ SetupAckRequest
                                    │
                                    └─▶ (此后) 服务端推送 NotifySubscriber / NamingPush...
```

> 客户端**主动**推送 ACK：服务端推来的请求（如配置变更通知）要求客户端在同一条流上回一个同 `requestId` 的 `Response`。这是 Nacos 的推拉确认机制，漏发会导致服务端重复推送。

### 5.3 鉴权（可选，按服务端是否开启）

- 登录走 **HTTP**，不是 gRPC：`POST {contextPath}/v1/auth/login`，`application/x-www-form-urlencoded`，参数 `username` / `password`。
  - 响应 JSON：`{"accessToken":"...","tokenTtl":18000,"globalAdmin":true,"username":"nacos"}`。
  - 新版服务端另有 `POST /v3/auth/user/login`；首版打 v1（2.x/3.x 都保留兼容）。
- 后续每个请求把 token 放进 **Payload metadata 的 `headers`**，键名 `accessToken`（默认 auth 插件的 `identityNames` 之一）。
- `tokenTtl` 是秒级 TTL；发送请求前检查，**到期前 60s（TTL 很短时取一半）重新登录**。并发请求可能各登录一次——登录是幂等的，代价远小于引入一把刷新锁；刷新失败则本次请求报错，不带着过期 token 发出去。
- 登录失败 → `NacosError::Auth`；未配置鉴权则跳过（服务端未开启鉴权时登录会 403，此时按「无需鉴权」处理并记一次警告）。

### 5.4 请求/响应关联

- 每个请求生成**唯一 `requestId`**（单调递增 + 随机前缀，避免进程内碰撞）。
- 发送前登记 `pending[requestId] = 等待者(oneshot)`。
- 读取泵收到响应 → 按 `requestId` 命中等待者 → 唤醒；无匹配则丢弃并记日志。
- 每个请求带**超时**（默认 5s，可配）；超时则移除 pending 并返回 `NacosError::Timeout`。

### 5.5 推送读取泵与派发

推送流**只有一个读者**：`dispatch_loop` 常驻任务。它按 `metadata.type` 分三类处理：

| 类型 | 处理 |
| --- | --- |
| 控制消息（`ClientDetection` / `ConnectReset` / `HealthCheckResponse` / `SetupAck`） | 在任务内回应对应 `*Response`，必要时改变连接状态 |
| 业务推送（`ConfigChangeNotify` 等） | 放入队列，由 `next_push` 取出 |
| 未知 | 丢弃 |

业务推送**先应答再入队**，顺序不能反。这是实测出来的：Nacos 给每个客户端排队一条推送并等待回应，
没有回应就记 `Push fail` 并把通知放回队列，按 3s/5s/7s… 逐步拉长重试。
一个把推送当「发射后不管」的客户端会把同一个变更收到六次，而服务端的重试队列还在继续增长。

读取循环内部用 250ms 的短超时轮询当前链路，这样重连换掉 stream 后能在四分之一秒内跟过去，
而不必等一条永远不会到来的推送把它唤醒。

### 5.6 重连与 redo

连接是一个**可替换的状态**而不是一次性对象。`Connection` 持有一组共享引用（`Core`），
链路（channel + stream + connectionId + 读泵）整体替换，不做原地修补——不存在「新 channel 配旧 stream」
的中间态。

三个常驻任务，全部挂在调用方的 task group 内、由 `close()` 取消：

| 任务 | 职责 |
| --- | --- |
| `supervise` | 链路为空时重连；链路存在时只巡检，不因怀疑而拆 |
| `heartbeat` | 每 15s 发 `HealthCheckRequest`，见下 |
| `dispatch_loop` | 推送流唯一读者，见 §5.5 |

**重连触发**有四路，任一发现链路失效都会通知 `supervise`：

1. 读泵返回（socket 断开或被对端关闭）——最可靠的一路，早于任何请求失败；
2. 心跳失败（半开连接上读泵可能阻塞数分钟，心跳几秒就失败）；
3. `ConnectResetRequest`（服务端要求断开，可能附带重定向地址）；
4. 请求失败——只是**提示**巡检，不直接判定链路死亡，否则一次慢查询的超时就会拆掉健康连接。

**必须心跳**：服务端 `RuntimeConnectionEjector.KEEP_ALIVE_TIME = 20000`，
而 `lastActiveTime` 只在服务端**收到** payload 时刷新，gRPC PING 帧不算。一个只订阅不读写的客户端
在服务端看来是哑的，20s 后连接被清理，本地却还认为连得好好的。15s 的间隔留了 5s 余量。

**退避**：`reconnect_initial_ms`（默认 500ms）起，每次 ×2 至 `reconnect_max_ms`（默认 30s），
带 ±20% 抖动避免整簇客户端同拍重连；**一次成功即重置**。重试没有次数上限——一个比服务端重启活得更久的
客户端不该悄悄停止工作。

**不自动重放**。请求一旦发出，失败就是失败，重连后不重试。官方运行时指南写得很直接：
超时之后客户端无法判断服务端是否已经处理，重放可能把一次发布应用两次、或复活一条已被删除的配置。
重连期间的**新**请求会等待链路恢复（受请求自身超时约束），因为那些请求还没发出去，不存在重放问题。

**redo 由 L3 自己做，L1 不认业务语义**。`Connection::generation()` 每次成功连接 +1，
配置层比对它就知道服务端的监听表已经作废，于是重新注册。这条分界让 L1 不必知道「订阅」是什么。

但「比对 generation」如果只在下一次 API 调用时发生，就会出现一个**没有任何调用方的缺口**：
注册完服务后只处理业务流量的进程，在重连后永远不会回放，独立客户端再也发现不了它。
因此 L1 额外提供一个 `Connection::next_generation()` 事件队列：每次 `install()` 发布一条事件，
`NacosClient::connect` 里起的恢复任务立刻重放命名注册/订阅与配置监听，失败每秒重试直到成功。
每次重放只有在请求期间 generation 未变时才把 `synced_generation` / `listened_generation` 标为已同步，
同时一个 250 ms 的 reconciler 检查 `is_synced()` 并补跑缺失的重放，覆盖「API 请求刚好落在被替换的旧链路上、
generation 事件已被消费」的竞态。L3 的 generation 比对降级为兜底（异步任务尚未跑到时仍能自愈）。

### 5.7 关闭语义

- `close()`：置 `closed` → 取消 superv/心跳/分发三个任务 → 取消读泵 → 关闭 channel → 广播唤醒所有等待者。
- 关闭后任何 API 调用返回 `NacosError::Closed`；正在等待重连的请求立即收到 `Closed`，不必等超时。
- 仍未解决的部分见 §9.1：主动关闭无法唤醒**已经发起**的那次 socket 读。

### 5.8 P1 验收标准

- [x] 能连上本地 Nacos 2.x，`connect()` 成功，`close()` 释放干净（2.4.3 真机验证）。
- [x] 请求超时、连接失败、鉴权失败分别映射到对应 `NacosError`。
- [x] 服务端停止后能自动重连（2.4.3 真机验证：链路断开 → 退避重试 5 次 →
  服务端恢复后 `generation` 1→2，无需调用方做任何事）。
- [x] 重连后订阅自动恢复（真机验证：重连后再改配置，变更照常推送）。
- [x] 单测覆盖：端口推导、requestId 生成唯一性、退避序列与抖动、服务器轮询、代际守卫。

## 6. P2 详细设计 —— 配置中心

### 6.1 操作与语义

| 操作 | 请求类型 | 语义要点 |
|---|---|---|
| `get_config` | `ConfigQueryRequest` | 三态返回，见 6.2 |
| `publish_config` | `ConfigPublishRequest` | 无条件写；成功后**删除**快照条目 |
| `publish_config_cas` | 同上 + `casMd5` | 摘要非空服务端才比较；不匹配返回 500 |
| `remove_config` | `ConfigRemoveRequest` | 幂等；服务端对不存在返回 300，放行 |
| `subscribe` | `ConfigBatchListenRequest` | 返回「已经不一致」的 key，即初始值来源 |
| `next_change` | 推送 `ConfigChangeNotifyRequest` | 只带 key，必须回查内容 |
| `add_listener` | 同 `subscribe` + 回查 | 注册回调并把当前值立即投递一次；一 key 一回调，重复添加替换 |
| `remove_listener` | 同 `unsubscribe` | 先注销订阅再摘回调，失败时两侧状态仍一致 |

### 6.2 读的三种结果

`decide_read` 抽成纯函数，不依赖网络，因为三条规则都无法靠「跑一遍看看」验证：

| 场景 | 结果 | 理由 |
|---|---|---|
| 服务端返回内容 | `Fresh` | 写入快照 + 同步订阅登记表的 md5 |
| 服务端明确说不存在 | `Absent` | **不**回退快照：否则等于复活一个被有意删掉的配置 |
| 网络失败 + 有快照 | `Stale` | 断网期间继续服务 |
| 网络失败 + 无快照 | 抛 `Transport` | 「问不到」≠「没有」，混为一谈会让服务带着空配置启动 |

### 6.3 快照的边界

- 只在**网络失败**时生效，不是加速读的缓存。
- 写入成功后**删除**条目而不是更新它：publish 响应不带 md5，写完手上是一个无法背书的值，
  而监听协议正是按 md5 走的。
- 内存快照是默认兜底；`ConfigClient::save_snapshot(dir)` / `load_snapshot(dir)` 可选地把
  同一份数据写到磁盘，让进程重启后仍能读到最后一次服务端确认的值。调用方显式触发，
  读成功才落盘，服务端说「不存在」时删除对应条目。

### 6.4 订阅是服务端状态

- 登记表由服务端按连接保存，连接一断全丢 → `resubscribe_all` 重建，并返回断线期间变更的
  key（唯一可能被漏掉的地方）。
- 重复订阅必须幂等，否则一次变更触发两次回调。
- `next_change` 只允许单一读者：所有调用共享同一条 push 流。回调式监听与 `next_change`
  共用同一条分发链路：`NacosClient::connect` 启动的 dispatcher 是 push 流的唯一消费者，
  收到通知后既写入 `pushed_changes`（供 `next_change` 弹出）又在有回调时回查内容并调用回调。
  回调重读失败不回传 `None`（「问不到」≠「已删除」），而是进重试队列待下一轮分发。
- 读成功后回写 md5 到登记表；不回写不会丢事件，但会让下次 listen 把每个订阅都重新报成
  「已变更」。

### 6.5 P2 验收标准

- [x] 对真实 Nacos 跑通「发布 → 读回 → 订阅 → 变更推送 → 重读 → CAS 两分支 → 删除」
  （`cmd/example`）。
- [x] 读未写入的 key 返回 `None`，不抛异常。
- [x] CAS 过期摘要被拒、匹配摘要通过。
- [x] 删除不存在的 key 不报错。
- [x] 断网时快照兜底；服务端说「不存在」时不兜底。
- [ ] 断网路径的集成测试（需要能模拟服务端不可达，目前只有纯函数级覆盖）。
- [x] 回调式监听：`add_listener` 立即投递当前值，外部修改触发回调，删除回传 `None`，
  `remove_listener` 摘除并注销；服务端重启后回调继续生效（`cmd/listener` 与
  `scripts/e2e_listener.sh`）。

---

## 7. P3 详细设计 —— 服务发现

### 7.1 API 与语义

门面是 `NacosClient::naming()` 返回的 `NamingClient`，状态在
`internal/naming/{service,registry,select}.mbt`。

- `register_instance` / `deregister_instance`：注册/注销实例。`ephemeral=true` 走 `InstanceRequest`，连接断开由服务端清理，重连后由恢复任务主动重放（`restore` 是兜底）；`ephemeral=false` 走 `PersistentInstanceRequest`，存入服务端持久化存储，不随连接消亡，也不参与重放。`deregister_instance` 按实例的 `ephemeral` 选同一类请求，选错会落到另一张表里而静默无效。
- `list_services`：按 group 分页列服务名，返回该 group 的总数 `total_count` 与一页名字；`pageNo` 为 1 基，`group_name=""` 归一化为 `DEFAULT_GROUP`（服务端按组名精确匹配）。无状态查询，不参与重放。
- `get_service_detail`：查 `ServiceQueryRequest`（`healthyOnly=false`），返回服务端给的 `clusters` 与服务下**全部**实例，附 `instance_count()` / `healthy_count()`；未注册过实例的服务返回 0 个实例而非错误。
- `get_all_instances` / `get_all_instances_in`：返回实例列表，可按 `clusters`、`healthy_only` 过滤。
- `select_instances` / `select_one`：前者过滤 `healthy && enabled && weight>0`，后者按权重取一个，无可用返回 `None`。
- `subscribe` / `unsubscribe`：`subscribe` **返回当前实例列表**作为订阅者的初始值，推送由 `next_instance_change` 拉取；推空保护见 §7.3。
- `replay_all`：显式重放全部 **ephemeral** 注册与全部订阅，失败会抛出；正常路径由恢复任务在重连时调用，`restore` 按 generation 懒检查作为兜底且吞掉失败。

### 7.2 实例模型规则

- `ephemeral` 默认 `true`；持久实例（`ephemeral=false`）由服务端持久化存储与健康检查维护（默认 TCP 探测其声明的端口），生命周期不绑连接，客户端不需要心跳，重连不回放。
- `weight` 默认 1.0；`weight<=0` 视为不参与负载均衡。
- `metadata` 原样透传（用于按版本/zone 等自定义路由，首版不做规则引擎）。
- `cluster_name` 默认 `""`（等价于服务端的 DEFAULT cluster）；`instance_id` 由服务端分配，客户端不编造。

### 7.3 本地服务视图与推空保护

- 订阅后维护 `service → last known instances`，键是 `namespace@@group@@service`：`ServiceKey::to_string` 会丢掉 namespace，不能直接拿来当键。
- **推空保护**：收到空列表时先回查一次服务端（`get_all_instances`，`healthyOnly=true`）消歧——订阅刚建立时服务端可能先推空，而服务缩容到 0 也会推空。回查非空则保留视图并置 `ServiceChange::empty_push_ignored`；回查也为空则认定真的没实例，清空视图并正常上报空变更，避免调用方长期拨死地址。没有 `allow_empty` 开关。
- 视图是「最后已知」，非权威。重连后的 `replay()` 用重订阅应答里的列表刷新视图，避免把断线期间已被服务端清掉的 ephemeral 地址继续发出去；应答为空时也必须把视图清空。重放只包含 ephemeral 注册与订阅，持久实例的注册记录仅用于计数与注销，不重放。

### 7.4 负载均衡规则

- 加权随机：`P(i) = weight_i / Σweight`；候选集先过滤 `healthy && enabled && weight>0`，服务端 `healthyOnly=true` 并不过滤 disabled 与零权重实例。
- `weighted_pick(candidates, roll)` 是纯函数，`roll` 由调用方给（测试可固定）；`select_one` 用毫秒时钟取 roll，只要求多进程不同步，不追求密码学随机。

### 7.5 P3 验收标准

- [x] 注册实例后，另一个连接能 `get_all_instances` 看到。
- [x] 实例增减后列表在预期时间内更新（含推送），并用独立查询核对。
- [x] `weighted_pick` 在固定 roll 下分区可验；全部不可选返回 `None`。
- [x] 推空保护生效（空推送回查服务端消歧：非空则保留视图并置 `empty_push_ignored`，确认为空则清空视图）。
- [x] `list_services` / `get_service_detail`：真机验证 group 总数与 1 基分页（第 1 页 1 条、越界页为空、总数仍为 2）、详情 `clusters` 与实例计数、空服务返回 0、注销后归零（`cmd/catalog` 输出 `RESULT: PASS`）。
- [x] 重连后实例自动重注册、订阅自动恢复。**必须**用双进程验证：注册方注册后不再调用任何命名 API，独立进程在服务端重启后仍能发现实例（`scripts/e2e_recovery.sh`）。

真机记录（Nacos 2.4.3 standalone）：

- `cmd/discovery`：查询 1 个实例 → 另一连接注册后收到 2 个实例的推送 → 注销后收到 1 个实例的推送，独立查询同为 1 个。
- `cmd/naming_reconnect`：杀掉服务端 → `link lost`、`instances=0`、`failures=1` → 重启后 `generation 1 → 2`、`failures=0`、实例回到 2 个，并收到含两个实例的推送（注册与订阅都已重放）。
- 179 个用例无需服务端，覆盖协议编解码、注册表去重、服务列表分页与详情解析、加权选择、推空保护。
- `scripts/e2e_recovery.sh`：两个独立进程 + 服务端重启。注册方日志只有 `generation 1 -> 2`（没有任何命名 API 调用），观察方日志在重启后从 `OBSERVED 0` 恢复为 `OBSERVED 1`。这是十一月评审失败项的回归测试。
- `scripts/e2e_listener.sh`：回调监听 + 外部 `curl` 修改 + 服务端重启。重启前与重启后的两次修改都由回调收到，进程不重启。

---

## 8. 协议层要点（L2）

> 本节所有结论均已对照 `alibaba/nacos` 源码核对（见 `.refs/README.md`），不是推测。

### 8.1 报文信封

信封就是官方 proto 里的 `Payload`，**只有一个**：

```
Payload { metadata: Metadata, body: google.protobuf.Any }
Metadata { type: string = 3, clientIp: string = 8, headers: map<string,string> = 7 }
```

- `metadata.type` = 请求/响应类的 **Java simple name**（如 `ConfigQueryRequest`、`InstanceRequest`、`ErrorResponse`）。服务端用它在 `PayloadRegistry` 里反射找类，找不到直接抛 `Unknown payload type`。
- `metadata.headers` = 请求头（鉴权 token、自定义 header 都在这里）。
- `metadata.clientIp` = 客户端本地 IP（服务端用于连接画像，缺省不影响功能）。

### 8.2 body 是 JSON，不是 protobuf

`GrpcUtils.convert()` 把请求对象序列化成 **JSON 字节**塞进 `Any.value`，且**不设 `type_url`**。服务端反向 `JacksonUtils.toObj(bytes, class)`。

因此：**业务字段不需要写任何 protobuf 编解码器**，只要按各请求类的 JSON schema 拼 JSON。这砍掉了原计划里最大的一块工作量。

### 8.3 requestId 在 body 里，且是字符串

- 基类 `Request` 有 `requestId : String`，`Response` 也有 `requestId : String`；它们出现在 JSON 里，**不在信封头里**。
- gRPC 本身已能按 stream 区分响应，requestId 的作用是：① 服务端推送后客户端回 ACK 时的配对；② 客户端自身的 pending 表关联（同一连接多路复用时不要依赖流顺序）。
- 生成方式：UUID 字符串即可，不要求单调（原设计的 `RequestIdGen` 单调计数器保留，仅作为可读性/调试优势，不作为协议要求）。

### 8.4 响应成败的判定

`Response.resultCode`：`200` = SUCCESS，`500` = FAIL。失败时看 `errorCode`（对应 `NacosException` 的常量，如 `403` 无权限、`404` 不存在、`500` 服务端错误）+ `message`。

> 注意：不是 0/1，也不是 HTTP 语义。别写 `resultCode == 0`。

### 8.5 各阶段请求类型名（实现时逐个核对，不臆造）

| 阶段 | type | 备注 |
|---|---|---|
| 握手 | `ServerCheckRequest` / `ServerCheckResponse` | unary |
| 握手 | `ConnectionSetupRequest` / `SetupAckRequest` | bi-stream |
| 错误 | `ErrorResponse` | `errorCode` + `message` |
| 配置 | `ConfigQueryRequest` / `ConfigPublishRequest` / `ConfigRemoveRequest` / `ConfigChangeNotifyRequest` / `ConfigBatchListenRequest` | P2 |
| 发现 | `InstanceRequest` / `ServiceQueryRequest` / `SubscribeServiceRequest` / `NotifySubscriberRequest`（及对应 `*Response`） | P3 |

### 8.6 两个「照源码也会读错」的行为（真机核对）

跑到真实 2.4.3 上才确认，两者都无法从常量名直接推出：

**「配置不存在」走失败路径。** `ConfigQueryResponse.CONFIG_NOT_FOUND = 300` 是
**errorCode**，不是 `resultCode`。服务端实际返回 `resultCode=500, errorCode=300`。
只比对 `resultCode` 会让每一次读尚未写入的 key 都抛异常。判定统一走
`ResponseMeta::is_config_not_found()`，两种写法都认。

**`casMd5` 空串表示「不检查」，不是「必须不存在」。**
`ConfigPublishRequestHandler` 用 `StringUtils.isNotBlank(request.getCasMd5())` 才进入
比较分支。因此 Nacos **没有** create-if-absent 原语：空摘要等于跳过整个检查。本客户端
不提供 `create_config`；真要实现只能「先读 md5 再 CAS」，而那两步之间不是原子的。

**删除不存在的配置返回 errorCode 300。** `remove_config` 因此对 300 放行，保持幂等。

### 8.7 写入到可读之间有窗口

publish 返回 200 时新值往往还读不到。链路是「handler 写存储 → 排队 dump → 刷新内存
缓存」，而读走缓存。`config-trace.log` 里同一 key 依次是 `persist|pub`、`pull|not-found`、
`dump|ok`、`pull|ok`，间隔几十毫秒。

这不是客户端的缓存策略问题——官方客户端读同一份缓存，窗口一样存在。调用方应重试
**读**而不是重试**写**，后者可能把一次写重复应用。

### 8.8 推送必须应答（真机发现的第三处）

前两处（§8.6）是「按合理推测写会错」，这一处是「根本没意识到要写」。

Nacos 推送配置变更后，**服务端在等一个 `ConfigChangeNotifyResponse`**。不回，它就记
`Push fail`、把通知放回队列、按 3s→5s→7s→9s 的间隔重推。客户端把每一次重推都当成新变更，
于是改一个配置收到六条通知；`remote-push.log` 里对应的是一串 `Push fail` 和不断变长的间隔。

规则可以概括成一句话：**凡是 `*Request` 形态的服务端下发，都要回一个 `*Response`**。
`ClientDetectionRequest` 和 `ConnectResetRequest` 属于同类，只是它们一眼就能看出是「询问」，
而配置变更推送看起来像纯数据，于是很容易被当成发射后不管。

`protocol::response_type_for()` 集中维护这张表，`handle_push` 在入队**之前**应答——
顺序反了会让一个慢消费者把应答拖过服务端的重试期限，症状仍然是重复通知。

### 8.9 命名推送只带 `serviceInfo`（真机发现的第四处）

`NotifySubscriberRequest` 继承 `AbstractNamingRequest`，看上去推送会带
`serviceName` / `groupName` / `namespace` 三个顶层字段。真机报文不是这样：服务端用
`NotifySubscriberRequest.buildNotifySubscriberRequest(serviceInfo)` 构造，构造器**只设置**
`serviceInfo`，其余字段为 null 且被 Jackson 省略：

    {"headers":{},"requestId":"10",
     "serviceInfo":{"name":"demo-service","groupName":"DEFAULT_GROUP","hosts":[...]},
     "module":"naming"}

按类定义去读顶层字段会得到空 key，每条推送都被丢掉，而且不报任何错。解析改从嵌套
`serviceInfo` 取名字，顶层只作回退；`serviceInfo.name` 还可能是
`groupName@@serviceName`（`getGroupedServiceName()`），两种都要认。namespace 两处都没有，
由连接自身配置的 namespace 补齐——一条连接只属于一个 namespace。缺省值是 `public`：
Nacos 命名侧默认命名空间写作 `public`，配置侧写作 `""`；命名请求若原样发送 `""`，
服务会落进控制台与 HTTP API 都看不到的命名空间。
`NotifySubscriberResponse` 也必须回（§8.8 的规则），否则命名推送同样重投。

### 8.10 一条连接对每个服务只能注册一个实例（服务端模型）

真机上同一客户端注册两个端口到同一服务，第二次把第一次覆盖掉；注销第二个后服务直接变空。
原因不在客户端：`AbstractClient` 用
`ConcurrentHashMap<Service, InstancePublishInfo> publishers` 存注册，键是 `Service`，
不含 ip/port。服务端 `naming-push.log` 里三次推送的 `originalSize` 依次是 1、1、0，
正好对应「注册 → 覆盖 → 清空」。

要得到多实例服务必须开多条连接（多个 client id），`cmd/discovery` 就是这么验证的。
批量注册另有 `BatchInstancePublishInfo` / `BatchInstanceRequest`，本版不实现。

### 8.11 订阅本身会推一次，且推送有合并延迟

`SubscribeServiceRequest` 成功后服务端会立刻排一次推送任务，`naming-push.log` 的
`all delay time` 约 500ms，任务还会合并。因此「一次写对应一条推送」在真机上不成立：
写之后读到的第一条可能仍是订阅时的初始通知。示例 `cmd/discovery` 改为等待**目标状态**
出现，并用一次独立查询核对，而不是数推送条数。

### HTTP 回退（拉伸项）

- 预留 `Transport` trait，首版仅 gRPC；后续可加 HTTP 长轮询实现，不改 L3/L4。
- 注意 HTTP 侧语义不同（配置监听是 **30s 长轮询**，不是服务端推送），不能简单复用 gRPC 的监听模型。

---

## 9. 并发模型

- 使用 `moonbitlang/async` 的**结构化并发**（`with_task_group`）：读泵、推送派发、重连任务都挂在客户端生命周期组内，`close()` 时整组取消，无孤儿任务。
- 写方向**序列化**（单写者或加锁），避免并发写破坏流。
- 回调在独立 inbox 串行执行，不阻塞读泵。
- 所有共享状态（pending 表、监听表、服务视图）由单一所有者或加锁保护。

### 9.1 连接关闭与读泵生命周期（实测限制）

对真实 Nacos 2.4.3 + `moonbitlang/async` 0.22.5 实测后确认：**客户端无法单向让读泵退出**。

- `Connection::close()` → `MuxChannel::close()` → `Tcp::close()` → `IoHandle::close()`：把 fd 从事件循环摘除并关闭，但**不唤醒**正阻塞在该 fd 读上的协程。
- `Task::cancel()` 也不打断已发起的那次读，只是把任务标记为已取消。
- 因此读泵只有在**对端关闭连接**（服务端重启、连接被踢、网络断开）或读返回数据时才会结束；而 `with_task_group` 会一直等它，导致「连过之后 group 退不出来」。

`close()` 因此显式取消 supervisor、心跳和分发三个任务，而不是留个标志等它们自己发现——
supervisor 可能正睡在 30s 的退避里，一个必须返回的 task group 等不起。这四个任务里唯一
不可打断的仍是读泵，因为它阻塞在 socket 读上。

`close()` 另有一处主动唤醒：把 `pushes` / `naming_pushes` 两个队列一并 `close()`，正阻塞在
`next_push` / `next_naming_push` 里的协程会立刻以 `QueueAlreadyClosed` 返回，两个 reader 把它
翻译成 `NacosError::Closed`。这样**业务侧**的阻塞读不必等满 `timeout_ms`；仍不可打断的只有
socket 上的读泵本身。

对使用方式的影响（写进 README 与示例注释）：

1. 客户端定位为**进程级长生命周期对象**，与官方 Java/Go SDK 一致——关掉进程即释放，不需要 join 读泵。
2. 需要「用完就退」的场景（冒烟脚本、一次性工具）用 `timeout` 结束进程，不要依赖 group 自然退出；`cmd/smoke` 就是这么跑的。
3. 单元测试全部离线（不建 socket），CI 不受影响。

后续若要真正支持优雅关闭，需要能对 socket 做 `shutdown(SD_BOTH)`（让阻塞读返回 EOF），或等上游修掉「close 不唤醒等待者」。前者依赖 moonrpc 暴露底层 socket，属于拉伸项，不阻塞 P1–P3。

## 10. 错误处理与可观测性

- 全部公开 API 声明 `raise NacosError`；内部不吞错（除回调，按 §5.5）。
- 关键路径打结构化日志（连接状态变化、重连、redo、推送丢弃、超时）。
- 指标（拉伸项）：pending 数、重连次数、推送处理延迟、请求 P50/P99。

---

## 11. 测试策略

- **单元/快照测试**：端口推导、requestId、超时、CAS 分支、命名请求字段、推送解析、注册表去重、加权选择（固定 roll）、推空保护、key 归一化。
- **协议编解码测试**：字段级 golden 报文往返，逐字段对齐 `alibaba/nacos/api/.../naming/remote/{request,response}`。
- **集成测试**：CI 不依赖外部 Nacos；真机示例需自备 2.4.3。`cmd/discovery` 跑命名闭环，`cmd/naming_reconnect` 跑断电重启。
- **真机冒烟**：`cmd/smoke` 对着真实 Nacos 2.4.3 验证握手全链路（ServerCheck → bi-stream setup → unary → 推送流），输出走 stderr，配合 `timeout` 运行（原因见 §9.1）。
- **CI**：`moon fmt --check`、`moon check`、`moon test`；矩阵 Linux + Windows（macOS runner 容量不足 / setup-moonbit 不支持 Intel Mac，见 workflow 注释）。当前 **179 个用例**全部通过。

---

## 12. 里程碑

| 里程碑 | 内容                 | 完成标志                        | 状态 |
| --- | ------------------ | --------------------------- | --- |
| M0  | 骨架（本文档 + 包结构 + CI） | `moon check` 绿              | 完成 |
| M1  | **P1** 连接/鉴权/关联/重连 | P1 验收全过                     | 完成（含自动重连） |
| M2  | **P2** 配置中心        | P2 验收全过 + 示例可跑              | 完成（§6.5） |
| M3  | **P3** 服务发现        | P3 验收全过 + 示例可跑              | 完成（§7.5） |
| M4  | 打磨                 | 文档、示例、发布 mooncakes.io、通过 CI | 完成：包已发布 0.1.2，独立示例 nacos-greeter-demo 已推送 |

---

## 13. 风险与待确认

| 风险                                         | 影响         | 应对                                                                                          |
| ------------------------------------------ | ---------- | ------------------------------------------------------------------------------------------- |
| ~~`moonrpc` 双向流/自定义 service 语义是否满足 Nacos~~ | ~~可能改传输层~~ | ✅ **已消除**：`net.MuxChannel` 原生支持并发 unary + `open_bidi`/`BidiStream`，形状与 Nacos 2.x 一致（见 §2.1） |
| Nacos proto 字段/类型名细节                       | 编解码错       | 实现前对照官方 proto 逐个核对                                                                          |
| 服务端版本差异（2.x 各小版本）                          | 兼容性        | 首版锁定 2.x 主线，README 标注兼容范围                                                                   |
| 集成测试依赖外部 Nacos                             | CI 不稳定     | CI 仅跑单测；集成测试本地/手动                                                                           |
| ~~迭代内做不完 P1–P3~~                           | ~~交付风险~~   | ✅ 已消除：P1/P2/P3 均完成并真机验证；仅剩拉伸项与 mooncakes.io 发布                                      |

### 已定决策（v0.1 锁定）

| 决策项  | 结论                                                                                                                         | 说明                                                              |
| ---- | -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| 传输   | **`moonbitstack/moonrpc`** 的 **`net.MuxChannel`** + `moonbitlang/async`                                                    | 中层封装已自带多路复用/双流/keepalive，无需自研帧层；`ManagedChannel` 留作 failover 拉伸 |
| 范围推进 | **按阶段推进，每阶段完成即提交**（P1 → P2 → P3），不做一次性范围冻结                                                                                 | 允许 P3 拉伸项按时间裁剪                                                  |
| 鉴权   | **首版支持用户名/密码登录 + token 自动刷新**（未配置则跳过）                                                                                      | 真实部署常开鉴权，工程量可控                                                  |
| 持久实例 | **已实现**：`ephemeral=false` 走 `PersistentInstanceRequest`，不参与重放，注销走同类请求                                                    | 服务端持久化存储 + 服务端健康检查，`scripts/e2e_persistent.sh` 覆盖                |
| 快照   | **内存快照兜底 + 可选磁盘快照**                                                                                                        | 落盘为显式调用，不改变默认路径；格式测试覆盖转义/消毒                             |
| 命名   | 保持 `moon-nacos-client` / `NotYourD3/moon-nacos-client`；代码标识符遵循 MoonBit 惯例 **snake_case、小写 `id`**（`request_id` / `data_id`） | 与 `moonbitlang/core` 风格一致                                       |
| 目标平台 | `native`                                                                                                                   | 网络长连接最完整                                                        |

### 与既有生态的定位差异

- **不是服务框架**：`moonzero` 一类项目自带 etcd/consul/redis 注册中心，本项目是对接既有
  Nacos 部署的**客户端**，两者形态不同，互不替代。
- **不是玩具实现**：能力范围对标 `nacos-sdk-go` / `nacos-sdk-nodejs`，目标是能被真实服务依赖。
- **不碰服务端**：Nacos 是第三方系统，本项目只实现其客户端协议，不做控制台、存储或集群。
- **同一类工作的常见形态**：Kafka / NATS 异步客户端、MQTT 客户端、数据库驱动都属于把成熟
  系统的协议接进新语言生态——这是本项目所处的位置。

---

## 附：本文档与代码的关系

- 本文是**实现依据**；实现中若发现设计需调整，先改本文再改码。
- `types/` 的公开类型一经确定应保持稳定，变更需同步更新本文件与 `.mbti`。
