# moon-nacos-client 设计文档（v0.1 · 待审阅）

> 状态：**草案，待审阅**。本文先定架构与框架，再给出 P1/P2/P3 的具体设计规则与验收标准。  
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

### 5.2 连接建立序列

1. 解析地址 → 建立到 gRPC 端口的连接。
2. 开启**双向流**（Nacos 的请求/推送复用同一流）。
3. 发送 `ConnectionSetupRequest`（携带客户端版本、labels、abilities）。
4. 等待 `ConnectionSetupResponse`；成功才进入 `Ready`，否则 `NacosError::Transport` 并重试。
5. `Ready` 后启动**推送读取泵**（见 §5.5）。

> ⚠️ 待核实：`ConnectionSetupRequest/Response` 的具体字段名与 ability 取值，实现前对照 `nacos-api` 官方 proto。

### 5.3 鉴权（可选，按服务端是否开启）

- 若配置了 `AuthConfig`：先走 HTTP 登录接口拿 `accessToken` 与 `tokenTtl`。
- 后续每个请求在 envelope `headers` 注入 token；token 接近过期（如剩余 < 10%）时**单飞刷新**（并发请求共享一次刷新）。
- 登录失败 → `NacosError::AuthFailed`；未配置鉴权则跳过。

### 5.4 请求/响应关联

- 每个请求生成**唯一 `requestId`**（单调递增 + 随机前缀，避免进程内碰撞）。
- 发送前登记 `pending[requestId] = 等待者(oneshot)`。
- 读取泵收到响应 → 按 `requestId` 命中等待者 → 唤醒；无匹配则丢弃并记日志。
- 每个请求带**超时**（默认 5s，可配）；超时则移除 pending 并返回 `NacosError::Timeout`。

### 5.5 推送读取泵与派发

- 单条读循环（避免多读竞争），把报文分两类：
  - 有 `requestId` 且命中 pending → 响应路径（§5.4）。
  - 带推送类型（配置变更 / 实例列表）→ 派发到 L3 的监听/订阅回调。
- **回调隔离**：回调不阻塞读循环——投入独立任务/inbox，串行执行单个监听者，失败只记日志不外抛。

### 5.6 重连与 redo

- 连接断开 → 状态 `Disconnected`，指数退避重连（base 200ms，上限 30s，加抖动）。
- 重连成功 → `Ready` 后执行 **redo**：
  - 重新注册所有 `ephemeral` 实例；
  - 重新订阅所有配置监听与服务订阅。
- redo 通过 L3 注册的「redo 钩子」完成（L1 不认识业务语义）。

### 5.7 关闭语义

- `close()`：停止读取泵 → 取消所有 pending（返回 `Closed`）→ 关闭连接 → 触发所有 redo 钩子失效。
- 关闭后任何 API 调用返回 `NacosError::Closed`。

### 5.8 P1 验收标准

- [ ] 能连上本地 Nacos 2.x，`connect()` 成功，`close()` 释放干净。
- [ ] 请求超时、连接失败、鉴权失败分别映射到对应 `NacosError`。
- [ ] 拔网/重启 Nacos 后能自动重连并 redo（日志可证）。
- [ ] 单测覆盖：端口推导、requestId 生成唯一性、超时移除 pending、重连退避序列（用假时钟/假连接）。


## 7. P3 详细设计 —— 服务发现

### 7.1 API 与语义

- `register_instance` / `deregister_instance`：注册/注销实例；`ephemeral=true` 时随机连接断开由服务端清理、重连后 redo。
- `get_all_instances`：返回该服务全部实例（可按 group、clusters 过滤）。
- `select_instances`：`healthy=true` 时只返回健康实例（并可叠加 enabled 过滤）。
- `select_one_healthy_instance`：在健康且 `enabled && weight>0` 的实例中**加权随机**选一个；无可用返回 `None`。
- `subscribe`：订阅服务实例列表；推送变更时回调 `Array[Instance]`；推空保护见 §7.3。

### 7.2 实例模型规则

- `ephemeral` 默认 `true`；持久实例由服务端健康检查维护，生命周期不绑连接。
- `weight` 默认 1.0；`weight<=0` 视为不参与负载均衡。
- `metadata` 原样透传（用于按版本/zone 等自定义路由，首版不做规则引擎）。
- `cluster_name` 默认 `"DEFAULT"`。

### 7.3 本地服务视图与推空保护

- 订阅后维护 `service → last known instances`。
- **推空保护**：收到空列表时，默认**忽略**（保留上次非空视图）并记告警；可通过 `allow_empty=true` 关闭保护。
- 视图是「最后已知」，非权威；重连后重新拉取。

### 7.4 负载均衡规则

- 加权随机：`P(i) = weight_i / Σweight`；候选集先过滤 `healthy && enabled && weight>0`。
- 随机源可注入（测试用确定性序列）。

### 7.5 P3 验收标准

- [ ] 注册实例后，另一个 `NamingClient` 能立即 `get_all_instances` 看到。
- [ ] 停掉一个实例，健康实例列表在预期时间内更新（含推送）。
- [ ] `select_one_healthy_instance` 在固定权重/随机种子下分布可验；全部不健康返回 `None`。
- [ ] 推空保护生效（空推送不清空视图）。
- [ ] 重连后实例自动重注册、订阅自动恢复。

---

## 8. 协议层要点（L2）

- 报文统一为 **envelope**：`headers(Map)` + `requestId` + `module`（"Config"/"Naming"）+ `payload(bytes)`。
- `headers` 关键项：`type`（payload 的具体请求类型名）、`Client-Version`、鉴权 token、以及 Nacos 要求的 ability 字段。
- payload 为具体请求的 **protobuf** 编码；编解码基于 `moonrpc` 的 protobuf 运行时。
- 响应同理；服务端错误通过 `headers`/错误响应体表达，映射为 `NacosError::ServerError`。
- **所有具体请求类型名与字段以 `nacos-api` 官方 proto 为准**（实现前逐一核对，本文不臆造字段）。

### HTTP 回退（拉伸项）

- 预留 `Transport` trait，首版仅 gRPC；后续可加 HTTP 长轮询实现，不改 L3/L4。

---

## 9. 并发模型

- 使用 `moonbitlang/async` 的**结构化并发**（`with_task_group`）：读泵、推送派发、重连任务都挂在客户端生命周期组内，`close()` 时整组取消，无孤儿任务。
- 写方向**序列化**（单写者或加锁），避免并发写破坏流。
- 回调在独立 inbox 串行执行，不阻塞读泵。
- 所有共享状态（pending 表、监听表、服务视图）由单一所有者或加锁保护。

---

## 10. 错误处理与可观测性

- 全部公开 API 声明 `raise NacosError`；内部不吞错（除回调，按 §5.5）。
- 关键路径打结构化日志（连接状态变化、重连、redo、推送丢弃、超时）。
- 指标（拉伸项）：pending 数、重连次数、推送处理延迟、请求 P50/P99。

---

## 11. 测试策略

- **单元/快照测试**：端口推导、requestId、超时、CAS 分支、LB 加权随机（固定种子）、推空保护、key 归一化。
- **协议编解码测试**：用官方 proto 构造的 golden 报文做往返测试。
- **集成测试**：`cmd/main` 跑通「连本地 Nacos → 注册实例 → 订阅 → 发布/监听配置」；CI 用 docker 起 Nacos（或在 README 标注需自备）。
- **CI**：`moon fmt --check`、`moon check --target all`、`moon test --target all`（三平台）。

---

## 12. 里程碑

| 里程碑 | 内容                 | 完成标志                        |
| --- | ------------------ | --------------------------- |
| M0  | 骨架（本文档 + 包结构 + CI） | `moon check` 绿              |
| M1  | **P1** 连接/鉴权/关联/重连 | P1 验收全过                     |
| M2  | **P2** 配置中心        | P2 验收全过 + 示例可跑              |
| M3  | **P3** 服务发现        | P3 验收全过 + 示例可跑              |
| M4  | 打磨                 | 文档、示例、发布 mooncakes.io、通过 CI |

---

## 13. 风险与待确认

| 风险                                         | 影响         | 应对                                                                                          |
| ------------------------------------------ | ---------- | ------------------------------------------------------------------------------------------- |
| ~~`moonrpc` 双向流/自定义 service 语义是否满足 Nacos~~ | ~~可能改传输层~~ | ✅ **已消除**：`net.MuxChannel` 原生支持并发 unary + `open_bidi`/`BidiStream`，形状与 Nacos 2.x 一致（见 §2.1） |
| Nacos proto 字段/类型名细节                       | 编解码错       | 实现前对照官方 proto 逐个核对                                                                          |
| 服务端版本差异（2.x 各小版本）                          | 兼容性        | 首版锁定 2.x 主线，README 标注兼容范围                                                                   |
| 集成测试依赖外部 Nacos                             | CI 不稳定     | CI 仅跑单测；集成测试本地/手动                                                                           |
| 迭代内做不完 P1–P3                               | 交付风险       | P1/P2 优先；P3 的拉伸项可裁剪                                                                         |

### 已定决策（v0.1 锁定）

| 决策项  | 结论                                                                                                                         | 说明                                                              |
| ---- | -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| 传输   | **`moonbitstack/moonrpc`** 的 **`net.MuxChannel`** + `moonbitlang/async`                                                    | 中层封装已自带多路复用/双流/keepalive，无需自研帧层；`ManagedChannel` 留作 failover 拉伸 |
| 范围推进 | **按阶段推进，每阶段完成即提交**（P1 → P2 → P3），不做一次性范围冻结                                                                                 | 允许 P3 拉伸项按时间裁剪                                                  |
| 鉴权   | **首版支持用户名/密码登录 + token 自动刷新**（未配置则跳过）                                                                                      | 真实部署常开鉴权，工程量可控                                                  |
| 持久实例 | **列为拉伸项**（首版聚焦 ephemeral）                                                                                                  | ephemeral 覆盖绝大多数场景                                              |
| 快照   | **首版内存快照**（不落盘）                                                                                                            | 简单、可测；文件持久化列为拉伸                                                 |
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
