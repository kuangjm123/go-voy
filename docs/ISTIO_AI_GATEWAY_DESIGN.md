# Istio/xDS 与 AI Gateway 模块设计（提案）

> 状态：设计草案，尚未实现  
> 日期：2026-12-11  
> 适用代码：当前 go-voy 静态 HTTP/1.1 + TCP Proxy 骨架  
> 本文目标：给出可实施的模块边界、配置契约、请求链路、改造点和阶段验收标准，而不是把“接入 Istio”简单等同于“增加一个包”。

---

## 0. 结论先行

建议采用以下方案：

1. **首版使用 v3 SotW ADS 双向 gRPC 流**，在一个逻辑配置平面上承载 RDS、CDS、SDS 和 AI 自定义资源；先不做 Delta xDS。
2. **LDS、EDS 首版可以不做**：
   - Listener 和 HCM 仍由本地 Bootstrap 创建；
   - 外部 AI 厂商的 endpoint 直接内嵌在 CDS 的 `load_assignment` 中；
   - 自建模型实例后续再接 EDS。
3. **不要把这些 AI 自定义资源直接交给原生 istiod 下发**。Istio 的 `EnvoyFilter` 能修改 Istio 已生成的 Envoy 配置，但不等于 istiod 会成为任意自定义 TypeURL 的通用 ADS 配置库。首版应实现独立的 `aigw-control-plane`，复用 xDS/ADS 协议；需要时与 Istio 部署在同一个网格中，而不是 fork istiod。
4. **`pkg/istio` 只负责 Istio/xDS 集成的启动与生命周期**，不要把鉴权、计费、限流、模型路由都塞进这个包。通用 xDS 客户端、AI 领域逻辑、策略存储和上报客户端应分开。
5. 真正落地前必须补齐四项数据面基础能力：
   - 已知连接池/请求清理/写失败处理等 P0 正确性问题；
   - 路由和 Cluster 的安全热更新；
   - 上游 HTTPS/TLS；
   - 对 AI 业务非常重要的 SSE/流式响应，以及在客户端断开时的资源释放和结算。
6. **UsageReport 与 BillingEvent 都采用“至少一次投递 + 幂等消费”**，不要承诺网络层 exactly-once。PostgreSQL 账务表由控制面独占写入；数据面通过事件上报，不直接和控制面双写账务。

推荐的首版形态是：

```text
静态 Listener/HCM + 动态 RDS/CDS/SDS + AI 自定义资源
                 +
VirtualKey 鉴权 + 模型路由 + ProviderPool/Fallback
                 +
Redis 限流/配额预留 + Usage/Billing 异步上报
```

---

## 1. 目标、非目标与资源取舍

### 1.1 目标

- 控制面能够动态更新请求路径、模型路由、重试/超时、AI 厂商上游、密钥和策略。
- 配置错误不能覆盖最后一份可用配置；控制面断连后数据面继续用 last-known-good 配置服务。
- 支持团队/成员/VirtualKey 归属、模型权限、ProviderPool、多密钥选择、429/5xx 切换链、QPM/TPM/并发和日/月额度。
- 调用审计和账务事件可关联、可重试、可幂等消费，默认不记录 prompt、响应正文和真实密钥。
- 保留现有静态配置模式，静态和动态模式可以分别测试。

### 1.2 首版非目标

- 不实现完整 Istio 控制面、Sidecar 注入、服务发现或流量治理能力。
- 不做 Delta xDS、VHDS、SRDS、RTDS、ECDS。
- 不让数据面直接写控制面的账单流水表。
- 不在首版支持所有厂商的私有 API；先定义 OpenAI 兼容的 `/v1/chat/completions` 适配，再按厂商增加 adapter。
- 不在首版把所有团队的全部 VirtualKey 广播给所有节点。

### 1.3 初定资源的落地建议

| 资源/通道 | 首版决策 | 说明 |
|---|---|---|
| LDS | **暂缓** | 保留静态 Listener/HCM，减少 socket 重绑定和连接排空改造 |
| RDS | **实现** | 路径、模型路由、pool/fallback/policy 引用、重试和超时 |
| CDS | **实现** | 厂商 Cluster、endpoint、连接池、TLS/secret 引用和 AI 扩展元数据 |
| EDS | **暂缓** | 首版 CDS 内嵌 endpoint；自建模型动态实例后续实现 |
| SDS | **实现** | TLS 证书/CA，以及通过 `GenericSecret` 下发的厂商密钥 |
| 六类 AI 自定义资源 | **实现** | 使用独立 proto 和独立 TypeURL |
| ADS DiscoveryRequest | **实现** | 订阅、version/nonce、ACK/NACK、重连和 warming |
| UsageReport | **实现** | 批量异步 gRPC 或 MQ，统一 Reporter 接口 |
| BillingEvent | **实现** | 独立 RPC/topic、独立队列，携带预扣/结算/释放事件 |
| Redis/PostgreSQL 凭证 | **本地启动配置** | 不通过 xDS；按进程职责分配，见第 8 节 |

---

## 2. 当前代码基线与关键缺口

当前仓库不是“已有 xDS，只差接资源”的状态。以下差距会直接决定实施顺序。

| 当前实现 | 位置 | 对新模块的影响 |
|---|---|---|
| `pkg/xds` 只有 TypeURL、Cache、Watcher/Client 接口，没有 gRPC、ACK/NACK | `pkg/xds/xds.go:1-112` | 需要真正的 ADS client 和协议状态机 |
| `dynamic_resources` 只有配置形状，`ADSConfig` 还复用了不适合此处的 `TypedConfig` | `pkg/config/config.go:88-134` | 需要可执行的 ADS/TLS/重连/超时配置，并修正启动配置解码 |
| `/ready` 只检查 draining，不表示初始 xDS 配置已同步 | `pkg/server/server.go:74-82` | 需要把 warming/required resources 纳入 readiness |
| 静态 Listener 和 Cluster 在 `server.New` 中一次性构建 | `pkg/server/server.go:40-83` | 需要把动态装配从启动流程中抽出来复用 |
| HCM 明确拒绝“只有 RDS、没有静态 route_config” | `pkg/server/server.go:196-214` | 需要 RDS 配置名、动态 RouteProvider 和 warming |
| Router Filter 固定捕获一个 `*router.Provider` | `pkg/server/server.go:216-225`、`pkg/router/router.go:48-58` | 需要原子替换 Provider，且每个请求固定使用一个快照 |
| Router 在 `DecodeHeaders` 就完成路由匹配 | `pkg/router/router.go:62-86` | JSON body 中的 `model` 此时不可用，模型路由必须延后到 body 完整后 |
| Router 只支持一个 Cluster 内重试 | `pkg/router/router.go:106-220` | Fallback 要扩展成跨 pool/cluster/credential 的 attempt plan |
| `ClusterManager.AddOrUpdate` 替换后立即关闭旧 Cluster | `pkg/upstream/cluster_manager.go:27-41` | 动态更新可能中断在途请求，需要 retiring/drain |
| Listener 更新先关旧 Listener 再绑定新地址 | `pkg/listener/listener.go:257-280` | 这是首版暂缓 LDS 的原因之一 |
| HCM 整包解析请求、整包生成响应 | `pkg/hcm/conn_manager.go:62-110`、`118-171` | 无法提供真正的流式 AI 响应 |
| HTTP Filter 是同步、整包、Continue/Stop 两态 | `pkg/http/filter.go:9-52`、`155-213` | 异步限流可通过短同步调用实现，流式/暂停恢复需要扩展 |
| 上游 pool 和 Router 都读取完整响应 body | `pkg/upstream/host.go:133-176`、`pkg/router/router.go:178-186` | SSE 会积压到请求结束，首 token 时延不可接受，且当前没有上游响应大小上限 |
| 上游 pool 的 `slots` 在 idle 复用路径存在槽位泄漏 | `pkg/upstream/host.go:62-91`、`115-130` | `max_connections=1` 时归还连接后的下一请求也可能等待超时；这是新功能前必须修复的 P0 正确性问题 |
| 上游只用 `net.Dialer` 建 TCP 连接 | `pkg/upstream/host.go:94-113` | `https://` 厂商 base_url 无法工作，必须增加 TLS/SNI/证书校验 |
| 域名 endpoint 被解析成 IP 后，dial address 与原始 authority 没有分离保存 | `pkg/upstream/cluster.go:74-115` | 厂商 Host/SNI 不能可靠推导，需要在编译后的 Cluster/Host 中显式保留 |
| `StreamInfo` 只有最终状态，没有 AI usage/identity/attempt 明细 | `pkg/streaminfo/streaminfo.go:10-38` | 需要 AI 请求级记录，不建议无限扩充通用 StreamInfo |
| HCM 先写访问日志，再销毁 Filter | `pkg/hcm/conn_manager.go:154-171` | Usage 可在 Filter `OnDestroy` 汇总，但必须保证只发一次且能覆盖本地响应 |
| Router 用 `context.Background()` 创建上游总超时，没有下游 stream cancel 上下文 | `pkg/router/router.go:122-127`、`pkg/http/filter.go:106-114` | 客户端断开无法及时取消厂商请求，需要把连接/stream context 贯穿 HCM、Filter 和每次 upstream attempt |
| 下游写失败后 `handleRequest` 仍可能返回 keep-alive，`OnData` 也可能继续处理已缓冲的流水线请求 | `pkg/hcm/conn_manager.go:95-105`、`158-198` | 已断开的客户端可能继续触发新的 AI 调用和费用，必须在写失败后立即停止后续处理 |
| Filter 实例的 Destroy 在正常路径末尾调用，而不是创建后立即 defer | `pkg/hcm/conn_manager.go:142-170` | 配额/并发/上报资源需要无条件清理，不能依赖所有扩展都不 panic |
| 失败路径的 `StreamInfo.Attempts` 是配置上限而非真实执行次数，中间响应也未保留 | `pkg/router/router.go:188-219` | Billing 必须使用 Router 内实际记录的 `AttemptReport[]`，不能由最终 Attempts 推算成本 |

另外，标准 Envoy `Cluster` 没有一个通用的 `base_url` 字段。建议 CDS 的标准字段表达 address/port/pool/TLS，AI 专属信息放在：

```text
Cluster.metadata.filter_metadata["go_voy.aigw"]
```

其中使用自定义 `ProviderClusterConfig`，携带 `base_url`、`api_style` 等字段。不要把一段非标准 YAML 强行当成标准 Envoy CDS proto。

同样，**标准 RDS 不会解析 JSON body 中的 `model`**。模型到 pool/upstream model 的映射以及 policy 引用，应作为 go-voy 的 RDS typed extension/metadata 解码，由 AI Filter 和 Attempt Planner 执行；普通 path/header 匹配仍复用标准路由结构。

---

## 3. 总体架构与进程边界

```mermaid
flowchart LR
    subgraph CP[aigw-control-plane：独立进程]
        CFG[配置/API 或 CRD Controller]
        SNAP[按节点生成并校验 Snapshot]
        ADS[ADS SotW Server]
        USAGE[Usage Ingestor]
        BILL[Billing Consumer / Ledger]
        PG[(PostgreSQL)]
        CFG --> SNAP --> ADS
        USAGE --> PG
        BILL --> PG
    end

    subgraph DP[govoy：数据面进程]
        BOOT[本地 Bootstrap]
        XCLIENT[ADS Client + Resource Coordinator]
        RS[不可变 Runtime Snapshot]
        FILTERS[AI HTTP Filters]
        ROUTER[router + Attempt Planner]
        UP[upstream + TLS/ConnPool]
        POLICY[Redis Policy Engine]
        REPORT[Usage/Billing Reporters]
        OUTBOX[有界重试队列/本地 Outbox]

        BOOT --> XCLIENT
        XCLIENT --> RS --> FILTERS --> ROUTER --> UP
        FILTERS --> POLICY
        FILTERS --> REPORT --> OUTBOX
        ROUTER --> REPORT
    end

    ADS <-- "mTLS ADS：配置 + ACK/NACK" --> XCLIENT
    REPORT -- "UsageReport：独立 RPC/MQ" --> USAGE
    REPORT -- "BillingEvent：独立 RPC/MQ" --> BILL
    POLICY <-- "原子限流/预扣/并发 Lease" --> REDIS[(Redis)]
    UP --> AI[AI 厂商或自建模型]
```

### 3.1 控制面职责

- 保存团队、成员、VirtualKey、模型路由、ProviderPool、策略和价格的权威配置。
- 按节点身份生成最小必要配置，不能按节点自报的 tenant 无条件放权。
- 做跨资源引用校验、版本生成和 ADS 推送。
- 消费 UsageReport，形成审计和调用明细。
- 消费 BillingEvent，以 `event_id`/`reservation_id` 幂等完成预扣、结算、释放、解冻和流水入账。
- 处理过期 reservation、崩溃节点遗留的并发 lease 和账务对账。

### 3.2 数据面职责

- 用本地 Bootstrap 建立 Listener/HCM，连接 ADS、Redis 和上报端点。
- 把动态资源编译成不可变运行时对象，失败时保留 last-known-good。
- 在请求路径完成鉴权、模型解析、权限检查、限流/配额预留、pool 选择和 fallback。
- 在上游请求发出前注入本次 attempt 对应的厂商密钥，绝不把客户端 VirtualKey 原样转发给厂商。
- 在请求结束时释放并发、结算/释放预留，并异步上报 usage 和 billing 事件。

---

## 4. 推荐目录与依赖方向

```text
api/aigw/v1/
  config.proto                    六类自定义配置资源及 AI 扩展元数据
  report.proto                    UsageReport / BillingEvent / ACK

pkg/xds/
  xds.go                          保留通用 TypeURL/Cache 定义
  ads/client.go                   SotW ADS 流、重连、version/nonce
  ads/state.go                    每 TypeURL 的订阅与 ACK/NACK 状态
  decode/envoy.go                 Envoy proto -> 内部 DTO
  decode/aigw.go                  AI proto -> 内部 DTO
  coordinator.go                  staging、依赖、warming、last-known-good

pkg/istio/
  config.go                       本地 Istio/ADS 启动配置
  module.go                       Start/Close，组装 ADS client 和 coordinator

pkg/aigw/
  config.go                       AI 领域 DTO，不包含 YAML/proto 传输细节
  snapshot.go                     不可变 AI RuntimeSnapshot，atomic.Pointer 替换
  model.go                        model 提取、模型映射、权限判断
  provider.go                     ProviderPool、target/credential 选择
  fallback.go                     跨 provider/cluster 的 attempt plan
  usage.go                        AIUsage、AttemptRecord、价格版本等请求记录

pkg/filter/http/aigw/
  filter.go                       VirtualKey -> model -> policy -> usage 编排
  factory.go                      注入 snapshot、policy engine、reporters

pkg/policy/
  limiter.go                      QPM/TPM/并发接口和本地实现
  quota.go                        Reserve/Settle/Release 接口
  redis.go                        Redis Lua 原子实现、lease 和故障策略

pkg/report/
  reporter.go                     Usage/Billing 接口、批量、重试
  grpc.go                         首版 gRPC reporter
  outbox.go                       有界持久队列；MQ 后续实现同一接口

cmd/aigw-control-plane/           可选的参考控制面进程
pkg/controlplane/                 参考控制面的 snapshot/ADS/ingest/ledger
```

依赖方向应保持：

```text
api / config DTO
       ↓
xds decoder / aigw domain
       ↓
istio module / HTTP filters / policy / report
       ↓
server 组装

router 不 import istio、controlplane 或 report；
aigw 不反向依赖 hcm；
控制面不依赖数据面 HTTP Filter。
```

`pkg/istio` 是集成门面，不是所有业务代码的归宿。即使未来移除 Istio 部署模式，AI 数据面和上报逻辑仍应可独立运行。

---

## 5. 控制面到数据面：ADS 配置平面

### 5.1 协议选择

首版只实现：

```text
envoy.service.discovery.v3.AggregatedDiscoveryService/
    StreamAggregatedResources
```

即 **SotW ADS**，使用 `DiscoveryRequest` / `DiscoveryResponse`。建议基于：

- `google.golang.org/grpc`
- `github.com/envoyproxy/go-control-plane` 的 Envoy proto
- 参考控制面可使用 `SnapshotCache` 管理标准资源；自定义资源可复用 `LinearCache` 的订阅/版本机制，但必须增加全量响应适配或自定义 `FullStateCache`，再用 `MuxCache` 按 TypeURL 分流

`LinearCache` 支持 opaque resources，但它的默认 SotW 行为不能自动等同于第 5.4 节约定的“每次返回权威全量集合”。如果采用该全量删除约定，控制面必须用 `FullStateCache`/响应适配真正返回全量；否则应改为 Delta ADS 或显式 tombstone，不能让客户端和服务端对删除语义各执一词。

不要自写一套“长得像 xDS”的 JSON 长连接协议，否则 version、nonce、重连和资源删除语义会重复踩坑。

### 5.2 每个 TypeURL 独立维护状态

即使共享一条 ADS stream，以下状态仍按 TypeURL 分开：

```go
// 仅表示职责，不要求机械照抄接口。
type subscriptionState struct {
    TypeURL          xds.TypeURL
    ResourceNames    []string
    LastACKVersion   string
    LatestNonce      string
    LastNACK         string
    Warming          bool
}
```

客户端行为：

1. 首个请求携带 `node.id`、`node.cluster` 和必要的 node metadata。
2. CDS 和 AI 自定义根资源首版使用 wildcard 订阅；RDS 按本地 HCM 配置的 route name 订阅；SDS 按已发现的 secret reference 动态订阅。
3. 每个响应都检查 TypeURL、Any 内类型、资源名重复、版本和 nonce。
4. 解码、schema 校验或编译失败时发送 NACK：
   - `version_info` 保持最后一次 ACK 的版本；
   - `response_nonce` 指向被拒绝的响应；
   - `error_detail` 只包含安全错误信息，不包含 secret 或完整配置。
5. 资源可用并完成本地编译/切换后 ACK；依赖未齐时进入 warming，不能把“收到 Any”当作“配置已生效”。
6. 断线采用指数退避加 jitter 重连。新流不复用旧 nonce，但保留各类型 last ACK version；已有运行配置继续服务。
7. 所有回调单线程串行化或进入同一 coordinator 队列，禁止多个资源回调并发修改同一 staging 状态。

> 注意：标准 xDS 的 ACK 表示资源通过验证且客户端有意应用，并不保证所有依赖已经全局生效。go-voy 可以尽量做到“编译并切换后 ACK”，但仍需要 warming/config status 表达跨资源依赖，不能把 ADS 当成跨 TypeURL 的分布式事务。

### 5.3 标准资源映射

| 类型 | TypeURL | go-voy 落地对象 |
|---|---|---|
| RDS | `type.googleapis.com/envoy.config.route.v3.RouteConfiguration` | `config.RouteConfig` -> `router.Provider` |
| CDS | `type.googleapis.com/envoy.config.cluster.v3.Cluster` | `config.Cluster` + AI `ProviderClusterConfig` |
| EDS（后续） | `type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment` | `Cluster.UpdateHosts`，而不是重建整个 Cluster |
| SDS | `type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret` | 只读 `SecretStore`，按名称和版本原子替换 |
| LDS（后续） | `type.googleapis.com/envoy.config.listener.v3.Listener` | `listener.ListenerConfig`，需要热更新和 drain 后才启用 |

转换应直接发生在 proto -> Go DTO，**不要先转成 YAML 再解析**。当前 `Watcher.OnUpdate(Update)` 没有返回应用错误，也不足以表达 nonce 和动态订阅变化，应替换为能向 ADS client 返回 apply 结果的内部契约。静态与动态资源还要有明确 ownership，CDS/LDS 全量更新不能误删本地静态资源。

当前 `config.*` DTO 可复用字段，但应补充：

- Cluster 的 endpoint 是内嵌还是 EDS 引用；
- TLS context、SNI、CA/client certificate secret reference；
- HTTP 连接池限制和协议选项；
- AI `base_url`、`api_style` 等 metadata；
- RDS 中 `provider_pool`、`fallback_policy`、`rate_limit_policy`、`quota_policy` 等 AI action。

### 5.4 六类 AI 自定义资源

建议 proto package 为 `govoy.aigw.v1`，TypeURL 如下：

| 资源 | TypeURL 后缀 | 关键字段与约束 |
|---|---|---|
| TeamMemberConfig | `govoy.aigw.v1.TeamMemberConfig` | `name`、`team_id`、`member_id`、`role`、`status`；团队/成员 ID 使用稳定 ID，不用显示名 |
| VirtualKeyConfig | `govoy.aigw.v1.VirtualKeyConfig` | `name`、`key_id`、`verifier`、`team_id`、`member_id`、`status`、allowed models/routes、policy refs |
| ProviderPool | `govoy.aigw.v1.ProviderPool` | targets：`cluster`、`credential_secret`、weight、enabled models；LB 策略和冷却配置 |
| FallbackPolicy | `govoy.aigw.v1.FallbackPolicy` | 429/指定 5xx/connect/timeout 触发条件、target chain、max attempts、总超时、per-try timeout |
| RateLimitPolicy | `govoy.aigw.v1.RateLimitPolicy` | key/team/member/model/provider scope，QPM、TPM、并发、Redis/local 模式、故障策略 |
| QuotaPolicy | `govoy.aigw.v1.QuotaPolicy` | 日/月 token 或金额额度、时区、hard/soft、预留上限、故障策略 |

完整 TypeURL 示例：

```text
type.googleapis.com/govoy.aigw.v1.VirtualKeyConfig
```

#### VirtualKey 不明文下发

- 请求中的 VirtualKey 应是高熵随机 token，由 `key_id + secret` 组成或能解析出 `key_id`。
- `VirtualKeyConfig` 只携带不可逆 verifier。优先使用 HMAC-SHA256，HMAC key 通过 SDS 下发；比较使用常量时间比较。
- 数据面索引 `key_id`，不保存明文 VirtualKey，不把 verifier 输出到 Admin 或日志。
- `DISABLED` 和权限收紧应在配置切换后立即影响新请求；在途请求继续使用其开始时的快照。

#### 自定义资源的删除语义

标准 SotW 对非 LDS/CDS 资源的删除通常依赖父资源引用变化，而这里的六类资源又是根订阅。首版需在自定义协议中明确：

- 这些类型采用 wildcard 订阅；
- 每个响应是该节点此 TypeURL 的**权威全量集合**；
- 客户端整体替换 staging 中对应集合，未出现的资源在新快照切换后删除；
- 仍被引用的 secret/policy 不得提前销毁。

这是 go-voy 自定义类型的明确约定。后续如果全量 VirtualKey 推送成为性能瓶颈，再升级 Delta ADS 或按节点/租户分片，不能悄悄沿用不明确的删除行为。

### 5.5 依赖、顺序与原子切换

ADS 能排序，但不能自动保证跨资源原子性。控制面按 make-before-break 推送：

```text
新 SDS secret / 新 CDS（含新 endpoint）
              ↓
新 ProviderPool / Policy / TeamMember / VirtualKey
              ↓
新 RDS（开始引用上述资源）
              ↓
确认新配置可用后，删除旧 RDS 引用、旧 pool、旧 CDS 和旧 secret
```

数据面 coordinator：

1. 把更新放入 staging，不直接逐条修改活跃 filter。
2. 构建依赖图：route -> pool -> cluster -> endpoint/TLS/secret，以及 key -> policy。
3. 所有必需依赖就绪后，编译一份新的不可变 `RuntimeSnapshot`。
4. 先准备新 Cluster/连接池，再用一次 atomic swap 发布 AI 配置和 RouteProvider。
5. 请求开始时抓取一次 snapshot，本次请求不在中途混用两个版本。
6. 旧 Cluster/secret/provider 标记 retiring，等待在途请求结束或超过安全宽限期后再关闭。

缺少依赖时保持 warming 和旧配置；出现明确非法引用时 NACK。Admin 至少暴露每类资源的 last ACK version、last NACK、warming 原因和当前 active generation。

### 5.6 SDS 与密钥边界

- 厂商 API key 使用 `Secret.GenericSecret`，由 `ProviderPool.target.credential_secret` 引用。
- mTLS 证书、私钥和 CA 使用标准 SDS TLS certificate/validation context。
- ADS 自身启动所需的证书、Redis/PG 凭证必须在本地 Bootstrap 或环境变量中就绪，不能反过来等待 SDS，否则形成启动循环。
- secret 只在 `SecretStore` 和构建上游请求的瞬间使用；`config_dump`、错误、metrics label、UsageReport、BillingEvent 都必须脱敏。
- secret 轮换使用同名新版本原子替换；已构建但尚未发送的 attempt 使用哪个版本必须固定，重试可重新读取新版本；
- TLS 证书或信任根更新后，新握手必须使用新版本；旧 idle TLS 连接要按代际关闭或排空，避免无限沿用旧证书。
- 不允许把真实厂商 key 放到 CDS metadata、RDS `request_headers_to_add` 或普通自定义资源中。

---

## 6. 数据面请求链路

### 6.1 HTTP Filter 顺序

首版可由一个 `go_voy.filters.http.aigw` Filter 编排多个内部阶段，避免一次新增六个 Filter 造成顺序难以维护；Router 仍放最后：

```yaml
http_filters:
  - name: go_voy.filters.http.aigw
  - name: envoy.filters.http.router
```

请求处理顺序：

```text
HCM 完整收到 headers/body（当前实现）
  ↓
1. 提取并验证 VirtualKey，得到 team/member/key identity
  ↓
2. 按 Content-Type 和 API adapter 解析 model；校验模型/路径权限
  ↓
3. 固定本次 RuntimeSnapshot，解析 route、pool、fallback、limit、quota 引用
  ↓
4. QPM/并发检查；按估算 token 做 TPM 和 quota 预留
  ↓
5. Router 按 attempt plan 选择 provider target + credential + cluster + host
  ↓
6. 删除下游 Authorization，注入该 attempt 的厂商认证，发送上游请求
  ↓
7. 记录每次 attempt；按 429/5xx/网络错误执行有限 fallback
  ↓
8. 提取真实 usage，结算或释放预留，释放并发
  ↓
9. 生成 UsageReport 和 BillingEvent，异步入队
```

当前 `RunDecode` 会先对所有 Filter 调 `DecodeHeaders`，再对所有 Filter 调 `DecodeData`。模型在 JSON body 中，因此：

- VirtualKey 可在 headers 阶段相对上游快速拒绝；但当前 HCM 是完整接收并缓冲 body 后才调用任何 `DecodeHeaders`，所以这**不能**阻止未认证大 body 已消耗下行带宽和内存，提前鉴权需要后续流式解析改造；
- model、TPM、quota 和最终路由必须在完整 body 后执行；
- `router.DecodeHeaders` 不能再对 AI 模型路由过早固定结果；无 body 的普通静态路由保持原行为；
- malformed JSON 返回 400，无权限返回 403，无效/禁用 VirtualKey 返回 401，限流/超额默认返回 429。

本地错误响应需要支持 OpenAI 风格 JSON、`Retry-After`、`WWW-Authenticate` 等响应头；当前纯文本 `SendLocalReply(status, body)` 需要扩展或由 AI Filter 构造结构化 `ctx.Response`。即使前置 Filter 从未运行 Decode，它仍可能收到 Encode/OnDestroy，因此 reservation、lease 和 usage finalize 都必须允许未初始化状态下的 no-op。

请求上下文建议新增独立的 `AIRequestContext`，挂在现有 `StreamContext.Metadata` 的固定 key 下，包含：

```text
Identity、RequestedModel、UpstreamModel、Route/Pool/Policy 引用、
ReservationID、ConcurrencyLease、Attempts、Usage、PricingVersion、
TokenUsageSource、FallbackReason、ConfigGeneration
```

不要把所有字段继续塞进通用 `StreamInfo`，也不要用无约束的字符串 map 在多个包之间隐式传递关键账务字段；应使用有类型的结构。

### 6.2 ProviderPool 与多密钥负载均衡

Pool 的选择维度和 Host LB 不同：

```text
ProviderPool
  └─ Target（某厂商 Cluster + 某个 credential_secret + weight）
       └─ Cluster.PickHost
            └─ Host HTTP connection pool
```

因此需要两层选择：

1. AI 层按 target 的权重、模型支持、冷却状态选择厂商/密钥；
2. 现有 upstream 层继续在该 Cluster 的 healthy host 中做 RR/Random/LeastRequest。

429 的冷却通常应作用于 **provider + credential**，网络健康作用于 host，不能混为一个 `Host.Healthy()`。

上游请求构造还需修改：

- 根据 CDS AI metadata 的 `base_url` 选择 scheme、authority、SNI；
- `base_url` 首版建议只允许 origin（`https://host[:port]`），路径仍由 RDS/rewrite 管理，避免 `/v1` 被重复拼接；
- 删除客户端 `Authorization` 和其他厂商认证头，再注入当前 target 的真实密钥；
- 每次 attempt 重建 body reader，并固定 attempt 的 provider、credential、pricing version；
- 默认不将内部 policy/identity header 转发给厂商。

### 6.3 Retry 与 Fallback 不能混为一谈

建议把当前单 Cluster 重试循环抽象为统一的 Attempt Planner：

| 行为 | 含义 |
|---|---|
| Retry | 同一 provider/target 内换 host 或重新尝试 |
| Credential failover | 同厂商换另一个 key |
| Provider fallback | 按策略切换到另一个厂商/自建模型 Cluster |

每次 attempt 都必须从**原始 headers 和原始 body 快照**重新构造请求，不能在 `ctx.Request` 上连续增量改写；否则第二次 fallback 可能继承上一次 attempt 的厂商 Authorization、模型名或路径。

统一受以下预算约束：

- `max_attempts` 是**整个下游请求**的总尝试上限，不是每条链各自重试 N 次；
- 总 deadline 包含所有尝试和退避；per-try timeout 不能超过剩余总预算；
- 触发器明确区分 429、指定 5xx、connect failure、reset、timeout；
- `Retry-After` 可选支持，但必须设置上限，不能无限等待；
- 默认不重复同一个已失败 host/target，除非候选耗尽；
- 所有候选均失败时，保留最后一次有意义的上游响应（包括 429 的状态、响应头和 body），不能统一改写为 502；
- 记录每次 attempt 的状态、时延、provider、cluster、credential ID（不是 secret）和是否可能已被上游计费。

当前实现整包缓冲，在响应尚未写回客户端前可以安全换上游。实现流式后必须增加硬规则：

> **任何响应字节已经发给下游后，不允许再做透明 retry/fallback。** 已经产生上游费用的部分响应仍需记录和结算。

对于 POST 等 HTTP 非幂等请求，是否允许在未收到响应时重试必须由 AI route 显式开启；能传递厂商 idempotency key 时应生成并复用同一个 key，避免重复 completion 和重复扣费。

### 6.4 QPM、TPM、并发

| 限制 | 请求前 | 请求后 | 多副本一致性 |
|---|---|---|---|
| QPM | 原子扣减一个请求配额 | 通常不退还 | Redis Lua；本地 limiter 只能做单实例限制 |
| TPM | 按 prompt 估算 + `max_tokens` 等上限预留 | 按实际 total tokens 结算，多退少补 | Redis 原子预留/结算 |
| 并发 | 获取带 TTL 的 lease | 请求结束、断开、超时均释放 | Redis lease + 唯一 token；本地活跃数可做额外保护 |

要求：

- Redis 操作必须有短超时；`failure_mode=FAIL_OPEN/FAIL_CLOSED` 是策略显式配置。
- 涉及资金或硬额度时默认 `FAIL_CLOSED`；普通 QPM 是否 fail-open 由业务决定，并记录降级指标。
- 并发 lease 的释放必须校验唯一 token，防止旧请求释放掉已续约/已复用的新 lease。
- 控制面和 Redis 都要有 lease/reservation 的过期清理机制，不能只依赖 `OnDestroy`。
- 节点本地令牌桶可以作为 Redis 前的过载保护，但不能把它宣称为全局限流。

### 6.5 日/月额度与预留状态机

```text
             estimate
NEW  ───────────────────────>  RESERVED
                                │
              ┌─────────────────┼────────────────────────┐
              │ actual usage    │ 确定未调用上游          │ 结果不确定
              ▼                 ▼                        ▼
           SETTLED           RELEASED                  UNKNOWN
         （多退少补）        （全额解冻）           （超时/断连但上游可能已执行）
                                                     │
                                      对账或明确业务策略后进入 SETTLED/RELEASED
```

`EXPIRED` 只是预留/lease 的清理状态，不等于“上游没有产生费用”。UNKNOWN 不能自动全额解冻；需要控制面保留预留并按厂商查询、usage 迟到事件或明确的超时结算策略处理。

约束：

- 一个下游请求只创建一个 `reservation_id`，多次 attempt 共用它；最终按所有可计费 attempt 汇总，而不是每次 fallback 都重复预扣。
- Redis 负责热路径原子预扣和短期状态；PostgreSQL 账务由控制面根据 BillingEvent 幂等落账。
- 日/月窗口 key 必须带明确的 period start 和时区，TTL 不能只按“从现在起 24 小时”近似。
- 金额使用整数最小单位或 micros，禁止使用 float64 记账。
- 价格表默认由控制面持有。数据面上传 token、模型、provider、attempt 和 `pricing_version`；首版不必为了计算价格再新增第七类 xDS 资源。
- 客户端断开、节点崩溃、usage 缺失时的结算/释放规则必须显式配置并可审计。

### 6.6 SSE/流式响应是 AI 网关的前置能力，而非普通优化

如果第一版只支持非流式请求，应明确拒绝或限制 `stream:true`，不能表面支持却让客户端一直等待完整响应。生产可用前需要：

- HCM、Filter、Router、Host/ConnPool 全链路支持 `io.Reader`/chunk，而非多处 `io.ReadAll`；
- SSE 按 data event 解析，不能只按任意 TCP chunk 判断 token；
- 记录 TTFB、总时延、首/末 token 时间；
- 客户端断开立即取消上游 context，停止继续读取和计费；
- 已发送部分响应后禁止 fallback；
- 上游未返回 `usage` 时，按 adapter 估算并标记 `token_usage_source=ESTIMATED`；
- 请求结束、异常和取消路径都只能完成一次最终结算。

---

## 7. 数据面到控制面：三条逻辑通道

“独立通道”指独立消息契约、队列和故障域，不要求三条都使用相同传输。ADS 的 DiscoveryRequest 本来就在 ADS 双向流上；Usage 和 Billing 使用各自 RPC 或 topic。

### 7.1 xDS DiscoveryRequest

承载：

- `type_url` 和 `resource_names`；
- `version_info`、`response_nonce`；
- ACK/NACK 和安全的 `error_detail`；
- 节点身份。

不承载 usage、账单或实时策略计数。不要把高频业务事件伪装成 node metadata 通过 ADS 上传。

### 7.2 UsageReport

一个下游请求最终产生一条汇总 UsageReport，内部可带多个 attempt：

```text
event_id、request_uuid、request_id、node_id、occurred_at、duration、ttfb
team_id、member_id、virtual_key_id
requested_model、upstream_model、api_path
response_code、failure_reason、token_usage_source
prompt_tokens、completion_tokens、total_tokens
config_generation、pricing_version
attempts[]：provider、cluster、credential_id、status、latency、error、tokens
```

默认禁止包含：

- prompt 和 completion 正文；
- Authorization、VirtualKey 明文、厂商密钥；
- 未脱敏的 base_url query 或任意请求头。

用途是审计、明细、监控和计费输入。Usage 与 Billing 可以通过 `request_uuid`/`event_id` 关联，但不要要求两条消息同时到达后才可处理。

`request_uuid` 必须是数据面另外生成的全局唯一 ID。当前进程内递增的 `X-Request-Id` 会受重启影响，客户端提供的 Request ID 也可重复，二者都不能单独作为账务幂等键。Usage 提取还要处理 provider 的 gzip/chunked 编码；在当前非流式实现中，可按 adapter 解压，或向上游明确请求 identity 编码，不能把压缩字节当 JSON 解析。

### 7.3 BillingEvent

事件类型至少包括：

```text
RESERVE   预估预扣
SETTLE    按实际 usage 结算，多退少补
RELEASE   确定未产生上游调用，或按明确业务规则解冻
UNKNOWN   请求结果不确定，保留预留等待对账
EXPIRE    reservation/lease 的兜底清理（控制面生成，不代表零成本）
ADJUST    人工或上游对账调整（控制面生成）
```

公共字段：

```text
event_id、request_uuid、request_id、reservation_id、idempotency_key、occurred_at
team_id、member_id、virtual_key_id
currency、estimated_amount_micros、actual_amount_micros（如已知）
usage、pricing_version、attempts、reason、config_generation
```

语义：

- 数据面产生 RESERVE/SETTLE/RELEASE/UNKNOWN；控制面可产生 EXPIRE/ADJUST，并根据迟到 usage 或对账结果终结 UNKNOWN。
- `event_id` 全局唯一，消费端建立唯一约束；同一 `reservation_id` 的状态迁移在控制面串行化。
- 费用计算和价格权威在控制面；数据面只传可信事实和本地预留结果。
- 同一 UsageReport 重发不能生成第二笔账单，同一 SETTLE 重发不能重复解冻。

### 7.4 投递与故障处理

首版建议统一 `Reporter` 接口，先实现“批量 gRPC + 有界持久 outbox”；已有 Kafka/NATS 时再实现 MQ adapter。

- Usage 和 Billing 使用不同队列、不同 RPC/topic，避免审计洪峰阻塞账务事件。
- 入队前生成不可变 deep copy；异步 worker 不得长期持有并读取可变的 `StreamContext`、`StreamInfo` 或 body buffer。
- 队列满、上报端不可用不能拖死代理请求；记录 dropped/oldest-age/retry 指标并告警。
- Billing 对可靠性要求更高，持久 outbox 应设置容量、保留时间和告警；不能只靠内存 channel。
- 批量发送有大小和时间上限，失败指数退避加 jitter。
- Shutdown 时先停止接收新请求，完成在途结算，再在限定时间内 flush；超过时限保留 outbox 供下次启动恢复。
- 上报采用至少一次投递，控制面通过 event 唯一键和账务状态机实现“逻辑上的恰好一次入账”。

---

## 8. Redis/PostgreSQL 与独立启动配置

### 8.1 基础设施归属

| 组件 | Redis | PostgreSQL |
|---|---|---|
| go-voy 数据面 | 多副本 QPM/TPM、并发 lease、quota 热预留和幂等状态 | **默认不直接写账务表**；如确需持久 outbox，可使用独立 schema，但不能与 Billing ledger 双写 |
| aigw-control-plane | 可选缓存、分布式锁和过期任务协调 | 配置、调用明细、reservation、结算、账务流水和唯一幂等约束的权威存储 |

如果数据面首版只需要 Redis，就不要为了配置形式对称而强制它连接 PostgreSQL。所谓“Redis/PostgreSQL 地址独立启动、不走 xDS”应理解为：**各进程需要的基础设施均在本地启动时配置**。

### 8.2 数据面 Bootstrap 示例（目标形态）

以下是设计示例，不代表现有代码已经支持这些字段：

```yaml
node:
  id: govoy-node-01
  cluster: ai-gateway-prod

admin:
  address: 127.0.0.1:9901

istio:
  ads:
    address: aigw-control-plane:18010
    server_name: aigw-control-plane.internal
    tls:
      ca_file: /etc/govoy/pki/ca.pem
      cert_file: /etc/govoy/pki/node.pem
      key_file: /etc/govoy/pki/node-key.pem
    initial_fetch_timeout: 15s
    required_types: [CDS, RDS, SDS, VIRTUAL_KEY, PROVIDER_POOL, FALLBACK, RATE_LIMIT, QUOTA]

ai_gateway:
  policy_store:
    redis:
      address: redis:6379
      username_env: GOVOY_REDIS_USERNAME
      password_env: GOVOY_REDIS_PASSWORD
      tls_ca_file: /etc/govoy/pki/redis-ca.pem
      operation_timeout: 50ms
  reporting:
    usage:
      grpc_address: aigw-control-plane:18011
      batch_size: 200
      flush_interval: 1s
      outbox_dir: /var/lib/govoy/outbox/usage
    billing:
      grpc_address: aigw-control-plane:18012
      batch_size: 100
      flush_interval: 500ms
      outbox_dir: /var/lib/govoy/outbox/billing

static_resources:
  listeners:
    - name: ai_ingress
      address: 0.0.0.0:10080
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
```

当前 `hcm.Config.RDS` 只是 `*config.ConfigSource`，无法表达上述 `route_config_name`。实现时需要定义专门的 `hcm.RDSConfig`，并允许 `RouteConfig == nil` 时先 warming、后接收 RDS。

### 8.3 控制面启动配置示例

```yaml
server:
  ads_address: 0.0.0.0:18010
  usage_address: 0.0.0.0:18011
  billing_address: 0.0.0.0:18012

storage:
  postgres:
    dsn_env: AIGW_POSTGRES_DSN
  redis:
    address: redis:6379
    password_env: AIGW_REDIS_PASSWORD

tls:
  ca_file: /etc/aigw/pki/ca.pem
  cert_file: /etc/aigw/pki/server.pem
  key_file: /etc/aigw/pki/server-key.pem
  require_client_certificate: true
```

所有密码/私钥建议使用环境变量引用、文件挂载或 secret manager；示例中不应出现真实凭证。启动配置和 xDS secret 的 Admin 输出都需要统一脱敏。

---

## 9. 参考控制面的实现方式

### 9.1 不直接修改 istiod

建议新增独立的 `aigw-control-plane`：

```text
配置 API / 数据库 / 可选 Kubernetes CRD Controller
                       ↓
             校验业务对象及跨资源引用
                       ↓
          按 mTLS 节点身份生成最小必要 Snapshot
                       ↓
      SnapshotCache（标准资源）+ FullStateCache（自定义资源）
                       ↓
                    MuxCache
                       ↓
                  ADS gRPC Server
```

理由：

- 自定义六类资源不是原生 Istio 的网络 API；
- AI 计费、配额和审计本来就超出 istiod 职责；
- 独立进程可单独升级和扩缩容，数据面仍复用标准 xDS wire protocol。

如果必须与已有 istiod 共存，可以让 go-voy 同时连接两个配置源，但首版不建议增加这个复杂度。优先让 `aigw-control-plane` 全权管理 AI Gateway 所需的 RDS/CDS/SDS/custom resources。

### 9.2 配置生成与授权

- 控制面根据 mTLS 身份映射 node/group，不信任客户端自行填写的 tenant ID。
- 每个节点只收到其服务的团队、key、route 和 provider secret。
- 推送前验证所有 route/pool/cluster/secret/policy 引用，拒绝重复资源名和循环 fallback。
- 每个类型独立递增 version；可以附带统一 `config_generation` 便于观测，但不能声称不同 TypeURL 的 ACK 构成一个原子事务。
- 资源内容未变化时不重复推送。
- NACK 进入控制面状态页和告警，包含节点、类型、版本和脱敏错误。

### 9.3 可选 Kubernetes CRD

后续若需要 Kubernetes 原生体验，可增加：

```text
TeamMember、VirtualKey、ProviderPool、FallbackPolicy、
RateLimitPolicy、QuotaPolicy 等 CRD
        ↓
Controller 转译为 api/aigw/v1 proto
        ↓
同一个 Snapshot Builder 和 ADS Server
```

CRD 是配置输入方式，不应成为数据面依赖。首版可以只用 DB/API，避免同时引入 Kubernetes controller-runtime。

---

## 10. 对现有代码的具体改造清单

### 10.1 动态配置基础

- `pkg/config`：增加 ADS/TLS/重连/initial fetch/reporting/Redis 的本地 DTO 和校验。
- `pkg/hcm/config.go`：把 RDS 扩展为带 route name 的结构，支持动态 route warming；必需配置尚未完成 warming 时返回 503/readiness 未就绪，而不是误报成普通的 404 no route。
- `pkg/router/route.go`：保持匹配算法，增加动态 route action 或独立 AI route action 的编译结果。
- `pkg/router`：新增可原子替换的 ProviderHandle；Router 每请求只读取一次。
- `pkg/server`：抽出静态/动态共用的 Cluster、Route、Filter 构建逻辑；创建并管理 `istio.Module` 生命周期。
- `pkg/server`：创建跨 Listener/HCM 共享的 GatewayRuntime，统一持有 SecretStore、PolicyEngine、Reporter 和 Outbox；不要每个 HCM 各建一套全局限流器或账务队列。
- `pkg/admin`：增加 xDS 状态、active generation、warming、NACK 和 reporter/outbox 状态；所有 secret 脱敏。

### 10.2 Cluster、TLS 与热更新

- `pkg/upstream/cluster_manager.go`：更新后旧 Cluster 进入 retiring，不得立即 `Close` 影响在途请求。
- `pkg/upstream/cluster.go`：首版 CDS 内嵌 endpoint；后续 EDS 增加 `UpdateHosts`、健康检查器重建和 membership 更新。
- `pkg/upstream/host.go`：**先修复 slots 在 idle 复用/过期/关闭路径的计数不变量并补回归测试**，再给 PoolConfig 增加 TLS/SNI/CA/client cert，使用 `crypto/tls` 包装连接并校验证书；`max_connections` 当前是每 Host 上限，不能误称为 Cluster 总上限。
- 健康检查也使用相同 scheme/TLS/Host 规则，否则 HTTPS 厂商检查会一直失败；不要对会产生推理费用的业务接口做默认主动健康检查。
- Cluster 更新不能只按配置字节比较就粗暴重建所有连接；无变化的 Host 尽量复用。

### 10.3 Router 与 AI Filter

- 延迟模型路由到 body 完整之后。
- 将重试循环改为 Attempt Planner，支持 pool、跨 Cluster、跨 credential 和总预算。
- `buildUpstreamRequest` 支持 base_url/TLS authority，删除 VirtualKey 认证并按 attempt 注入厂商凭证。
- 注册 `go_voy.filters.http.aigw`，注入 AI snapshot、policy engine 和 reporters。
- 本地拒绝（401/403/429）也必须生成 usage，必要时生成 RELEASE，不允许只记录成功请求。

### 10.4 Usage、配额与流式

- 定义强类型 `AIRequestContext` 和 attempt 明细，不把账务字段散落到通用 metadata 字符串中。
- 给 `StreamContext` 增加可取消的 stream context，由 HCM/Connection 的生命周期驱动；Router 不再从 `context.Background()` 孤立地创建上游请求。
- 请求结束统一执行 finalize：取消上游、结算/释放 reservation、释放并发、入队 usage/billing。
- finalize 必须幂等，覆盖正常响应、本地响应、上游异常、客户端断开和进程 draining。
- 将 HCM/Host/Router 的整包 body 抽象逐步替换为流式 reader/writer；这是独立工作包，不要和 ADS client 混在一个大提交里。

---

## 11. 分阶段实施与验收

### M0：先冻结协议和语义

工作：

- 编写 `api/aigw/v1/config.proto` 和 `report.proto`；
- 明确资源名、引用、状态码、fallback、token 估算、金额单位、时区、故障开放/关闭和删除语义；
- 决定首版 gRPC reporter 或 MQ，不要求同时实现；
- 同步修复基础正确性：连接池 `slots` 泄漏、写下游失败后仍处理流水线请求、Filter 清理未 defer，以及下游取消未传播；连接池至少覆盖 `max_connections=1` 连续请求、idle 复用/过期、并发取消和关闭路径，避免在错误基础上叠加新功能。

验收：

- 控制面和数据面能从同一 proto 生成代码；
- 对每个自定义资源都有合法/非法示例；
- 明确首版 LDS/EDS/Delta/CRD 不在范围内。

### M1：跑通标准 ADS，不接 AI 业务

工作：

- 实现 SotW(State of the World) ADS client、ACK/NACK、重连、每类型状态和 fake ADS 测试服务器；
- 实现 RDS/CDS 解码、动态 RouteProvider、静态 Listener + CDS 内嵌 endpoint；
- 实现 warming、last-known-good、旧 Cluster 安全退休。

验收：

- 不重启进程即可更新路径、Cluster、超时和重试；
- 新 RDS 引用的 Cluster 未就绪时旧路由仍服务；
- 非法 Any、重复资源名和非法引用产生 NACK，不破坏 active 配置；
- ADS 断连和重连不清空当前配置；
- 必需资源未完成 warming 时 `/ready` 不就绪，静态资源不会被 CDS/LDS 全量更新误删；
- 持续压测下配置更新没有旧 Cluster 被提前关闭导致的错误。

### M2：SDS、HTTPS 和 AI 基本转发

工作：

- 实现 SecretStore、GenericSecret 和 TLS secret；
- 上游支持 HTTPS、SNI、CA、mTLS；
- 实现 ProviderPool、多 credential、模型路由和跨 provider fallback；
- 非流式 `/v1/chat/completions` 先跑通。

验收：

- 真实厂商 key 只来自 SDS，配置和日志中均不可见；
- secret 轮换不重启进程；
- 429/指定 5xx 按总预算沿 fallback 链切换；
- 普通静态 Cluster/Router 测试保持通过；
- `stream:true` 若尚未支持，行为必须是明确限制而非假装流式成功。

### M3：VirtualKey、限流和额度

工作：

- 实现 TeamMember/VirtualKey/Policy 自定义资源和 AI snapshot；
- 实现鉴权、模型/路径权限、Redis QPM/TPM/并发 lease 和 quota reservation；
- 完成拒绝、超时、取消时的 finalize。

验收：

- 禁用 key/团队立即影响新请求；
- 多副本并发测试不会超过配置允许的范围（故障策略启用降级时除外，并有指标）；
- TPM 预留在实际 usage 较低时退回差额；
- fallback 不重复预扣，重复 finalize 不重复结算；
- Redis 故障严格按策略 fail-open/fail-closed。

### M4：UsageReport 与 BillingEvent

工作：

- 实现批量 reporter、持久 outbox、gRPC ingest、幂等消费和 PostgreSQL ledger；
- 实现 reservation 过期清理、重试和对账任务。

验收：

- 同一事件重复投递不会重复入账；
- Usage 与 Billing 乱序/延迟到达仍可关联；
- 上报中断不阻塞正常代理，恢复后 outbox 能续传；
- 每个成功、失败、fallback、取消请求都有明确最终状态；
- 账务金额无 float 运算，预扣/结算/释放可对平。

### M5：SSE 与生产加固

工作：

- 全链路流式化、SSE usage、TTFB、客户端取消；
- 增加 Delta/EDS/LDS 按需演进，而不是一次性全部实现；
- 完成容量、性能、故障注入和安全测试。

验收：

- 客户端能逐步收到 SSE，取消后上游及时停止；
- 已发送任何字节后不再 fallback；
- 部分响应 usage/成本可审计；
- `go test -race ./...` 通过，热更新和 Redis 并发测试无数据竞争；
- 完成密钥脱敏、节点授权、base_url allowlist/SSRF 防护和大 body 限制。

---

## 12. 可观测性与安全基线

### 12.1 必备指标

```text
xds_connected、xds_ack_total{type}、xds_nack_total{type}
xds_warming{type}、xds_last_ack_version_info、xds_apply_failure_total{type}
aigw_auth_failure_total{reason}
aigw_rate_limited_total{scope}、aigw_quota_rejected_total
aigw_provider_request_total{provider,result}
aigw_fallback_total{from,to,reason}
aigw_active_requests、redis_policy_error_total{operation}
report_queue_depth{channel}、report_dropped_total{channel}
billing_reservation_expired_total、billing_finalize_conflict_total
upstream_ttfb、stream_active、stream_cancel_total
```

高基数的 team/member/key/model 不应直接全部作为进程级 metrics label；明细放 UsageReport，指标只保留低基数维度。

### 12.2 安全要求

- ADS、Usage、Billing 均使用 TLS，生产建议 mTLS；按节点做资源授权。
- SDS、Bootstrap、Redis/PG 凭证和 VirtualKey verifier 全部脱敏。
- `base_url` 由控制面白名单校验，首版只允许 HTTPS 和明确的厂商域名，防止配置面被利用进行 SSRF。
- 限制请求 body、JSON 深度、model 名长度、header 大小、fallback 次数和退避上限。
- 不默认记录 prompt/completion；审计需要内容时必须单独授权、加密和设置保留期。
- 厂商密钥只在需要的节点上下发，撤销后阻止新 attempt，并等待旧配置安全退休。

---

## 13. 需要在编码前确认的产品决策

以下不是 Go 接口问题，必须先由业务确定，否则实现后仍会产生账务或行为歧义：

1. VirtualKey 的格式、轮换方式，以及 verifier 使用 HMAC 还是其他方案。
2. TPM 的请求前估算规则：使用厂商 tokenizer、统一近似 tokenizer，还是只按 `max_tokens` 预留。
3. POST 在连接失败/超时后的默认重试策略，以及是否要求厂商 idempotency key。
4. 429 的冷却粒度：provider、credential、model，还是三者组合。
5. Redis 故障时 QPM、TPM、并发和硬额度各自的 fail-open/fail-closed 默认值。
6. 客户端断开、流式中断、usage 缺失时如何结算；失败 attempt 是否可能计费。
7. 日/月额度的时区、金额单位、价格版本和跨周期请求归属。
8. 首版 Usage/Billing 采用 gRPC 还是既有 MQ；数据面是否需要持久 outbox。
9. 节点按团队分片还是接收全量 VirtualKey；大规模 key 场景何时升级 Delta ADS。
10. 首版是否明确只支持非流式。如果目标是一开始就给真实聊天用户使用，应把 M5 的流式基础能力提前，而不是最后补。

---

## 14. 推荐的最小首刀

不要一次性提交“Istio + 六类资源 + Redis + PostgreSQL + MQ + SSE”的巨型改动。推荐第一个可合并切片只做：

```text
静态 Listener/HCM
    + SotW ADS client
    + 动态 RDS/CDS
    + ACK/NACK/重连/last-known-good
    + RouteProvider 原子替换
    + Cluster 安全退休
    + 连接池/写失败/Filter 清理修复及回归测试
    + fake ADS 集成测试
```

这个切片不涉及 AI，却是后续所有动态资源可靠落地的地基。随后依次增加 SDS/HTTPS、AI pool/fallback、策略和上报，每一步都可独立测试和回滚。

---

## 参考资料

- Envoy xDS 协议（SotW/ADS、version/nonce、ACK/NACK、warming、make-before-break）：  
  https://www.envoyproxy.io/docs/envoy/latest/api-docs/xds_protocol
- Envoy ADS 与资源更新顺序：  
  https://www.envoyproxy.io/docs/envoy/latest/configuration/overview/xds_api.html
- Istio EnvoyFilter（可补丁化 Istio 生成的 Envoy 配置，不等于通用自定义资源控制面）：  
  https://istio.io/latest/docs/reference/config/networking/envoy-filter/
- go-control-plane Cache（SnapshotCache、LinearCache、MuxCache）：  
  https://pkg.go.dev/github.com/envoyproxy/go-control-plane/pkg/cache/v3
- 当前项目基础架构与已有扩展点：  
  [`ARCHITECTURE.md`](ARCHITECTURE.md)
