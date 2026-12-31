# go-voy 数据面与控制面交互契约（Control Plane Interaction）

> 定位：`go-voy` 是**无状态、可独立扩展部署的 AI 网关数据面**；本文档定义控制面（如 `aigw-control-plane`）如何通过 **纯 Delta ADS（下行增量热更新）** 与 **Usage / Billing 上报通道（gRPC 或 Kafka）** 同 `go-voy` 对接，以及参考记账服务 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 的 PostgreSQL 持久化部署方式。

---

## 1. 整体交互边界

```text
                +----------------------------------------------------------+
                |                     外部控制面 (Control Plane)             |
                |  - Delta ADS Server     (port 18010, Envoy v3 Delta ADS) |
                |  - UsageIngest Server   (port 18011, gRPC / Kafka)       |
                |  - BillingIngest Server (port 18012, gRPC / Kafka)       |
                +------+---------------------+--------------------+--------+
                       |                     ^                    ^
         (1) gRPC/mTLS | Delta ADS Downlink  | (2) UsageBatch     | (3) BillingBatch
         单TypeURL增量  |                     |     异步用量/Prompt |     有界 Outbox 账务
                       v                     |                    |
                +------+---------------------+--------------------+--------+
                |               go-voy 无状态数据面 (Data Plane)            |
                |  - 入口: HTTP/1.1 + HTTPS/mTLS + HTTP/2 (ALPN h2)        |
                |  - 协议适配: pkg/aigw/codec (aiconv)                     |
                |  - 热策略: Redis (QPM/TPM/Concurrency/Quota) + 本地兜底   |
                |  - 严禁直连 PostgreSQL；仅本地持久化有界 Outbox             |
                +----------------------------------------------------------+
```

核心设计原则：
1. **数据面零数据库直连**：`go-voy` 永远不访问业务 PostgreSQL；所有配额与限流热状态走 Redis（或本地降级），账务与用量审计通过本地有界 Outbox 异步上送控制面（gRPC 或 Kafka）落库。
2. **故障域隔离**：Delta ADS（配置下发）、Usage（高吞吐用量与 Prompt 审计）、Billing（强持久复式账务）三条通道彼此隔离，互不拖慢，控制面短暂重启不中断在途 AI 推理请求。
3. **无锁快照与 Make-Before-Break 热加载**：所有 Delta 帧在 [`pkg/xds/store/store.go`](../pkg/xds/store/store.go) 内先无锁解码校验，仅在控制面写路径 `applyMu` 下完成增量准备，再以 `atomic.Pointer` + 分片 COWMap 原子发布统一 `RuntimeBundle`。数据面热路径全程无锁读，旧集群与监听器自动 `retiring` 排空，在途 HTTP/SSE 长连接不受影响；单条坏配置被隔离并回传结构化 JSON NACK，不影响同帧内合法资源。

---

## 2. 下行通道：纯 Delta ADS 单聚合资源热更新契约

- **gRPC Service**：`envoy.service.discovery.v3.AggregatedDiscoveryService/DeltaAggregatedResources`
  - 注意：传统 SotW `StreamAggregatedResources` 已废弃（`govoy-agent` 中直接返回 `Unimplemented`）。
- **唯一聚合 `type_url`**：`type.googleapis.com/govoy.aigw.v1.Resource`（见 [`pkg/xds/xds.go`](../pkg/xds/xds.go) 与 [`pkg/xds/ads/contract.go`](../pkg/xds/ads/contract.go)）。
- **参考引导配置**：[`configs/aigw-m6-bootstrap.yaml`](../configs/aigw-m6-bootstrap.yaml)（`istio.ads` 配置控制面地址与 mTLS 证书）。
- **Proto 定义**：[`api/aigw/v1/resource.proto`](../api/aigw/v1/resource.proto) 与 [`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto)，校验逻辑见 [`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go)。

### 2.1 细粒度资源键表（`Resource.key`）

所有 14 类资源均封装在 `govoy.aigw.v1.Resource.oneof kind` 中，通过全局唯一 `Resource.key`（必须与 `DeltaDiscoveryResponse.Resource.name` 一致）实现细粒度增量增删改；子资源通过外键反指父资源（如 `EndpointResource.cluster_name`、`RouteResource.route_config_name`），避免修改单条路由或单个 Key 触发全量扇出重推：

| `oneof kind` 字段 | 规范 `Resource.key` 格式 | 职责与外键约束 |
|---|---|---|
| `secret` | `secret/<name>` | 敏感凭证（`GENERIC` / `TLS_CERTIFICATE` / `VALIDATION_CONTEXT`），仅向授权且引用它的节点下发 |
| `cluster` | `cluster/<name>` | 上游集群定义及可选 `ProviderClusterConfig`（AI 厂商元数据） |
| `endpoint` | `endpoint/<cluster_name>` | EDS 动态端点集合，通过 `cluster_name` 反指父级 Cluster |
| `team_config` | `team/<team_id>` | 团队级优先级、策略绑定与默认配置 |
| `pricing_catalog` | `pricing/<name>`（默认 `pricing/default`） | 模型动态定价目录（供数据面预扣与结算精算 micros） |
| `team_member` | `tm/<team_id>/<member_id>` | 团队成员身份与策略绑定 |
| `rate_limit_policy` | `ratelimit/<name>` | QPM / TPM / Concurrency 限流策略，`failure_mode` 必填（禁止 `UNSPECIFIED`） |
| `quota_policy` | `quota/<name>` | 配额策略；`UNIT_MICROS` 必填 3 位大写 ISO-4217 `currency`，`UNIT_TOKENS` 禁填 `currency` |
| `provider_pool` | `pool/<name>` | 模型厂商候选池与权重/健康配置 |
| `fallback_policy` | `fallback/<name>` | 跨池/跨目标降级重试策略，`target_refs` 形如 `pool/<p>` 或 `pool/<p>/target/<t>` |
| `route_group` | `rg/<id>` 或 `rg/<team_id>/<id>` | RouteGroup 智能路由组（延迟/速度/亲和性/车道并发编排） |
| `virtual_key` | `vk/<key_id>` | 虚拟密钥配置，`key_id` 匹配 `^vk_[a-z0-9_]{5,29}$` |
| `route` | `route/<route_config_name>/<vhost_name>/<route_name>` | 单条细粒度路由，通过 `route_config_name` 反指父级 Listener |
| `listener` | `listener/<name>` | 动态下游入口监听器（需在数据面开启 `istio.ads.enable_lds: true`） |

### 2.2 协议交互与错误隔离语义

1. **首次建连与断线重连（`initial_resource_versions`）**：
   - 首次连接发送通配订阅 `resource_names_subscribe: ["*"]`；
   - 断线重连时在首帧 `DeltaDiscoveryRequest.initial_resource_versions` 中上报本节点已持有的 `map<key, xxhash64_version>`，控制面仅补推变更或已删除的 Key，跳过未变资源实现零冗余恢复。
2. **单条错误隔离与结构化 JSON NACK / Warning**：
   - 单帧 `DeltaDiscoveryResponse` 内合法资源仍会原子生效，单条非法资源（如私有 IP `base_url` 触发 SSRF 防护、非法 HMAC digest 长度、超限 `max_fallback_attempts`）被跳过，并以 JSON 数组形式写入 `DeltaDiscoveryRequest.error_detail.message`：
     `[{"key":"<resource_key>","error":"<reason>"}]`（或非致命告警 `{"key":"...","warn":"..."}`）。
   - 携带 `error != ""` 的 Key 不会被写入客户端的 `knownResources`，避免重连时误声明已持有被拒配置；纯 `warn` 诊断仍视作帧 ACK/Ready。
3. **Listener 下游 TLS/mTLS 证书的零中断热轮换**：
   - 静态 Listener 可通过 `tls.server_certificate_secret` / `tls.validation_context_secret` 引用 `secret/<name>`；动态 `ListenerResource` 则通过 `tls_cert_secret` / `client_ca_secret` 引用。
   - 更新对应 `secret/<name>` 后，**已有长连接/SSE 流不断连**，新 TLS 握手实时读取最新证书与 CA。
4. **最小权限节点隔离（NodeAuthorizer）**：
   - 参考 [`pkg/controlplane/authz.go`](../pkg/controlplane/authz.go)，控制面结合 mTLS 客户端证书 SAN/CN、节点 ID 与 `NodeGrant` 授权范围，仅向节点下发其获准访问团队的 `VirtualKeyConfig` 及实际引用的 `SecretResource`。

### 2.3 VirtualKey 校验与 Secret 格式约定

- 终端客户端通过 `Authorization: Bearer <key_id>.<secret>` 或 Anthropic 风格的 `x-api-key: <key_id>.<secret>` 携带虚拟密钥。
- `SecretResource` 下发约定：
  - **HMAC 密钥**与**厂商上游 API Key**：`kind = KIND_GENERIC`，裸字节写入 `generic_secret`（**不要**外层包 JSON）。
  - **TLS 证书 / CA**：`kind = KIND_TLS_CERTIFICATE`（`tls_cert_pem` + `tls_key_pem`）或 `KIND_VALIDATION_CONTEXT`（`trusted_ca_pem`）。
  - **VirtualKeyConfig.verifier**：`algorithm = ALGORITHM_HMAC_SHA256`，`secret_name` 指向 HMAC 密钥名，`digest = HMAC_SHA256(hmac_key, "<key_id>.<secret>")`（严格 32 字节）。

### 2.4 多协议上行目标与认证头映射

`ClusterResource.provider`（`ProviderClusterConfig`）声明上游厂商协议风格，由 `pkg/aigw/codec` 配合 `aiconv` 自动完成跨协议请求、非流式响应与增量 SSE 事件转换，并剥离 VirtualKey、注入对应厂商认证头：

| `api_style` / `provider` | 上行认证头（数据面注入） | 默认目标 Path（未配 `prefix_rewrite` 时） |
|---|---|---|
| `API_STYLE_OPENAI_CHAT_COMPLETIONS` | `Authorization: Bearer <key>` | `/v1/chat/completions` |
| `API_STYLE_OPENAI_RESPONSES` | `Authorization: Bearer <key>` | `/v1/responses` |
| `API_STYLE_ANTHROPIC_MESSAGES` | `x-api-key: <key>` + `anthropic-version: 2023-06-01` | `/v1/messages` |
| `API_STYLE_GEMINI` | `x-goog-api-key: <key>` | `/v1beta/models/<model>:generateContent`（流式 `:streamGenerateContent`） |
| `API_STYLE_OLLAMA` | 可选 `Authorization: Bearer <key>` | `/api/chat` |
| `provider: "azure"` / `"azure_openai"` | `api-key: <key>`（保留 query 参数 `api-version`） | 沿用路由或 `prefix_rewrite` |

---

## 3. 上行通道：Usage 与 Billing 上报契约（gRPC / Kafka 双通道）

Proto 源码见 [`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto)，Kafka 生产者实现见 [`pkg/report/kafka.go`](../pkg/report/kafka.go)，参考消费与 PostgreSQL 账本实现见 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 与 [`pkg/controlplane/ledger/postgres.go`](../pkg/controlplane/ledger/postgres.go)。

`ai_gateway.reporting.usage` 与 `ai_gateway.reporting.billing` 各自独立支持 **gRPC** 或 **Kafka** 两种后端（二选一，由 `backend` 或配置块自动识别，不允许单通道同时配置 `grpc_address` 与 `kafka.brokers`）：

### 3.1 `UsageReport`（异步用量与 User Prompt 审计明细）

- **投递特征**：通过本地有界持久化 Outbox 异步批量发送，绝不阻塞线上推理请求。
- **幂等键与关联键**：
  - `report.event_id`：全局唯一幂等键（PostgreSQL 使用 `ON CONFLICT (event_id) DO NOTHING`，重复条目也视为已收妥）。
  - `report.request_uuid`：与 `BillingEvent.request_uuid` 关联，**不要求有序到达**。
- **gRPC 通道**（`govoy.aigw.v1.UsageIngest/Report`）：
  - 数据库临时故障/连接池耗尽返回 `Ack.rejected` 且 `retryable: true`（数据面留在本机 Outbox 指数退避重试）；
  - 缺少必填 `event_id`/`request_uuid` 或节点越权返回 `retryable: false`（数据面丢弃并记指标）。
- **Kafka 通道**：
  - 默认 Topic：`aigw.usage.v1`，Value 为 Protobuf 序列化后的单条 `UsageReport`；
  - 携带标准 Header：`x-aigw-event-id`、`x-aigw-request-uuid`、`x-aigw-node-id`、`x-aigw-team-id`、`x-aigw-content-type`、`x-aigw-schema-version`。

### 3.2 `BillingEvent`（强持久复式账务状态机）

- **投递语义**：写入本地有界持久化 Outbox 后 **AT-LEAST-ONCE** 投递（gRPC `govoy.aigw.v1.BillingIngest/Publish` 或 Kafka Topic `aigw.billing.v1`，按 `reservation_id` 分区保序，额外携带 `x-aigw-event-type` Header）；进程优雅停机时优先 flush Billing 再 flush Usage。
- **单请求事件模型**（同一 `reservation_id`）：
  1. 配额预留成功立刻触发：`BILLING_RESERVE`（携带 `estimated_amount_micros`，精度 `int64` micros = `1e-6` 币种单位）。
  2. 请求结束时（无论成功、Fallback 切换后失败、还是流式中途取消）有且仅有一个终态事件：
     - 拿到可用 usage（含流式部分估算）→ `BILLING_SETTLE`（按差额退补，金额仍用 `int64` micros）；
     - 确定未产生计费调用（例如首字节前全部 `401/429` 或本地限流）→ `BILLING_RELEASE`；
     - 已发出请求但结果不确定（超时、连接中断、无法解析）→ `BILLING_UNKNOWN`（**控制面严禁视为零成本自动解冻**，需保留预留并由巡检任务匹配迟到的 `UsageReport` 对账，或超 TTL 写入 `BILLING_EXPIRE` 待人工 `BILLING_ADJUST`）。

### 3.3 全栈 Docker Compose 运行参考

[`deploy/docker-compose.yml`](../deploy/docker-compose.yml) 已编排 PostgreSQL 16 + Redis 7 + Kafka 3.9 + 控制面 + `go-voy` 一键启动；参考控制面 `cmd/aigw-control-plane` 支持 `pgx/v5/stdlib` 真实 PostgreSQL 接线、`/healthz` & `/readyz` 探针以及 Fail-Fast 约束（显式配置了 `AIGW_POSTGRES_DSN` 但连不上时拒绝降级内存并直接非零退出）：

```bash
# 使用内置 PostgreSQL + Redis + Kafka 一键启动
docker compose -f deploy/docker-compose.yml up -d --build

# 如需连接外部生产 PG（RDS / Cloud SQL / 自建 PG），通过环境变量覆盖 DSN
export AIGW_POSTGRES_DSN="postgres://user:pass@pg-host:5432/aigw_ledger?sslmode=verify-full"
docker compose -f deploy/docker-compose.yml up -d --build
```
