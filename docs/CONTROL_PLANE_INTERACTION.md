# go-voy 数据面与控制面交互契约（Control Plane Interaction）

> 定位：`go-voy` 是**无状态、可独立扩展部署的 AI 网关数据面**；本仓库不包含配置下发控制面（Control Plane / xDS Management Server），只规定外部控制面如何通过 **xDS（下行热加载）** 与 **UsageIngest / BillingIngest（上行用量与账务同步）** 同 `go-voy` 对接，以及参考记账服务 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 的 PostgreSQL 持久化部署方式。

---

## 1. 整体交互边界

```text
                +----------------------------------------------------------+
                |                     外部控制面 (Control Plane)             |
                |  - Config / xDS Server (port 18010, Envoy SotW ADS)      |
                |  - UsageIngest Server   (port 18011, govoy.aigw.v1)      |
                |  - BillingIngest Server (port 18012, govoy.aigw.v1)      |
                +------+---------------------+--------------------+--------+
                       |                     ^                    ^
         (1) gRPC/mTLS | ADS Downlink        | (2) UsageBatch     | (3) BillingBatch
         SotW 热下发    |                     |     异步批量审计     |     有界 Outbox 账务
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
1. **数据面零数据库直连**：`go-voy` 永远不访问业务 PostgreSQL；所有配额热状态走 Redis，账务与审计走 gRPC 上报到控制面落库。
2. **故障域隔离**：ADS（配置下发）、UsageIngest（高吞吐用量审计）、BillingIngest（强持久计费账务）采用三条独立 gRPC 通道，互不拖慢，也不会因为控制面重启导致线上 AI 推理中断。
3. **Make-Before-Break 热加载**：所有 xDS 推送先在 [`pkg/xds/coordinator`](../pkg/xds/coordinator/coordinator.go) 完成依赖对齐与校验；校验通过后原子切换 `RuntimeSnapshot` 与 `RouteProvider`，在途 HTTP/SSE 长连接不受任何影响；坏配置直接 NACK 保留上一个可用快照。

---

## 2. 下行通道：Envoy SotW ADS 配置热加载契约

- **gRPC Service**：`envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources`
- **参考配置**：在 `go-voy` Bootstrap 的 `istio.ads` 配置控制面地址与 mTLS 证书（参见 [`configs/aigw-m6-bootstrap.yaml`](../configs/aigw-m6-bootstrap.yaml)）。
- **Proto 定义**：[`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto)（6 个自定义资源）+ Envoy v3 标准资源（CDS / EDS / RDS / SDS）。

### 2.1 下行资源表与命名规则

每条 `DiscoveryResponse` **只能包含同一 `type_url`** 的资源；`go-voy` 对资源名的严格校验见 [`pkg/xds/ads/client.go`](../pkg/xds/ads/client.go) 与 [`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go)：

| 逻辑类别 | `type_url` | 标识提取字段 | 订阅模式 | 控制面下发命名约束 |
|---|---|---|---|---|
| CDS | `type.googleapis.com/envoy.config.cluster.v3.Cluster` | `Cluster.name` | Wildcard (`[]`) | 非空且不可与静态 Cluster 重名；可携带 `metadata.filter_metadata["go_voy.aigw"]` |
| EDS | `type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment` | **`cluster_name`**（非 `name`） | 动态按名 | 仅当 CDS 下发 `EDS` Cluster 后，数据面更新 `resource_names` 订阅其 `eds_cluster_config.service_name`（默认等于 cluster name）；支持 `0` endpoints |
| RDS | `type.googleapis.com/envoy.config.route.v3.RouteConfiguration` | `RouteConfiguration.name` | 按 HCM `route_config_name` | 如 `"ai_routes"`；Route 可附 `typed_per_filter_config["go_voy.filters.http.aigw"]` |
| SDS | `type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret` | `Secret.name` | 动态按名 | 仅推送被 Listener TLS / CDS / ProviderPool / VirtualKey 引用的 Secret |
| TeamMember | `type.googleapis.com/govoy.aigw.v1.TeamMemberConfig` | `name` | Wildcard (`[]`) | 严格格式：`"tm/<team_id>/<member_id>"` |
| VirtualKey | `type.googleapis.com/govoy.aigw.v1.VirtualKeyConfig` | `name` | Wildcard (`[]`) | `key_id` 匹配 `^vk_[a-z0-9_]{5,29}$`；`name == "vk/" + key_id` |
| ProviderPool | `type.googleapis.com/govoy.aigw.v1.ProviderPool` | `name` | Wildcard (`[]`) | 必须以 `"pool/"` 开头 |
| FallbackPolicy | `type.googleapis.com/govoy.aigw.v1.FallbackPolicy` | `name` | Wildcard (`[]`) | 必须以 `"fallback/"` 开头；`target_refs` 形如 `"pool/<p>"` 或 `"pool/<p>/target/<t>"` |
| RateLimitPolicy | `type.googleapis.com/govoy.aigw.v1.RateLimitPolicy` | `name` | Wildcard (`[]`) | 必须以 `"ratelimit/"` 开头；`failure_mode` 必填（禁止 `UNSPECIFIED`） |
| QuotaPolicy | `type.googleapis.com/govoy.aigw.v1.QuotaPolicy` | `name` | Wildcard (`[]`) | 必须以 `"quota/"` 开头；`UNIT_MICROS` 必填 3 位大写 ISO-4217 `currency`，`UNIT_TOKENS` 禁填 `currency` |

### 2.2 协议细节与状态协同

1. **空订阅哨兵 `["__none__"]`**：
   - 若某 `go-voy` 节点尚未发现任何 `EDS` 服务名或动态 `SDS` 引用名，其首条 `DiscoveryRequest.resource_names` 会发送 `["__none__"]`。
   - **控制面要求**：遇到 `["__none__"]` 应返回空的 `DiscoveryResponse`（`resources: []`）或挂起等待新资源到达后再推，**切勿将其视为非法资源名而返回 gRPC 错误**。
2. **SotW 全量替换语义**：
   - Wildcard 资源（`CDS` 与 6 类 `govoy.aigw.v1` 资源）每次推送必须代表该节点当前**权威全量集合**；从集合中删除某条目即表示数据面应卸载该资源。
   - 若基于 `go-control-plane/pkg/cache/v3` 开发外部控制面，对 6 类自定义资源请使用全量快照适配器（避免只下发增量变更导致数据面残留已删除密钥）。
3. **Listener 下游 TLS/mTLS 证书的 SDS 热轮换**：
   - 当 `govoy.yaml` 中 Listener 配置了 `tls.server_certificate_secret`（如 `sds/ingress-cert`）或 `tls.validation_context_secret`（如 `sds/client-ca`），`go-voy` 启动时即在 `SDS` 订阅中主动带上这些 secret 名称；证书未就绪前 `/ready` 返回 `503 warming`。
   - 轮换证书时只需通过 ADS 推送新版本 `Secret`（`tls_certificate` / `validation_context`）：**已有长连接/SSE 流不断连**，此后每一次新 TLS 握手通过 `GetConfigForClient` 实时读取最新证书与信任 CA。
4. **推荐推送顺序与 Warming / NACK**：
   - 新增或更新建议顺序：`SDS` → `CDS` → (`EDS`) → `TeamMember / RateLimit / Quota / ProviderPool / Fallback / VirtualKey` → `RDS`。
   - 数据面收到引用尚不齐全的中间推送会自动暂存并保持上一代快照，不会中断服务；
   - 若控制面下发非法配置（如私有 IP `base_url` 触发 SSRF 防护、超限 `max_fallback_attempts`、非法 HMAC digest 长度），`go-voy` 回送 Envoy 标准 **NACK**（`version_info` 维持上一成功版本，`response_nonce` 指向被拒响应，`error_detail` 携带脱敏失败原因）。控制面收到 NACK 后应告警并停止死循环重推同一坏版本。
5. **最小权限节点隔离（NodeAuthorizer）**：
   - 参考 [`pkg/controlplane/authz.go`](../pkg/controlplane/authz.go)，外部控制面应从 ADS `stream.Context()` 解析节点 mTLS 客户端证书的 SAN/CN 与 `DiscoveryRequest.node.id`，仅向该节点推送授权团队下的 `VirtualKeyConfig` 与实际引用的 `SDS` 上游 API Key / HMAC 密钥。

### 2.3 VirtualKey 校验与 SDS Secret 格式约定

- 终端客户端通过 `Authorization: Bearer <key_id>.<secret>` 或 Anthropic 风格的 `x-api-key: <key_id>.<secret>` 携带虚拟密钥。
- `SDS` 下发约定：
  - **HMAC 密钥**与**厂商上游 API Key**：使用 `tlsv3.Secret_GenericSecret`（`generic_secret.secret` 为 InlineBytes / 裸字节，**不要**外层包 JSON）。
  - **VirtualKeyConfig.verifier**：`algorithm = ALGORITHM_HMAC_SHA256`，`secret_name` 指向 HMAC `GenericSecret`，`digest = HMAC_SHA256(hmac_key, "<key_id>.<secret>")`（严格 32 字节）。

### 2.4 多协议上行目标与 Envoy 扩展字段组装示例

`CDS` Cluster 的 `metadata.filter_metadata["go_voy.aigw"]` 通过 `api_style` 指定上游厂商协议（由 `pkg/aigw/codec` 配合 `aiconv` 自动完成跨协议请求、非流式响应与增量 SSE 事件转换，并注入对应认证头）：

| `api_style` / `provider` | 上行认证头（数据面注入） | 默认目标 Path（未配 `prefix_rewrite` 时） |
|---|---|---|
| `API_STYLE_OPENAI_CHAT_COMPLETIONS` | `Authorization: Bearer <key>` | `/v1/chat/completions` |
| `API_STYLE_OPENAI_RESPONSES` | `Authorization: Bearer <key>` | `/v1/responses` |
| `API_STYLE_ANTHROPIC_MESSAGES` | `x-api-key: <key>` + `anthropic-version: 2023-06-01` | `/v1/messages` |
| `provider: "azure"` / `"azure_openai"` | `api-key: <key>`（保留 query 参数 `api-version`） | 沿用路由或 `prefix_rewrite` |

Go 控制面组装示例：

```go
// CDS Cluster metadata:
st, _ := structpb.NewStruct(map[string]any{
    "provider":           "anthropic",
    "base_url":           "https://api.anthropic.com", // 仅 origin；先过安全域名/SSRF白名单
    "api_style":          "API_STYLE_ANTHROPIC_MESSAGES",
    "supports_streaming": true,
})

// RDS Route TypedPerFilterConfig:
aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{
    ProviderPool:    "pool/primary_openai",
    FallbackPolicy:  "fallback/openai_to_anthropic",
    RateLimitPolicy: "ratelimit/default",
    QuotaPolicy:     "quota/daily_usd",
    AllowStreaming:  true,
})
```

---

## 3. 上行通道：UsageIngest 与 BillingIngest 对接契约

Proto 源码见 [`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto)，参考消费与 PostgreSQL 账本实现见 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 与 [`pkg/controlplane/ledger`](../pkg/controlplane/ledger/postgres.go)。

### 3.1 `govoy.aigw.v1.UsageIngest/Report`（异步用量与审计明细）

- **调用特征**：数据面内存环形队列按 `batch_size` / `flush_interval` 异步聚合发送 `UsageBatch{ reports }`；队列满时允许丢最旧条目，绝不阻塞线上请求。
- **幂等键与关联键**：
  - `report.event_id`：全局唯一幂等键（PostgreSQL 使用 `ON CONFLICT (event_id) DO NOTHING`，重复条目也必须在 `Ack.accepted` 中确认为已收妥）。
  - `report.request_uuid`：与 `BillingEvent.request_uuid` 关联，**不要求有序到达**。
- **响应规则 (`Ack`)**：
  - 数据库临时故障/连接池耗尽：写入 `Ack.rejected` 且 **`retryable: true`**（数据面留在本机 Outbox / 重试队列指数退避重试）。
  - 缺少必填 `event_id`/`request_uuid` 或 mTLS 节点越权：写入 `Ack.rejected` 且 **`retryable: false`**（数据面丢弃并记录丢弃指标）。

### 3.2 `govoy.aigw.v1.BillingIngest/Publish`（强持久账务状态机）

- **投递语义**：`go-voy` 写入本地有界持久化 Outbox 后上送控制面，**AT-LEAST-ONCE** 重传直至控制面返回 accepted（或 `retryable: false`）；进程优雅停机时优先 flush Billing 再 flush Usage。
- **单请求事件模型**（同一 `reservation_id`）：
  1. 配额预留成功立刻触发：`BILLING_RESERVE`（携带 `estimated_amount_micros`，精度 `int64` micros = `1e-6` 币种单位）。
  2. 请求结束时（无论成功、Fallback 切换后失败、还是流式中途取消）有且仅有一个终态事件：
     - 拿到可用 usage（含流式部分估算）→ `BILLING_SETTLE`（按差额退补，金额仍用 `int64` micros）；
     - 确定未产生计费调用（例如首字节前全部 `401/429` 或本地限流）→ `BILLING_RELEASE`；
     - 已发出请求但结果不确定（超时、连接中断、无法解析）→ `BILLING_UNKNOWN`（**控制面严禁视为零成本自动解冻**，需保留预留并由巡检任务匹配迟到的 `UsageReport` 对账，或超 TTL 写入 `BILLING_EXPIRE` 待人工 `BILLING_ADJUST`）。

### 3.3 外部或 Docker PostgreSQL 运行参考

参考控制面 `cmd/aigw-control-plane` 已支持 `pgx/v5/stdlib` 真实 PostgreSQL 接线、`/healthz` & `/readyz` 探针以及 Fail-Fast 约束（显式配置了 DSN 但连不上时拒绝降级内存并直接非零退出）：

- **Docker 内置 PG + Redis 一键启动**：
  `docker compose -f deploy/docker-compose.yml --profile local-pg up -d --build`
- **连接外部生产 PG（RDS / Cloud SQL / 自建 PG）**：
  `export AIGW_POSTGRES_DSN="postgres://user:pass@pg-host:5432/aigw_ledger?sslmode=verify-full"`
  `docker compose -f deploy/docker-compose.yml up -d --build`
