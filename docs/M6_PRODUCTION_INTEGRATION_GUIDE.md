# M6 生产级落地与控制面/多协议/入口集成指导文档

> 状态：可执行实施指南（面向后续开发 Agent 与控制面/运维对接团队）  
> 日期：2026-12-12  
> 上游基线：M0–M5 均已完成，数据面 [`cmd/govoy`](../cmd/govoy) 与参考账本控制面 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 已通过 `go build ./...`、`go vet ./...`、`buf lint` 与 `go test -count=1 ./...`  
> 关联契约：[`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto)、[`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto)、[`docs/ISTIO_AI_GATEWAY_DESIGN.md`](ISTIO_AI_GATEWAY_DESIGN.md)、[`docs/AIGW_M0_DECISIONS.md`](AIGW_M0_DECISIONS.md)

---

## 0. 给执行 Agent 的核心指令

本文档聚焦“从已完成的数据面核心（M0–M5）到生产完整上线”所剩余的**四块生产拼图 + 一套全栈验证方案**：

1. **PostgreSQL 真实接线与 Docker 启动**（既允许外接生产 PostgreSQL，也允许 Docker Compose 一键启动本地 PostgreSQL）；
2. **外部控制面 Proto 对接契约**（说明 `config.proto` 与 `report.proto` 如何与独立控制面双向对接，不在本仓库重写整套配置中心）；
3. **多协议适配（集成 `github.com/kuangjm123/aiconv`）**（在 OpenAI / Anthropic / Azure / Responses API 之间互转请求、响应与流式 SSE 事件）；
4. **数据面入口完善**（下游 TLS/mTLS + SDS 热轮换、HTTP/2 多路复用支持、连接保护、可信代理头清洗与零丢包摘流）；
5. **集成验证方案**（Linux `-race` CI 门禁、真实 PostgreSQL/Redis 集成测试、Docker 全栈故障注入与端到端验收矩阵）。

开始编码前必须遵守以下五条铁律：

- **数据面仍严禁直连业务数据库**：PostgreSQL 只由控制面 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go)（或外部控制面）独占写入；数据面仅保留 Redis 热策略状态与本地有界文件 Outbox。
- **PostgreSQL 接线禁止静默降级**：当控制面显式配置了 `storage.postgres.dsn_env`（或相应环境变量非空）但建连/`Ping` 失败时，进程必须 **fail-fast 退出**，绝不允许在生产环境悄悄回退为 `MemoryStore` 导致重启丢账；仅当未配置 DSN 时才可显式进入内存开发模式。
- **严守已冻结 Proto 契约**：[`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto) 与 [`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto) 为数据面与控制面的唯一线协议边界，外部控制面严格按 §2 对接；数据面侧不破坏现有 `aigw.v1` 消息与 `int64` micros 记账语义。
- **跨协议转换隔离在 `pkg/aigw/codec/`**：不要把 `aiconv` 类型直接泄漏进 `pkg/router`、`pkg/upstream` 或 `pkg/hcm`；核心流转继续保持协议无关，由 `aigw` filter + `codec` 桥接完成适配。
- **所有入口升级保持向后兼容**：新增下游 TLS、HTTP/2、连接并发上限和可信代理边界后，现有 M0–M5 的 HTTP/1.1 明文 Bootstrap 配置及测试必须继续无改动通过。

---

## 1. PostgreSQL 接线与 Docker 部署方案

当前仓库已完整实现 PostgreSQL DDL（[`pkg/controlplane/ledger/schema.sql`](../pkg/controlplane/ledger/schema.sql)）与 `database/sql` 实现（[`PostgresStore`](../pkg/controlplane/ledger/postgres.go)），但 [`go.mod`](../go.mod) 尚未引入 PostgreSQL 驱动，且 [`cmd/aigw-control-plane/main.go`](../cmd/aigw-control-plane/main.go) 硬编码使用 `ledger.NewMemoryStore()`。

### 1.1 目标模式切换策略

```text
启动 aigw-control-plane
  ├─ 读取 cfg.Storage.Postgres.DSNEnv（默认 AIGW_POSTGRES_DSN）对应环境变量
  ├─ 情况 A（DSN 非空，外接 PG 或 Docker PG）：
  │    1. 使用 pgx/v5/stdlib 打开 *sql.DB 并配置连接池参数
  │    2. 5s 超时执行 db.PingContext(ctx)
  │    3. 若 cfg.Storage.Postgres.AutoMigrate == true（默认 true），执行 store.InitSchema(ctx)
  │    4. 任一步失败 -> log.Fatalf 并退出（绝不回退 MemoryStore）
  └─ 情况 B（DSN 为空）：
       - 若 cfg.Storage.Postgres.Require == true -> log.Fatalf（生产强制约束）
       - 否则显式打印警告日志 "storage.postgres not configured; running with IN-MEMORY ledger (NON-PERSISTENT)"，使用 ledger.NewMemoryStore()
```

### 1.2 依赖与代码改造清单

#### 1.2.1 `go.mod` 引入纯 Go PG 驱动
使用 `github.com/jackc/pgx/v5/stdlib`（纯 Go，零 CGO 依赖，兼容 Linux/Windows 静态编译及 `database/sql` 的 `$1/$2` 占位符语法，与 [`pkg/controlplane/ledger/postgres.go`](../pkg/controlplane/ledger/postgres.go) 完全一致）：

```powershell
go get github.com/jackc/pgx/v5/stdlib@latest
```

#### 1.2.2 扩展 `pkg/controlplane/config.go`
在 [`pkg/controlplane/config.go`](../pkg/controlplane/config.go) 中补充 `Server.HealthAddress` 与 `Storage.Postgres` 连接池/迁移选项：

```go
type Config struct {
	Server struct {
		UsageAddress   string `yaml:"usage_address"`
		BillingAddress string `yaml:"billing_address"`
		HealthAddress  string `yaml:"health_address"` // 新增：默认 ":18080"，暴露 /healthz /readyz
		SweepInterval  string `yaml:"sweep_interval"`
	} `yaml:"server"`
	Storage struct {
		Postgres struct {
			DSNEnv          string `yaml:"dsn_env"`           // 默认 AIGW_POSTGRES_DSN
			AutoMigrate     *bool  `yaml:"auto_migrate"`      // 默认 true，执行 InitSchema
			Require         bool   `yaml:"require"`           // 生产置 true：无 DSN 直接拒绝启动
			MaxOpenConns    int    `yaml:"max_open_conns"`    // 默认 25
			MaxIdleConns    int    `yaml:"max_idle_conns"`    // 默认 10
			ConnMaxLifetime string `yaml:"conn_max_lifetime"` // 默认 30m
			PingTimeout     string `yaml:"ping_timeout"`      // 默认 5s
		} `yaml:"postgres"`
	} `yaml:"storage"`
	// TLS 与 Security 保持现有字段不变
}
```

#### 1.2.3 更新 `cmd/aigw-control-plane/main.go`
在 [`cmd/aigw-control-plane/main.go`](../cmd/aigw-control-plane/main.go) 中：
1. 匿名导入驱动 `_ "github.com/jackc/pgx/v5/stdlib"`。
2. 抽离 `openLedgerStore(ctx context.Context, cfg *controlplane.Config) (ledger.LedgerStore, func() error, error)`：
   - 解析 `dsnEnv`（默认 `"AIGW_POSTGRES_DSN"`），读取 `os.Getenv(dsnEnv)`；
   - `sql.Open("pgx", dsn)`，设置 `SetMaxOpenConns`、`SetMaxIdleConns`、`SetConnMaxLifetime`；
   - `PingContext` 成功后如 `autoMigrate` 为 `true` 则调用 `pgStore.InitSchema(ctx)`；
   - 返回 `cleanup` 函数（`db.Close`）。
3. 启动轻量 HTTP 健康检查端口（`cfg.Server.HealthAddress`）：
   - `/healthz`：存活探针返回 `200 ok`；
   - `/readyz`：若使用 PG 则执行短超时 `db.PingContext` 返回 `200` / `503`。
4. 在 `<-ctx.Done()` 后依次执行：`usageSrv.GracefulStop()`、`billingSrv.GracefulStop()`、等待 sweeper 退出、再关闭 `healthSrv` 与 `db.Close()`。

### 1.3 外接 PostgreSQL 配置与启动方式

创建参考配置 `configs/control-plane.yaml`：

```yaml
server:
  usage_address: 0.0.0.0:18011
  billing_address: 0.0.0.0:18012
  health_address: 0.0.0.0:18080
  sweep_interval: 10s

storage:
  postgres:
    dsn_env: AIGW_POSTGRES_DSN
    auto_migrate: true
    require: false # 生产环境建议设为 true
    max_open_conns: 25
    max_idle_conns: 10
    conn_max_lifetime: 30m
    ping_timeout: 5s
```

外接托管 PG（RDS / Cloud SQL / 自建 PG）启动示例：

```bash
export AIGW_POSTGRES_DSN="postgres://aigw:STRONG_PASSWORD@pg.prod.internal:5432/aigw_ledger?sslmode=verify-full&sslrootcert=/etc/aigw/pki/pg-ca.pem"
./aigw-control-plane -c configs/control-plane.yaml
```

> 安全提醒：切勿将真实密码写入 YAML 或命令行参数；必须通过环境变量或密钥挂载文件传入，并在控制面日志中严禁打印完整 DSN。

### 1.4 Docker 镜像与双模式 Compose 部署

#### 1.4.1 多阶段 Dockerfile（零 CGO 静态编译）
- `deploy/Dockerfile.govoy`：编译 `./cmd/govoy`，创建 `/var/lib/govoy/outbox/{usage,billing}` 可写卷目录并指定非 root UID/GID 运行。
- `deploy/Dockerfile.controlplane`：编译 `./cmd/aigw-control-plane`，复制默认配置，暴露 `18011`、`18012`、`18080`。

```dockerfile
# deploy/Dockerfile.controlplane（Dockerfile.govoy 同理替换目标包）
FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/aigw-control-plane ./cmd/aigw-control-plane

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/aigw-control-plane /usr/local/bin/aigw-control-plane
ENTRYPOINT ["/usr/local/bin/aigw-control-plane"]
```

#### 1.4.2 双模式 `deploy/docker-compose.yml`
利用 Compose **profile** 同时满足“Docker 一键拉起本地 PG”与“连接外部已有 PG”两种需求：

```yaml
services:
  postgres:
    image: postgres:16-alpine
    profiles: ["local-pg"]
    environment:
      POSTGRES_USER: ${PG_USER:-aigw}
      POSTGRES_PASSWORD: ${PG_PASSWORD:-aigw_dev_pass}
      POSTGRES_DB: ${PG_DB:-aigw_ledger}
    ports: ["5432:5432"]
    volumes: ["pg_data:/var/lib/postgresql/data"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${PG_USER:-aigw} -d ${PG_DB:-aigw_ledger}"]
      interval: 3s
      timeout: 3s
      retries: 10

  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 3s
      timeout: 3s
      retries: 10

  control-plane:
    build:
      context: ..
      dockerfile: deploy/Dockerfile.controlplane
    command: ["-c", "/etc/aigw/control-plane.yaml"]
    environment:
      # local-pg 模式默认连内置 postgres 服务；外接 PG 时覆盖 AIGW_POSTGRES_DSN 即可
      AIGW_POSTGRES_DSN: ${AIGW_POSTGRES_DSN:-postgres://aigw:aigw_dev_pass@postgres:5432/aigw_ledger?sslmode=disable}
    volumes:
      - ../configs/control-plane.yaml:/etc/aigw/control-plane.yaml:ro
    ports: ["18011:18011", "18012:18012", "18080:18080"]
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://127.0.0.1:18080/readyz"]
      interval: 5s
      timeout: 3s
      retries: 10

  govoy:
    build:
      context: ..
      dockerfile: deploy/Dockerfile.govoy
    command: ["-c", "/etc/govoy/bootstrap.yaml"]
    depends_on:
      redis: { condition: service_healthy }
      control-plane: { condition: service_healthy }
    volumes:
      - ../configs/aigw-m5-bootstrap.yaml:/etc/govoy/bootstrap.yaml:ro
      - govoy_outbox:/var/lib/govoy/outbox
    ports: ["10080:10080", "9901:9901"]

volumes:
  pg_data:
  govoy_outbox:
```

两种启动命令对比：
- **模式一（Docker 内置 PG 一键启动）**：
  `docker compose -f deploy/docker-compose.yml --profile local-pg up -d --build`
- **模式二（外接外部 PG 启动）**：
  `AIGW_POSTGRES_DSN="postgres://user:pass@external-pg:5432/aigw?sslmode=require" docker compose -f deploy/docker-compose.yml up -d --build`

---

## 2. 外部控制面 Proto 对接契约

如果你将配置中心 / ADS 推送服务作为独立控制面项目部署，而 `go-voy` 作为纯粹可分离部署的数据面，**外部控制面只需严格实现以下三条独立 gRPC 通道契约**，即可与 `go-voy` 无缝对接。

### 2.1 三条逻辑通道总览

| 通道 | gRPC Service | 方向 | 协议/Proto | 故障与安全基线 |
|---|---|---|---|---|
| 配置下发 (xDS) | `envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources` | 控制面 -> `govoy` | 标准 Envoy SotW ADS + `govoy.aigw.v1`（[`config.proto`](../api/aigw/v1/config.proto)） | 独立端口（建议 `18010`）；mTLS 验证客户端证书；断线重连 `govoy` 保留 last-known-good |
| 用量审计 (Usage) | `govoy.aigw.v1.UsageIngest/Report` | `govoy` -> 控制面 | [`report.proto`](../api/aigw/v1/report.proto) | 独立端口（建议 `18011`）；unary 批量 RPC；容许满队列丢最旧，绝不阻塞代理请求 |
| 账务流水 (Billing) | `govoy.aigw.v1.BillingIngest/Publish` | `govoy` -> 控制面 | [`report.proto`](../api/aigw/v1/report.proto) | 独立端口（建议 `18012`）；unary 批量 RPC；`govoy` 强制有界持久 Outbox 至少一次投递 |

### 2.2 xDS 下行资源表与命名约束

外部控制面推送的每一条 `DiscoveryResponse` 都**只能包含同一种 `type_url`**，且每个 `Any` 资源内部提取标识字段如下表（参见 [`pkg/xds/xds.go`](../pkg/xds/xds.go)、[`pkg/xds/ads/client.go`](../pkg/xds/ads/client.go#L396-L410)、[`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go)）：

| 类别 | `type_url` | 资源标识字段 | 订阅模式 | 数据面命名校验规则 |
|---|---|---|---|---|
| CDS | `type.googleapis.com/envoy.config.cluster.v3.Cluster` | `name` | Wildcard (`[]`) | 非空且不可与静态 Cluster 重名；可附 `metadata.filter_metadata["go_voy.aigw"]` |
| EDS | `type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment` | **`cluster_name`**（非 `name`） | 动态按名订阅 | 仅当 CDS 下发 `Cluster_EDS` 后，数据面通过 `SetResourceNames` 订阅其 `eds_cluster_config.service_name`（默认为 cluster `name`）；支持 `0` 个 endpoint |
| RDS | `type.googleapis.com/envoy.config.route.v3.RouteConfiguration` | `name` | 按 HCM `route_config_name` 订阅 | 如 `"ai_routes"`；Route 可附 `typed_per_filter_config["go_voy.filters.http.aigw"]` |
| SDS | `type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret` | `name` | 动态按名订阅 | 仅推送被 CDS/Pool/VK 实际引用的 Secret；GenericSecret 直接放裸字节，不要包 JSON |
| TeamMember | `type.googleapis.com/govoy.aigw.v1.TeamMemberConfig` | `name` | Wildcard (`[]`) | `name` 必须严格等于 `"tm/<team_id>/<member_id>"` |
| VirtualKey | `type.googleapis.com/govoy.aigw.v1.VirtualKeyConfig` | `name` | Wildcard (`[]`) | `key_id` 匹配 `^vk_[a-z0-9_]{5,29}$`；`name` 必须等于 `"vk/<key_id>"`；32 字节 HMAC-SHA256 `digest` |
| ProviderPool | `type.googleapis.com/govoy.aigw.v1.ProviderPool` | `name` | Wildcard (`[]`) | 必须以 `"pool/"` 开头 |
| FallbackPolicy | `type.googleapis.com/govoy.aigw.v1.FallbackPolicy` | `name` | Wildcard (`[]`) | 必须以 `"fallback/"` 开头；`target_refs` 为 `"pool/<pool>"` 或 `"pool/<pool>/target/<target>"` |
| RateLimitPolicy | `type.googleapis.com/govoy.aigw.v1.RateLimitPolicy` | `name` | Wildcard (`[]`) | 必须以 `"ratelimit/"` 开头；`failure_mode` 必填（禁止 `UNSPECIFIED`） |
| QuotaPolicy | `type.googleapis.com/govoy.aigw.v1.QuotaPolicy` | `name` | Wildcard (`[]`) | 必须以 `"quota/"` 开头；`UNIT_MICROS` 必填 3 位 ISO-4217 `currency`，`UNIT_TOKENS` 禁填 `currency` |

### 2.3 SotW 协议交互与全量删除约定

1. **初始握手与空订阅哨兵**：
   - `govoy` 建连后立刻为每种已启用资源发送首条 `DiscoveryRequest`（携带 `node.id`、`node.cluster`）。
   - 对于按名动态订阅的 `SDS` 和 `EDS`，在还未从 CDS/Pool/VK 发现引用名之前，数据面发送 `resource_names: ["__none__"]`；**外部控制面遇到 `["__none__"]` 应返回空的 `resources: []` 或等待真实名称到来后再推，切勿返回错误**。
2. **权威全量替换语义（SotW）**：
   - 六类 AI 自定义资源与 CDS 每次推送均为**该节点该 TypeURL 下的权威全量集合**。
   - **若控制面使用 `go-control-plane/pkg/cache/v3`**：`SnapshotCache` 原生适合 `CDS/EDS/RDS/SDS`；对于 6 类 AI 自定义资源，若使用 `LinearCache`，务必设置自定义全量响应适配器或 `FullStateCache`（确保“从集合移除即不出现在响应中”），再由 `MuxCache` 按 `TypeURL` 分发。
3. **Make-Before-Break 推荐推送顺序**：
   - 新增/变更：`SDS` -> `CDS` -> (`EDS` 若使用 EDS) -> `TeamMember` / `RateLimit` / `Quota` / `ProviderPool` / `Fallback` / `VirtualKey` -> `RDS`。
   - 数据面 [`Coordinator`](../pkg/xds/coordinator/coordinator.go) 在所有依赖未就绪时自动保持旧快照运行并上报 `warming` 状态，直到全部依赖就绪才原子切换 `RuntimeSnapshot` 与 `RouteProvider`。
   - 若控制面推送了非法引用、SSRF `base_url`（受 [`SecurityPolicy`](../pkg/aigw/security.go) 拦截）、或超过 `max_fallback_attempts` 上限的配置，数据面会发送 **NACK**（`version_info` 维持上一个 ACK 版本，`response_nonce` 指向被拒响应的 nonce，`error_detail` 携带脱敏错误原因）。控制面必须记录 NACK 告警且不能把同一个坏版本死循环重推。
4. **节点最小权限裁剪**：
   - 外部控制面应解析 ADS `stream.Context()` 的客户端 mTLS 证书（参考 [`pkg/controlplane/authz.go`](../pkg/controlplane/authz.go) 中的 `PeerIdentityFromContext` 与 `NodeAuthorizer.FilterSnapshot`），校验节点允许接入的团队、集群及引用到的 Secret，避免把全部租户的 VirtualKey HMAC 秘钥或上游 API Key 广播给无关节点。

### 2.4 VirtualKey 生成与校验对齐规则

- 明文 Token 格式（仅发给业务终端，控制面与数据面均不落库明文）：`"<key_id>.<secret>"`，例如 `vk_prod001.9f8e7d6c5b4a...`。
- 控制面保存一把高熵 `hmac_key` 并通过 **SDS `GenericSecret`** 下发（裸字节）。
- 控制面写入 `VirtualKeyConfig.verifier`：
  - `algorithm = ALGORITHM_HMAC_SHA256`
  - `version = 1`（轮换递增）
  - `secret_name = "aigw/hmac-v1"`（对应 SDS Secret 名）
  - `digest = HMAC_SHA256(hmac_key, "<key_id>.<secret>")`（正好 32 字节）

### 2.5 控制面组装 Envoy 扩展字段 Go 示例

```go
// 1) 为 CDS Cluster 附加 go_voy.aigw ProviderClusterConfig
st, _ := structpb.NewStruct(map[string]any{
    "provider":           "openai",
    "base_url":           "https://api.openai.com", // 仅 origin，控制面务必先过 BaseURLPolicy.Validate
    "api_style":          "API_STYLE_OPENAI_CHAT_COMPLETIONS",
    "supports_streaming": true,
})
cluster := &clusterv3.Cluster{
    Name: "openai_main",
    // ... 标准 ClusterDiscoveryType / LoadAssignment / TransportSocket (TLS+SDS) ...
    Metadata: &corev3.Metadata{
        FilterMetadata: map[string]*structpb.Struct{"go_voy.aigw": st},
    },
}

// 2) 为 RDS Route 附加 go_voy.filters.http.aigw AiRouteConfig
aiAny, _ := anypb.New(&aigwv1.AiRouteConfig{
    ProviderPool:    "pool/openai",
    FallbackPolicy:  "fallback/openai_to_anthropic",
    RateLimitPolicy: "ratelimit/default",
    QuotaPolicy:     "quota/daily_usd",
    AllowStreaming:  true,
})
route := &routev3.Route{
    Name:  "chat_completions",
    Match: &routev3.RouteMatch{PathSpecifier: &routev3.RouteMatch_Prefix{Prefix: "/v1/"}},
    Action: &routev3.Route_Route{Route: &routev3.RouteAction{
        ClusterSpecifier: &routev3.RouteAction_Cluster{Cluster: "openai_main"}, // 仅用于静态占位；AI filter 走 Pool/Plan
    }},
    TypedPerFilterConfig: map[string]*anypb.Any{"go_voy.filters.http.aigw": aiAny},
}
```

### 2.6 上行 UsageIngest / BillingIngest 对接契约

若你自研替代 [`cmd/aigw-control-plane`](../cmd/aigw-control-plane/main.go) 的接收服务，需实现：

1. **`UsageIngest.Report(UsageBatch) -> Ack`**：
   - 以 `report.event_id` 为唯一幂等键（PostgreSQL `ON CONFLICT (event_id) DO NOTHING`），幂等重复计入 `Ack.accepted`。
   - 与 Billing 通过 `request_uuid` 关联，允许乱序或迟到到达。
   - 必填校验失败（缺 `event_id` 或 `request_uuid`、或 mTLS `NodeAuthorizer` 校验 `node_id`/`team_id` 越权）返回 `Rejection{Retryable: false}`（数据面丢弃并计数）；瞬态 DB/IO 故障返回 `Rejection{Retryable: true}`（数据面留在 Outbox 退避重传）。
2. **`BillingIngest.Publish(BillingBatch) -> Ack`**：
   - `govoy` 对每个命中 `QuotaPolicy` 的请求在预留成功后立刻发 `BILLING_RESERVE`（同一 `reservation_id`），在 `finalize()` 发且仅发一条终态事件：`BILLING_SETTLE` / `BILLING_RELEASE` / `BILLING_UNKNOWN`。
   - 消费端必须按 `(event_id)` 全局去重，并按 `(reservation_id)` 串行化状态机（可复用 [`pkg/controlplane/ledger`](../pkg/controlplane/ledger) 与 [`pkg/controlplane/reconcile`](../pkg/controlplane/reconcile)）：
     - `BILLING_UNKNOWN` **绝不**视作零成本自动解冻；保留预留并由后台巡检任务关联迟到 `UsageReport` 转 `SETTLE`，或超时后产生 `BILLING_EXPIRE` 标记等待人工 `BILLING_ADJUST`。
     - 全部金额使用 **`int64` micros（1e-6 币种单位）** 运算，禁止 `float64`。

---

## 3. 多协议适配方案（集成 `github.com/kuangjm123/aiconv`）

当前 [`pkg/aigw/adapter.go`](../pkg/aigw/adapter.go) 与 [`pkg/aigw/sse.go`](../pkg/aigw/sse.go) 仅完整支持 OpenAI Chat Completions 协议，而 [`config.proto`](../api/aigw/v1/config.proto#L464-L472) 已预留 `API_STYLE_OPENAI_CHAT_COMPLETIONS`、`API_STYLE_OPENAI_RESPONSES`、`API_STYLE_ANTHROPIC_MESSAGES`。借助 `github.com/kuangjm123/aiconv`，可在保留当前全链路架构的前提下实现“多协议入口 + 跨协议路由与跨厂商 Fallback”。

### 3.1 引入 `aiconv` 与私有仓库说明

```powershell
# 若 github.com/kuangjm123/aiconv 为私有仓库，先配置 GOPRIVATE 与 Git 凭据
go env -w GOPRIVATE=github.com/kuangjm123/*
go get github.com/kuangjm123/aiconv@latest
```

> 实施约束：由于在线检索未获取到 `kuangjm123/aiconv` 的公开索引签名，执行 Agent 在编写下节桥接文件前**必须先运行 `go doc github.com/kuangjm123/aiconv` 检查其真实导出包名、协议常量和流式转换器签名**，将其严格隔离封装在 `pkg/aigw/codec/aiconv_bridge.go` 内。

### 3.2 `pkg/aigw/codec` 分层架构

```text
下游客户端 (OpenAI / Anthropic / Responses 请求)
   │
   ▼ 1. 入口识别 DownstreamStyle（依路径 / 路由配置 / Header）
[pkg/filter/http/aigw] 提取统一 RequestMeta { Model, Stream, PromptEst }
   │
   ▼ 2. Attempt Planner（基于 RuntimeSnapshot 选择目标 Candidate{APIStyle, Cluster, Cred}）
[pkg/aigw/codec]
   ├─ Fast Path: DownstreamStyle == Candidate.APIStyle 且模型无需重写
   │     -> 请求体、响应体、SSE chunk 零序列化开销直通！
   └─ Convert Path: DownstreamStyle != Candidate.APIStyle
         ├─ ConvertRequest(fromStyle, toStyle, rawBody, modelRewrite) -> 上游请求体 + 目标 Path
         ├─ ConvertResponse(toStyle, fromStyle, upstreamBody)         -> 下游响应体 + 统一 Usage
         └─ NewStreamConverter(toStyle, fromStyle)                    -> 逐 SSE event 实时互转 + 提取 Usage
```

#### 建议新增文件结构

1. **`pkg/aigw/codec/types.go`**：
   - 定义 `Protocol`（对齐 `aigwv1.ApiStyle`：OpenAI Chat Completions、OpenAI Responses、Anthropic Messages）。
   - 定义统一请求元数据 `RequestMeta{Model string, Stream bool, EstimatedPromptBytes int64}` 与厂商认证注入方案 `AuthScheme`：

| `Protocol` / `Provider` 风格 | 默认认证头注入 | 额外必带/可选头 | 默认上游 Path（未配置 `prefix_rewrite` 时） |
|---|---|---|---|
| `OpenAI Chat Completions` | `Authorization: Bearer <key>` | — | `/v1/chat/completions` |
| `OpenAI Responses` | `Authorization: Bearer <key>` | — | `/v1/responses` |
| `Anthropic Messages` | `x-api-key: <key>` | `anthropic-version: 2023-06-01`（若下游未带） | `/v1/messages` |
| Azure OpenAI（可选 Provider/Cluster metadata） | `api-key: <key>` | 保留 `api-version` query | 沿用路由 `prefix_rewrite` |

2. **`pkg/aigw/codec/aiconv_bridge.go`**：
   - 封装对 `github.com/kuangjm123/aiconv` 的调用，提供统一接口：
     - `ExtractRequestMeta(style Protocol, contentType string, body []byte, maxDepth, maxModelLen int) (RequestMeta, error)`
     - `EncodeUpstreamRequest(from, to Protocol, downstreamBody []byte, upstreamModel string) ([]byte, error)`
     - `DecodeDownstreamResponse(from, to Protocol, statusCode int, upstreamBody []byte) ([]byte, Usage, error)`
     - `NewStreamAdapter(from, to Protocol, reqBody []byte) StreamAdapter`（实现 `Transform(upstreamChunk []byte) (downstreamChunk []byte, err error)` 与 `Finish(aborted bool) SSEParseResult`）。
   - **安全与隐私红线**：`StreamAdapter` 转换完一条 SSE 事件立即输出给下游，内部仅缓存跨 TCP chunk 切分的半行 SSE 帧（上限 256 KiB）以及 token 计数，**绝不缓存完整请求/响应历史文本**。

### 3.3 认证、请求构造与跨协议 Fallback 改造

1. **VirtualKey 下游提取扩展**（[`pkg/aigw/auth.go`](../pkg/aigw/auth.go)）：
   - Anthropic SDK 默认通过 `x-api-key: <vk>` 而非 `Authorization: Bearer <vk>` 传密钥。
   - 在 `AuthenticateVirtualKey`（或认证提取器）按优先级提取：`Authorization: Bearer ...` -> `x-api-key` -> 返回统一 `401`，并在送往上厂商上游前由 [`BuildUpstreamAttemptRequest`](../pkg/aigw/adapter.go#L154) 剥离全部客户端认证头（`Authorization`、`Proxy-Authorization`、`X-Api-Key`、`Api-Key`）。
2. **每 Attempt 独立编码**（[`pkg/aigw/adapter.go`](../pkg/aigw/adapter.go) & [`pkg/router/router.go`](../pkg/router/router.go)）：
   - 假设用户发来 OpenAI 请求（主池为 OpenAI，Fallback 池为 Anthropic）。
   - Attempt 1（OpenAI -> OpenAI）：走 Fast Path 仅重写 `model` 并注入 `Authorization: Bearer`。
   - 若 Attempt 1 返回 `429`（首字节前）：Attempt 2（OpenAI -> Anthropic）从**不可变的原始下游 `req.Body` 快照**调用 `codec.EncodeUpstreamRequest(OpenAI, Anthropic, ...)` 生成 Anthropic JSON 请求体、改写上游 Path 为 `/v1/messages`、注入 `x-api-key` + `anthropic-version`。
   - 绝不在 `ctx.Request.Body` 上原地覆盖修改，确保多次重试互不污染。

### 3.4 增量流式响应变换（HCM + Filter 联动）

当前 [`pkg/hcm/conn_manager.go`](../pkg/hcm/conn_manager.go) 的 `handleStreamingResponse` 把从上游读到的 `chunk` 原样按 chunked 写回下游，Filter 的 `EncodeData(ctx, chunk, endStream)` 目前是只读通知。为让跨协议流式（如上游 Anthropic SSE 实时转成下游 OpenAI SSE）逐块吐出给客户端，只需最小化扩展 [`pkg/http/filter.go`](../pkg/http/filter.go) 与 [`pkg/hcm/conn_manager.go`](../pkg/hcm/conn_manager.go)：

1. 在 `pkg/http` 增加可选接口（零破坏已有 Filter）：
   ```go
   // StreamBodyTransformer may be implemented by a StreamFilter to rewrite
   // incremental response body chunks before HCM serializes HTTP chunk frames.
   type StreamBodyTransformer interface {
       TransformEncodeData(ctx *StreamContext, data []byte, endStream bool) ([]byte, error)
   }
   ```
2. 在 [`HCM.handleStreamingResponse`](../pkg/hcm/conn_manager.go) 中：
   - 对非空 `chunk` 与最终 `endStream == true` 分支：若 filter 实现了 `StreamBodyTransformer`，调用 `TransformEncodeData`；当输出非空切片时立即封装 HTTP chunk 帧 `callbacks.Write` 给客户端，否则（例如注释心跳或上游 `ping` 事件转换后无输出）跳过本帧写入并在 `endStream` 时发出 `[DONE]` 等终结帧。
3. 在 [`pkg/filter/http/aigw/filter.go`](../pkg/filter/http/aigw/filter.go) 中：
   - 同协议 SSE：`TransformEncodeData` 直接返回 `data` 并喂给 `SSEParser`（零分配）。
   - 跨协议 SSE：调用 `f.streamAdapter.Transform(data)` 转出目标协议 SSE 字节并更新内部 `Usage` 统计；在 `EncodeHeaders` 中同时修正下游响应头（例如统一 `Content-Type: text/event-stream`、剔除上游特有的 `Content-Length`）。

---

## 4. 数据面入口完善方案（HTTPS / mTLS / HTTP/2 / 边界加固）

当前 [`pkg/listener/listener.go`](../pkg/listener/listener.go) 仅绑定明文 TCP 并直连 `HCM` 处理 HTTP/1.1。在生产环境直接对外暴露或在内网走零信任 mTLS 时，建议将入口升级为 **TLS 终止（含 SDS 热轮换）+ ALPN HTTP/2 支持 + 连接防攻击边界**。

### 4.1 下游 TLS/mTLS 与 SDS 证书热轮换

1. **配置模型扩展（[`pkg/config/config.go`](../pkg/config/config.go)）**：
   在 `Listener` 或 `FilterChain` 增加可选 `transport_socket`（与上游 TLS 对齐，可选配置，不配仍保持明文 HTTP/1.1）：
   ```yaml
   static_resources:
     listeners:
       - name: ai_ingress_tls
         address: 0.0.0.0:10443
         tls:
           server_certificate_secret: sds/ingress-cert # 优先走 SDS，亦支持本地 cert_file/key_file
           validation_context_secret: sds/client-ca   # 非空时开启 mTLS 校验客户端证书
           alpn_protocols: ["h2", "http/1.1"]
           min_version: TLS12
   ```
2. **零断连证书热轮换（[`pkg/listener/listener.go`](../pkg/listener/listener.go)）**：
   - 构造 `*tls.Config` 时**不要一次性静态加载证书**，而是设置动态回调：
     - `GetConfigForClient(*tls.ClientHelloInfo) (*tls.Config, error)`：每次新 TLS 握手从共享 [`secret.Store`](../pkg/secret/store.go) 读取最新的服务器证书（`KindTLSCertificate`）和客户端信任 CA（`KindValidationContext`）。
     - 即使正在热轮换 TLS 证书，已建连的长连接 SSE 流完全不受影响，新连接立刻使用新证书/新信任根。
   - **ADS 依赖同步**：在 [`pkg/xds/coordinator/coordinator.go`](../pkg/xds/coordinator/coordinator.go) 的 `syncSecretNames()` 中将 Listener 引用的 SDS 证书名也纳入动态 SDS 订阅集合；在 `reconcile()` 中检查本地 Listener 所依赖的 SDS 证书是否就绪，未就绪前 `/ready` 维持 `503 warming`。

### 4.2 下游 HTTP/2（`h2`）多路复用与流式取消

AI SDK（浏览器 SSE、Python/Node/Go 客户端）在生产普遍使用 HTTP/2 复用单连接同时发起多路并发 SSE 请求：

1. **ALPN 分流架构**：
   ```text
   net.Listener.Accept()
     ├─ 明文端口 -> network.FilterManager -> HCM (HTTP/1.1)
     └─ TLS 握手 (tls.Server)
          ├─ NegotiatedProtocol == "h2"       -> pkg/h2.ServeConn(tlsConn, filterChain, sinks, stats)
          └─ NegotiatedProtocol == "http/1.1" -> network.FilterManager -> HCM (HTTP/1.1)
   ```
2. **新增轻量包 `pkg/h2`（基于标准库 `golang.org/x/net/http2`，零额外外部依赖）**：
   - 将每个 `http2` stream 适配为同一个 [`voyhttp.StreamContext`](../pkg/http/filter.go#L108)（其 `Context` 直接来自 `r.Context()`）：
     - 读请求 body（受 `MaxRequestBytes` 限制，超限回 `413`）后调用 `voyhttp.RunDecode(ctx, filters)`；
     - 若 `ctx.Response.BodyStream != nil`：立即 `w.WriteHeader(code)` + `flusher.Flush()`，随后循环从 `BodyStream` 读取每个 chunk，经过 `StreamBodyTransformer` / `EncodeData`，写入 `w` 并**每帧调用 `http.Flusher.Flush()`**，保证零缓冲增量推送；
     - 当客户端在 HTTP/2 层发出 `RST_STREAM` 取消单条流时，`r.Context()` 立刻变为 `Canceled`，自动传播至 `upstream.Host.RoundTripStream` 中止上游推理而不影响同条 TCP 连接上的其他并发流！
     - 复用同一套 `go_voy.filters.http.aigw` 与 `envoy.filters.http.router`，鉴权/限流/预扣/上报逻辑 100% 共享。

### 4.3 入口防护、可信代理头清洗与优雅摘流

1. **连接与慢攻击保护（[`pkg/listener/listener.go`](../pkg/listener/listener.go) & [`pkg/hcm/config.go`](../pkg/hcm/config.go)）**：
   - `max_concurrent_connections`（Listener 级连接信号量）：达上限时快速拒绝并计入 `listener.<name>.downstream_cx_overflow`，防止单节点 OOM/FD 耗尽。
   - `header_read_timeout`（默认 `10s`）与 `body_read_timeout`（默认 `30s`）及 `idle_timeout`（默认 `60s`）：防 Slowloris 慢速请求占满连接；流式响应期间按帧刷新写超时并停用全请求读超时（保留断开探测）。
2. **可信代理头边界 (`trusted_proxies` CIDR)**：
   - 当前 [`Router`](../pkg/router/router.go#L661) 直接读取下游传入的 `X-Forwarded-For` 与 `X-Request-Id`。
   - 若上游客户端直连 `go-voy`（未经过内网可信 Ingress），**不能信任伪造的 `X-Forwarded-For` / `X-Forwarded-Proto` / `X-Real-IP`**。
   - 在 `hcm.Config` 增加 `TrustedProxies []string`（CIDR 列表）：仅当 `conn.RemoteAddr()` 命中 `TrustedProxies` 时才追加保留下游 `X-Forwarded-For`；否则清空客户端伪造的 `X-Forwarded-*` 头并覆写为真实 `RemoteAddr`。
3. **可选入口 CORS（按需）**：
   - 若直接向浏览器前端暴露，在 `hcm.Config` 或 `AiRouteConfig` 增加轻量 CORS 配置，在 Filter 链前处理 `OPTIONS` 预检请求（无需经由 AI body 解析和计费）。
4. **优雅摘流（Graceful Drain）时序强化**：
   ```text
   收到 SIGTERM
     ├─ 1. /ready 立刻切为 503（通知 K8s/LB 摘除端点），停止接受新连接
     ├─ 2. HTTP/1.1 下发 Connection: close（复用连接当前请求结束后关闭）；
     │     HTTP/2 调用 http2.Server 发出 GOAWAY，允许在途 SSE 流跑完 drain_timeout（如 30s）
     ├─ 3. 上游仍在传输的长 SSE 完成后触发各自 finalize() 入队 UsageReport / BillingEvent
     ├─ 4. 限时关闭 GatewayRuntime（Billing 先于 Usage flush 到控制面，未送达部分安全保留在 Outbox）
     └─ 5. 关闭 Upstream Cluster 连接池与 Admin HTTP Server
   ```

---

## 5. 集成验证方案

为补齐本地 Windows 沙箱（`CGO_ENABLED=0`、无 `gcc` 与真实外部中间件）的验证盲区，建立 **四层集成验证体系**。

### 5.1 第一层：Linux CI 门禁（补齐 `-race` 与静态检查）

在 `.github/workflows/ci.yml` 中固定在 Linux (`ubuntu-latest` + `CGO_ENABLED=1`) 执行全部检查：

```yaml
jobs:
  test-race:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: { go-version: "1.26.x" }
      - uses: bufbuild/buf-setup-action@v1
      - run: buf lint
      - run: go vet ./...
      - run: go build ./...
      - run: go test -race -count=1 ./...
```

重点覆盖在高频热更新场景下检验数据竞争：
- `pkg/upstream`（EDS `UpdateHosts` + 并发 `RoundTripStream` + 连接池释放）
- `pkg/xds/coordinator`（CDS/EDS/SDS/AI 资源并发到达 + 原子切换）
- `pkg/hcm` & `pkg/h2`（流式写盘 + `watchDownstreamClose` + 客户端断开竞态）
- `pkg/report`（并发入队 + WAL Compact + 限流关闭）

### 5.2 第二层：真实 PostgreSQL + Redis 集成测试（`//go:build integration`）

新增 `pkg/controlplane/ledger/postgres_integration_test.go` 与 `pkg/policy/redis_integration_test.go`，通过环境变量 `AIGW_TEST_PG_DSN` 和 `AIGW_TEST_REDIS_ADDR` 触发真实中间件测试（CI 中配合 Compose/Service Containers 运行）：

| 测试用例 | 验证目标 | 通过标准 |
|---|---|---|
| `TestPostgresStoreIdempotencyAndConcurrency` | 真实 PG 16 并发 `SELECT FOR UPDATE` 与 `ON CONFLICT` | 同一 `reservation_id` 并发推送 `RESERVE`、`SETTLE`、`SETTLE` 重放及乱序 `UsageReport`；`ledger_entries` 借贷严格对平，余额准确且无死锁/序列化失败报错 |
| `TestPostgresSweeperAndUnknownReconcile` | 真实 PG 过期清扫与 `UNKNOWN` 迟到对账 | `RESERVE` 超 TTL 后 `SweepExpired` 写入 `BILLING_EXPIRE`；`UNKNOWN` 在迟到 `UsageReport` 到达后自动推进为 `SETTLE` |
| `TestRedisMultiReplicaQuotaAndLease` | 真实 Redis 7 模拟 3 个网关副本并发抢占 | 3 实例并发发送超出 `QPM`/`TPM`/`Concurrency`/`Quota` 上限的请求：实际放行总量不越界，断连后并发租约精确按唯一 token 释放 |

### 5.3 第三层：Docker Compose 全栈端到端验收矩阵

使用 `deploy/docker-compose.yml` 同时验证 **Docker 内置 PG (`--profile local-pg`)** 与 **外接独立 PG** 两种部署拓扑，编写自动化验收脚本 `scripts/verify_e2e.sh`（或 Go E2E suite）覆盖以下 7 个必过场景：

| # | 验收场景 | 注入条件 / 操作步骤 | 预期结果 |
|---|---|---|---|
| 1 | **PG 双模式启动与迁移** | 分别以内置 PG 和外部 PG 启动 `control-plane`；故意提供错误 DSN 再启动 | 正常模式自动建表并通过 `/readyz`；错误 DSN 直接非零退出并报错（不静默降级内存） |
| 2 | **xDS 热加载与坏配置隔离** | 运行期动态推送新 `VirtualKey`、禁用旧 Key、旋转 `SDS` 厂商 key、切换 `EDS` endpoint；再推一条带 `169.254.169.254` 的 CDS | 好配置秒级生效且在途连接不断；坏配置被 NACK，`/clusters` 与线上流量仍保持上一个可用快照 |
| 3 | **跨协议 `aiconv` 非流式与 SSE** | 下游发 OpenAI Chat 请求路由至 `API_STYLE_ANTHROPIC_MESSAGES`（及反向） | 返回严格符合下游协议格式的 JSON 与增量 SSE `[DONE]`，不出现延迟缓冲；PG `usage_reports` 正确记录 `upstream_model`、`prompt_tokens`、`completion_tokens` 与 `streamed=true` |
| 4 | **HTTPS + HTTP/2 并发流与 `RST_STREAM` 取消** | 复用单条 TLS/H2 连接并发发起 20 条 SSE 流，第 1 条读 2 个 token 后客户端发出 `RST_STREAM` | 其余 19 条流无卡顿完成；第 1 条流在 1s 内中止上游生成，PG 仅对第 1 条结算已生成部分估算用量且并发租约立即释放 |
| 5 | **首字节前/后 Fallback 边界** | 主厂商：A) 返回 `429`；B) 吐出 2 个 SSE chunk 后强制断 TCP | A 自动切备厂商（跨协议亦可）并返回 `200`；B 严禁切备厂商（备厂商请求数 `=0`），PG 记录主厂商部分消费账务 |
| 6 | **Ingest 宕机与重启续传** | 对接期间停止 `control-plane`，继续发起 50 笔成功/失败 SSE 请求，随后恢复 `control-plane` 并对 `govoy` 发送 `SIGTERM` | 宕机期间代理正常 `200` 无阻塞，`/reporting` 显示 Outbox 积压；恢复并优雅停机后，50 笔 `UsageReport` 与全部 `BillingEvent` 完整入库 PG，且无重复入账 |
| 7 | **安全基线与压测稳态** | 发超限 Header/Body、深嵌套 JSON；持续 60s 混合压测（100 RPS 非流式 + 50 并发 SSE）同时热更 EDS；扫描日志与 `/config_dump`、`/xds`、`/clusters` | 超限返回对应 `431`/`413`/`400`；非授权节点证书连接被 `PermissionDenied` 拒绝；0 panic、0 FD 泄漏、活跃指标归零；全程无任何明文密钥、VirtualKey、prompt 或 completion 正文泄漏 |

### 5.4 本地与 CI 验收执行清单

```bash
# 1. 本地全量构建与静态检查（含集成测试编译检查）
buf lint
go vet ./...
go test -tags=integration -run=^$ ./...
go test -race -count=1 ./...

# 2. 真实 PostgreSQL + Redis 集成测试
export AIGW_TEST_PG_DSN="postgres://aigw:aigw_dev_pass@127.0.0.1:5432/aigw_ledger?sslmode=disable"
export AIGW_TEST_REDIS_ADDR="127.0.0.1:6379"
go test -v -race -tags=integration -count=1 ./pkg/controlplane/ledger/... ./pkg/policy/...

# 3. Docker 全栈验收（内置 PG）
docker compose -f deploy/docker-compose.yml --profile local-pg up -d --build
bash scripts/verify_e2e.sh
docker compose -f deploy/docker-compose.yml --profile local-pg down -v
```

---

## 6. 建议分切片实施顺序（M6-A → M6-E）

为便于独立评审和回滚，建议按以下五个可独立合并的切片推进：

1. **M6-A（PostgreSQL 接线与 Docker 化）**：引入 `pgx/v5/stdlib`、改造 [`pkg/controlplane/config.go`](../pkg/controlplane/config.go) 与 [`cmd/aigw-control-plane/main.go`](../cmd/aigw-control-plane/main.go)、新增 `configs/control-plane.yaml`、`deploy/Dockerfile.*`、`deploy/docker-compose.yml` 及 `//go:build integration` PG/Redis 测试。
2. **M6-B（入口 TLS/mTLS + 边界防护）**：扩展 [`pkg/listener/listener.go`](../pkg/listener/listener.go) 动态 `GetConfigForClient` 读取 [`secret.Store`](../pkg/secret/store.go) 实现 SDS 热轮换、增加并发连接上限与读写超时、在 [`pkg/hcm`](../pkg/hcm) 增加 `trusted_proxies` 头清洗。
3. **M6-C（入口 HTTP/2 支持）**：新增 `pkg/h2` 将 ALPN `"h2"` 适配为 [`voyhttp.StreamContext`](../pkg/http/filter.go#L108)，打通并发 SSE 与单流 `RST_STREAM` 取消传播及 `GOAWAY` 优雅摘流。
4. **M6-D（`aiconv` 多协议适配）**：引入 `github.com/kuangjm123/aiconv`，实现 `pkg/aigw/codec/`、`StreamBodyTransformer`、Anthropic `x-api-key` 鉴权与跨协议 fallback/SSE 测试。
5. **M6-E（CI 与全栈验证）**：上线 `.github/workflows/ci.yml`（Linux `-race`）、Docker Compose 全栈 E2E 脚本与性能基线压测。
