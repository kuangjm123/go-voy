# go-voy

**go-voy** 是一个基于 Go 构建的**无状态、可独立部署的 AI 网关数据面（Data Plane）**（底层采用仿 Envoy 的 Listener / FilterChain / HCM / Router / Upstream / Admin 代理架构）。

它通过标准 **Envoy SotW ADS（xDS）** 接收外部控制面下发的路由、集群、密钥与 AI 策略配置并完成 **Make-Before-Break 热加载**；同时通过 **多协议转换（`aiconv`）**、**Redis 原子流控与配额** 以及 **有界本地持久化 Outbox + 独立 gRPC 上报通道**，在零数据库直连的前提下完成大模型流量调度与准确计费对账。

---

## 核心能力

### 1. 无状态 xDS 配置热加载
- **标准 SotW ADS 客户端**：支持 Envoy `CDS`、`EDS`、`RDS`、`SDS`（含上游凭据与下游 Listener TLS 证书）以及 6 类 `govoy.aigw.v1` 自定义资源（`TeamMemberConfig`、`VirtualKeyConfig`、`ProviderPool`、`FallbackPolicy`、`RateLimitPolicy`、`QuotaPolicy`）。
- **Make-Before-Break 与坏配置隔离**：依赖全部就绪后原子切换 `RuntimeSnapshot` 与 `RouteProvider`，在途连接与 SSE 流不中断；遇到非法域名/SSRF、错误引用或非法 Digest 时自动回送 **NACK** 并保持上一个可用快照。
- 本仓库**不重写配置管理中心**，外部控制面如何通过 Proto 对接见 [`docs/CONTROL_PLANE_INTERACTION.md`](docs/CONTROL_PLANE_INTERACTION.md)。

### 2. 多协议适配与跨厂商 Fallback（基于 `github.com/kuangjm123/aiconv`）
- 通过 `pkg/aigw/codec` 隔离封装协议转换，支持 **OpenAI Chat Completions ↔ OpenAI Responses API ↔ Anthropic Messages** 请求转换、非流式响应转换、规范化 token 用量提取与逐事件增量 SSE 流式转换（同协议保持快速直通路径）。
- 支持向下游提取 `Authorization: Bearer <vk>` 与 Anthropic 风格 `x-api-key: <vk>`；在向上游发出前剥离全部客户端凭据并按目标厂商协议自动注入 `Authorization: Bearer`、`x-api-key` + `anthropic-version` 或 Azure `api-key`。
- 支持**首字节前跨厂商自动 Fallback**（基于不可变请求体快照按 Attempt 重新编码与路径映射）；流式吐出首个 SSE 事件后严格禁止切换上游，避免重复扣费与内容错乱。

### 3. 生产级入口（HTTPS/mTLS · HTTP/2 · 边界防护）
- **下游 TLS / mTLS 与 SDS 证书热轮换**：`pkg/listener` 通过 `GetConfigForClient` 在每次新握手动态读取 `secret.Store` 中的服务器证书与客户端 CA，实现零断连证书轮换。
- **ALPN HTTP/2（`h2`）多路复用**：`pkg/h2` 复用同一套 HTTP `FilterChain`，支持单连接多路并发 SSE 实时增量刷新、单流 `RST_STREAM` 取消毫秒级传播至上游推理，以及 `GOAWAY` 优雅摘流。
- **入口防护**：支持 Listener 级 `max_concurrent_connections` 连接上限、`header_read_timeout` / `idle_timeout` 慢连接超时、`trusted_proxies` CIDR 可信代理头清洗与可选浏览器 CORS `OPTIONS` 预检。

### 4. 用量审计、账务状态机与双模式 PostgreSQL 存储
- **双通道 gRPC 上报**：
  - `govoy.aigw.v1.UsageIngest/Report`：异步批量审计明细（内存有界队列，满队列容许丢最旧，绝不阻塞代理转发）。
  - `govoy.aigw.v1.BillingIngest/Publish`：本地有界持久化 Outbox（WAL）保障 `BILLING_RESERVE -> BILLING_SETTLE / BILLING_RELEASE / BILLING_UNKNOWN` 至少一次投递。
- **参考记账控制面（`cmd/aigw-control-plane`）**：
  - 使用纯 Go 驱动 `github.com/jackc/pgx/v5/stdlib` 写入 PostgreSQL 双分录账本（以 `event_id` 幂等去重、`reservation_id` 行级串行状态机 + `int64` micros 整数计费），暴露 `/healthz` 与 `/readyz` 探针。
  - 既支持 `--profile local-pg` 一键启动 Docker 内置 PostgreSQL，也支持通过 `AIGW_POSTGRES_DSN` 外接生产 PostgreSQL；显式配置了 DSN 但建连失败时强制 **fail-fast 退出**（绝不静默降级内存模式）。

---

## 快速开始

### 1. 本地基础代理与 TCP 代理验证（静态配置）

```bash
# 终端 1：启动示例上游
go run ./examples/backend

# 终端 2：启动静态 HTTP 代理
go run ./cmd/govoy -c configs/bootstrap.yaml

# 终端 3：验证转发与 Admin 管理面
curl http://127.0.0.1:10080/hello
curl http://127.0.0.1:9901/clusters
curl http://127.0.0.1:9901/stats
```

TCP L4 代理示例：

```bash
go run ./cmd/govoy -c configs/tcp-proxy.yaml
curl http://127.0.0.1:10081/hello
```

### 2. Docker Compose 全栈启动（外接或内置 PostgreSQL 双模式）

```bash
# 模式一：Docker 一键拉起内置 PostgreSQL 16 + Redis 7 + aigw-control-plane + go-voy
docker compose -f deploy/docker-compose.yml --profile local-pg up -d --build

# 模式二：连接外部已有 PostgreSQL（RDS / Cloud SQL / 自建 PG），不启动内置 postgres 容器
export AIGW_POSTGRES_DSN="postgres://user:pass@external-pg:5432/aigw_ledger?sslmode=require"
docker compose -f deploy/docker-compose.yml up -d --build
```

参考生产配置模板：
- 数据面入口（TLS / HTTP/2 / `trusted_proxies` / ADS / Redis / Reporting）：[`configs/aigw-m6-bootstrap.yaml`](configs/aigw-m6-bootstrap.yaml)
- 记账控制面（PostgreSQL 连接池 / 自动建表 / `/healthz`）：[`configs/control-plane.yaml`](configs/control-plane.yaml)

---

## 构建、Lint 与测试

```bash
# 全量构建与静态检查
go build ./...
go vet ./...
buf lint

# 运行全量单元测试与 E2E 测试（含 M0–M6、miniredis、fake ADS 与 TLS/H2/aiconv 用例）
go test -count=1 ./...

# 检查集成测试编译，或连接真实 PostgreSQL / Redis 执行集成测试
go test -tags=integration -run=^$ ./...
export AIGW_TEST_PG_DSN="postgres://aigw:aigw_dev_pass@127.0.0.1:5432/aigw_ledger?sslmode=disable"
export AIGW_TEST_REDIS_ADDR="127.0.0.1:6379"
go test -v -race -tags=integration -count=1 ./pkg/controlplane/ledger/... ./pkg/policy/...

# Docker Compose 自动化冒烟验收
bash scripts/verify_e2e.sh
```

---

## 文档索引

- **控制面对接契约（必读）**：[`docs/CONTROL_PLANE_INTERACTION.md`](docs/CONTROL_PLANE_INTERACTION.md) — 外部控制面如何实现 ADS 下行热推送与 `UsageIngest` / `BillingIngest` 上行同步
- **架构设计与里程碑规范**：
  - [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)（基础代理架构 M0/M1）
  - [`docs/ISTIO_AI_GATEWAY_DESIGN.md`](docs/ISTIO_AI_GATEWAY_DESIGN.md)（AI Gateway 总体设计）
  - [`docs/AIGW_M0_DECISIONS.md`](docs/AIGW_M0_DECISIONS.md)（冻结的命名、Proto 与计费语义基线）
  - [`docs/M6_PRODUCTION_INTEGRATION_GUIDE.md`](docs/M6_PRODUCTION_INTEGRATION_GUIDE.md)（PG 接线、外部控制面、多协议 `aiconv`、HTTPS/HTTP2 入口与全栈验收指南）

---

## 目录结构

```text
api/aigw/v1/                 gRPC / xDS 契约 Proto (config.proto / report.proto) 与校验器
cmd/govoy/                   go-voy 无状态数据面主程序入口
cmd/aigw-control-plane/      参考 Usage/Billing Ingest 与 PostgreSQL 对账控制面入口
configs/                     M0–M6 数据面与控制面 YAML 配置示例
deploy/                      Dockerfiles 与双模式 Docker Compose 部署清单
docs/                        架构文档、M2–M6 实施指南与控制面交互契约
pkg/admin/                   Admin 管理面（/ready, /clusters, /listeners, /stats, /config_dump, /xds, /reporting）
pkg/aigw/                    AI Gateway 核心领域模型、HMAC 鉴权、SSE 解析、Fallback 规划与安全边界
pkg/aigw/codec/              aiconv 多协议适配桥接（OpenAI Chat / Responses / Anthropic）
pkg/config/                  Bootstrap YAML 加载、默认值填充、校验与私钥脱敏
pkg/controlplane/            参考记账控制面（Ledger PG/Memory 存储、Reconcile 巡检、NodeAuthorizer）
pkg/filter/                  HTTP（go_voy.filters.http.aigw）与 Network（tcp_proxy）过滤器实现
pkg/h2/                      下游 ALPN HTTP/2 服务适配（并发 SSE / RST_STREAM 取消 / GOAWAY）
pkg/hcm/                     HTTP/1.1 Connection Manager（超时、可信代理头清洗、CORS、流式转换）
pkg/istio/                   ADS 客户端与 Coordinator 生命周期装配
pkg/listener/                TCP/TLS/mTLS Listener、SDS 证书热轮换与连接并发限制
pkg/policy/                  Redis + 本地兜底限流（QPM/TPM/Concurrency）与配额预扣/结算引擎
pkg/report/                  异步 Usage 队列与有界持久化 Billing Outbox 上报器
pkg/router/                  动态路由匹配、Attempt 执行循环、首字节前重试与连接/取消传播
pkg/secret/                  SDS Secret 内存安全存储（Generic / TLSCertificate / ValidationContext）
pkg/server/                  Server 总装与 M1–M6 端到端集成测试
pkg/upstream/                CDS/EDS Cluster 管理、负载均衡、连接池与主动健康检查
pkg/xds/                     SotW ADS 客户端、Proto 解码器与 Make-Before-Break Coordinator
scripts/                     Docker Compose E2E 验证脚本
third_party/aiconv/          离线/容器化构建使用的 github.com/kuangjm123/aiconv 源码快照
```
