<p align="center">
  <img src="./assets/readme/hero.svg" width="100%" alt="go-voy 无状态纯 Go AI 网关数据面与实时请求处理管线">
</p>

<p align="center">
  <strong>专为多模型推理流量设计的无状态纯 Go 数据面。</strong><br>
  零数据库直连，通过纯 <strong>Delta ADS</strong> 热加载路由、集群、密钥与策略；原生支持 OpenAI / Anthropic / Gemini / Ollama 协议互转、流式 SSE 与异步 Kafka 审计上报。
</p>

---

<p align="center">
  <img src="./assets/readme/delta-flow.svg" width="100%" alt="go-voy 纯 Delta ADS 增量下发、单次 WLock 原地更新与优雅排空机制">
</p>

## 快速开始

### 1. 本地静态代理体验（无需控制面或数据库）

```bash
# 终端 1：启动内置示例后端
go run ./examples/backend

# 终端 2：启动 go-voy
go run ./cmd/govoy -c configs/bootstrap.yaml

# 终端 3：验证转发与 Admin 管理端点
curl http://127.0.0.1:10080/hello
curl http://127.0.0.1:9901/ready
curl http://127.0.0.1:9901/xds
```

### 2. 对接控制面运行（开发模式）

启动 `aigw-control-plane` 后，直接用开发配置拉起数据面即可自动建立 Delta ADS 连接：

```bash
go run ./cmd/govoy -c configs/aigw-dev-bootstrap.yaml
```

### 3. Docker Compose 一键全栈启动

```bash
# 模式一：内置 PostgreSQL 16 + Redis 7 + 控制面 + go-voy
docker compose -f deploy/docker-compose.yml --profile local-pg up -d --build

# 模式二：连接外部生产 PostgreSQL（不启动内置 PG 容器）
export AIGW_POSTGRES_DSN="postgres://user:pass@external-pg:5432/aigw_ledger?sslmode=require"
docker compose -f deploy/docker-compose.yml up -d --build
```

## 核心能力

- **纯 Delta ADS 零重启热更新**：单聚合 `govoy.aigw.v1.Resource` TypeURL，按资源 Key 增量推送与 `RWMutex` 原地 $O(1)$ 写入；坏配置单条隔离回传结构化 JSON NACK，断线重连携带 `initial_resource_versions` 跳过未变资源，旧集群与监听器自动 `retiring` 排空。
- **多协议无感互转与跨厂商 Fallback**：封装 `aiconv` 支持 OpenAI Chat Completions、OpenAI Responses、Anthropic Messages、Google Gemini 与 Ollama 互相转换及增量 SSE 流式转发；自动剥离客户端 VirtualKey 并注入目标厂商凭证；支持首字节前跨厂商自动切池，吐出首字节后严禁重发防重复扣费。
- **高安全边界与智能治理**：支持下游 TLS/mTLS 证书热轮换、HTTP/2 多路复用与 `RST_STREAM` 毫秒级取消上游推理；内置 Redis 分布式 QPM/TPM/并发限流与配额预扣（策略缺失自动 **Fail-Closed**）、可逆 PII 脱敏与 Prompt Injection 护栏、精确 + 语义双层响应缓存、RouteGroup 智能路由组及原生 **MCP Gateway**。
- **异步用量、User Prompt 与账单上报**：数据面永远不直连业务数据库，而是将每条 AI 调用的 Token 明细、TTFT/TPOT 延迟、用户输入 Prompt 与复式账务事件写入本地有界持久化 Outbox，经 **Kafka**（或 gRPC）异步投递至控制面落 PostgreSQL。

## 配套组件与文档

- **Sidecar 代理（`cmd/govoy-agent`）**：配合控制面内置 SPIFFE CA 自动轮换 mTLS 证书，为本地 `go-voy` 透明代理 Delta ADS 与上报通道。
- **协议定义**：[`api/README.md`](api/README.md) — `resource.proto`、`config.proto` 与 `report.proto` 契约及 `buf` 代码生成说明。
- **控制面对接指南**：[`docs/CONTROL_PLANE_INTERACTION.md`](docs/CONTROL_PLANE_INTERACTION.md) — 上下行接口约定与字段语义。
- **生产配置模板**：[`configs/aigw-m6-bootstrap.yaml`](configs/aigw-m6-bootstrap.yaml)（TLS / HTTP/2 / Delta ADS / Redis / Kafka 上报）。

## 环境要求

- **Go 1.26+**（纯 Go 实现，无 CGO 依赖）
- Redis 仅在启用分布式限流/配额/共享冷却时需要；Docker 仅在容器部署时需要
