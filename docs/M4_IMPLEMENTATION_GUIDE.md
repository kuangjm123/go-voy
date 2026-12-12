# M4 实施指导文档：UsageReport、BillingEvent、持久 Outbox 与控制面账本

> 状态：可执行实施指南（面向负责落地 M4 的 Agent）  
> 日期：2026-12-12  
> 上游设计：[`docs/ISTIO_AI_GATEWAY_DESIGN.md`](ISTIO_AI_GATEWAY_DESIGN.md)（§3、§4、§6.5、§7、§8、§9、§10.1/10.3/10.4、§11 M4、§12）  
> 冻结决策：[`docs/AIGW_M0_DECISIONS.md`](AIGW_M0_DECISIONS.md)（**D-8 已冻结：批量 gRPC + 有界持久 Outbox**）  
> 协议契约：[`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto)、[`api/aigw/v1/report.pb.go`](../api/aigw/v1/report.pb.go)、[`api/aigw/v1/report_grpc.pb.go`](../api/aigw/v1/report_grpc.pb.go)  
> 前置基线：M0、M1、M2、M3 均已落地并通过全部 14 个测试包。

---

## 0. 给执行 Agent 的核心指令

开始编码前请遵守以下五条总原则：

1. **严守 D-8 冻结契约**：首版 Usage 与 Billing **全部走 unary 批量 gRPC**（直接复用已生成的 `aigwv1.UsageIngestClient/Server` 与 `aigwv1.BillingIngestClient/Server`），**不引入 Kafka/NATS**；两条通道必须保持**独立地址、独立 Outbox 目录、独立队列、独立故障域**。
2. **禁止数据面直写 PostgreSQL 账务表**：PostgreSQL 账务表由控制面（`pkg/controlplane` / `cmd/aigw-control-plane`）独占写入；数据面（`govoy`）只写本地文件 Outbox 并异步批量 gRPC 上报，绝不双写账务表。
3. **严守范围，不越界做 M5**：M4 只做 **非流式请求的 Usage/Billing 上报、持久 Outbox、控制面 gRPC Ingest、幂等消费、PostgreSQL Ledger、过期清理与对账任务**。不要顺手改造 HCM/Host/Router 的 SSE 真流式化（M5），`UsageReport.streamed` 在 M4 保持 `false`。
4. **账务绝对精度与零泄漏**：
   - 金额、价格计算、预扣/结算/释放差额全程使用 **`int64` micros（1e-6 币种单位）**，**严禁 `float64`**；
   - `UsageReport` 和 `BillingEvent` 严禁携带 prompt/completion 正文、Authorization、VirtualKey 明文、厂商 API key 或未脱敏 URL query/请求头；
   - 异步入队前必须生成**不可变 deep copy**，后台 worker 绝不引用 `StreamContext`、`StreamInfo` 或请求/响应 buffer。
5. **按 5 个切片（`M4-A` → `M4-E`）分步落地**：优先保证纯标准库可编译、零外部网络依赖即可通过全量单测与 E2E 测试（同时提供 Docker PostgreSQL 真实联调开关与 SQL schema）。

---

## 1. 范围与非目标

| M4 要做 | M4 不做（明确延期） |
|---|---|
| 数据面本地 Bootstrap `ai_gateway.reporting`（Usage & Billing 独立地址、TLS/mTLS、`batch_size`、`flush_interval`、`outbox_dir`、容量上限） | Kafka / NATS MQ Adapter（保留 `Reporter` 接口，后续按 D-8 重开条件再实现） |
| `pkg/report`：统一 `UsageReporter` / `BillingReporter` 接口、纯 Go 本地有界持久文件 Outbox（WAL + Checkpoint + 重启续传 + Compact）、批量 gRPC Sender（指数退避 + jitter + `Ack.rejected` 重试/丢弃分流） | 数据面直接连接或写入 PostgreSQL |
| 数据面请求全生命周期上报：全局唯一 `request_uuid` 与 `event_id`、TTFB/Duration/Attempt 明细、本地拒绝（400/401/403/429/503）出 `UsageReport`、预留出 `BILLING_RESERVE`、`Finalize` 出 `BILLING_SETTLE`/`RELEASE`/`UNKNOWN` | SSE 流式转发与流式分片 usage（M5） |
| 控制面 `pkg/controlplane/ingest`：`UsageIngest.Report` 与 `BillingIngest.Publish` gRPC 服务（mTLS/insecure） | 完整 Kubernetes CRD Controller 或 Web Console |
| 控制面 `pkg/controlplane/ledger`：幂等存储接口 `LedgerStore` + PostgreSQL SQL Schema & `database/sql` 实现 + `MemoryStore`（零外依赖单测用）；整数定价表（`int64` micros）；乱序/重复事件幂等状态机；不可变 `ledger_entries` 流水对平 | 多币种汇率换算或第三方支付网关对接 |
| 控制面 `pkg/controlplane/reconcile`：过期 Reservation 清理任务（生成 `BILLING_EXPIRE`）与 `UNKNOWN` 对账任务（关联迟到 `UsageReport` 自动终结或人工 `BILLING_ADJUST`） | |
| 参考控制面入口 `cmd/aigw-control-plane` 与 Admin `/reporting` 观测状态 | |

---

## 2. 当前代码基线（可直接复用的能力）

| 模块 | 已有能力 | M4 改造点 |
|---|---|---|
| [`api/aigw/v1/report.proto`](../api/aigw/v1/report.proto) | 已定义 `UsageReport`、`BillingEvent`、`AttemptReport`、`UsageBatch`、`BillingBatch`、`Ack`、`Rejection`、`UsageIngest`、`BillingIngest` | 已生成 `report.pb.go` 和 `report_grpc.pb.go`，**无需修改 proto** |
| [`pkg/aigw/context.go`](../pkg/aigw/context.go) | 已有 `RequestContext`（含 `Identity`、`ReservationID`、`Attempts []AttemptRecord`、`Usage`、`FinalizeState`、`ConfigGeneration`） | 补充 `RequestUUID`、`StartedAt`、`TTFB`、`ReservedAmountMicros`、`ReservedCurrency`、`ReserveEventSent` 等字段 |
| [`pkg/filter/http/aigw/filter.go`](../pkg/filter/http/aigw/filter.go) | 已有 `DecodeHeaders` → `DecodeData` → `EncodeHeaders` → `OnDestroy` 幂等 `finalize()` 闭环 | 接入 `UsageReporter` 与 `BillingReporter`：Quota 预留后立即报 `BILLING_RESERVE`；`finalize()` 必发终态 `BillingEvent` 与唯一一条 `UsageReport`（含 400/401/403/429/503 本地拒绝路径！） |
| [`pkg/config/config.go`](../pkg/config/config.go) | 已有 `AIGatewayConfig`、`ADSTLSConfig`、`Bootstrap.Redacted()` | 扩展 `AIGatewayConfig.Reporting` 与脱敏逻辑 |
| [`pkg/server/runtime.go`](../pkg/server/runtime.go) & [`server.go`](../pkg/server/server.go) | 已有进程级 `GatewayRuntime` 与 `Shutdown` 生命周期 | 挂载共享 `UsageReporter` & `BillingReporter`；Shutdown 按“停接新请求 → 完成在途结算 → 限时 flush → 保留未发 Outbox”顺序关闭；Admin 新增 `/reporting` |
| [`pkg/admin/admin.go`](../pkg/admin/admin.go) | 已有 `/ready`、`/stats`、`/clusters`、`/listeners`、`/config_dump`、`/server_info`、`/xds` | 新增 `/reporting` 回调暴露两条通道的队列深度、最旧事件年龄、丢弃与重试统计 |

---

## 3. 目标目录与依赖方向

```text
pkg/config/
  config.go                         新增 ReportingConfig / ReportChannelConfig（含脱敏）
  loader.go                         校验 reporting.usage / reporting.billing

pkg/report/                         新增（M4-A/B）：数据面异步上报框架
  reporter.go                       UsageReporter / BillingReporter 接口、Noop 实现、Status 快照、指标
  outbox.go                         有界持久文件 Outbox（WAL 追加、CRC/长度帧、重启恢复、Ack 推进、Compact、容量淘汰策略）
  worker.go                         通用批量异步发送循环（batch_size / flush_interval / 指数退避+jitter / 限时 Flush）
  grpc.go                           gRPC Batch Sender（UsageIngest.Report & BillingIngest.Publish，支持 mTLS/insecure）

pkg/aigw/
  context.go                        补充 RequestUUID、StartedAt、TTFB、ReserveEventEmitted 等字段
  report_builder.go                 新增（M4-C）：纯函数，将 RequestContext/StreamInfo 转为深拷贝脱敏后的 *aigwv1.UsageReport / *aigwv1.BillingEvent

pkg/filter/http/aigw/
  filter.go                         扩展（M4-C）：注入 UsageReporter/BillingReporter；在预留和 finalize 发出不可变事件

pkg/controlplane/                   新增（M4-D/E）：参考控制面核心包（不依赖数据面 HTTP Filter）
  config.go                         控制面启动配置（ads/usage/billing 地址、PG DSN env、TLS）
  ledger/
    schema.sql                      PostgreSQL DDL（usage_reports、billing_events、billing_reservations、ledger_entries、pricing_rules）
    types.go                        LedgerStore 接口、PricingRule、ReservationRecord、LedgerEntry、ReconcileResult
    pricing.go                      纯 int64 micros 计价器（零 float64）
    memory.go                       并发安全内存事务实现（保证离线 go test ./... 零外依赖跑全套状态机测试）
    postgres.go                     基于标准 database/sql 的 PostgreSQL 实现（ON CONFLICT DO NOTHING + SELECT FOR UPDATE）
  ingest/
    server.go                       gRPC UsageIngestServer & BillingIngestServer（参数校验、retryable/non-retryable Rejection 分流）
  reconcile/
    sweeper.go                      Reservation 过期清理（生成 BILLING_EXPIRE）与 UNKNOWN 对账任务（关联迟到 UsageReport / 手动 ADJUST）

cmd/aigw-control-plane/             新增（M4-E）：可选独立控制面启动入口
  main.go
```

### 依赖方向铁律（严禁循环或跨层污染）
- `pkg/report` **只可** import `api/aigw/v1`、`pkg/config`、`pkg/stats`、gRPC/protobuf；**不得** import `pkg/hcm`、`pkg/router`、`pkg/filter/*`、`pkg/controlplane/*`。
- `pkg/filter/http/aigw` **只依赖** `pkg/report.UsageReporter` / `BillingReporter` 接口，**不得**直接 import `google.golang.org/grpc` 或具体的 gRPC client 类型（D-8 硬约束）。
- `pkg/controlplane/*` **不得** import 任何数据面运行包（`pkg/hcm`、`pkg/router`、`pkg/filter/*`、`pkg/listener`、`pkg/upstream`、`pkg/server`），仅共用 `api/aigw/v1` 和 `pkg/stats`。

---

## 4. 分步实施切片（按顺序逐片落地）

### 切片 M4-A：Bootstrap Reporting 配置与有界持久文件 Outbox（`pkg/report/outbox.go`）

#### 1. 扩展 `pkg/config/config.go` 与 `loader.go`
对应设计文档 §8.2：
```go
type ReportingConfig struct {
    Usage   *ReportChannelConfig `yaml:"usage"`
    Billing *ReportChannelConfig `yaml:"billing"`
}

type ReportChannelConfig struct {
    GRPCAddress    string        `yaml:"grpc_address"`
    ServerName     string        `yaml:"server_name"`
    TLS            *ADSTLSConfig `yaml:"tls"`
    Insecure       bool          `yaml:"insecure"`
    BatchSize      int           `yaml:"batch_size"`       // 默认 Usage=200, Billing=100
    FlushInterval  Duration      `yaml:"flush_interval"`   // 默认 Usage=1s, Billing=500ms
    RequestTimeout Duration      `yaml:"request_timeout"`  // 默认 5s
    OutboxDir      string        `yaml:"outbox_dir"`       // 必填（Billing 不允许纯内存！）
    MaxOutboxBytes int64         `yaml:"max_outbox_bytes"` // 默认 64 MiB
    MaxQueueItems  int           `yaml:"max_queue_items"`  // 默认 10000
}
```
- `loader.go` 校验：
  - `GRPCAddress` 必填且为合法 `host:port`；
  - `TLS` 与 `Insecure` 二选一（与 `istio.ads` 一致）；
  - `Billing` 通道的 `OutboxDir` **必须非空**（D-8 明确规定 Billing 不允许退化为纯内存 channel）；
  - `Bootstrap.Redacted()` 对 `Reporting.Usage/Billing.TLS.KeyFile` 同样掩码为 `"[REDACTED]"`。

#### 2. 实现纯 Go 有界持久文件 Outbox（`pkg/report/outbox.go`）
设计要点（无需 SQLite/cgo，跨 Windows/Linux 零依赖且支持崩溃恢复）：
- 目录内维护两个核心文件（或单分段 WAL + offset 文件）：
  - `wal.log`：按帧追加写入，每帧格式：`[4B magic/flags][4B uint32 payloadLen][4B uint32 crc32][payload bytes]`；其中 payload 为轻量包装（`seq uint64`、`event_id string`、`enqueued_at_unix_ns int64`、`proto_bytes []byte`）。
  - `checkpoint.dat`：记录已确认提交（已成功 ACK 或永久拒绝丢弃）的 `event_id` 或已消费前缀 `seq`（原子写入 `checkpoint.tmp` → `Sync` → `Rename`）。
- **核心操作**：
  - `Open(dir string, cfg OutboxConfig) (*FileOutbox, error)`：扫描 `wal.log` + `checkpoint.dat`，自动截断尾部不完整崩溃帧，把所有未 ACK 记录恢复到内存有序索引中（保持 FIFO 顺序与原 `enqueued_at` 以便计算 `oldest_age`）。
  - `Enqueue(eventID string, protoBytes []byte) (dropped bool, err error)`：
    - 若超出 `MaxQueueItems` 或 `MaxOutboxBytes`：丢弃最旧未确认记录（并记录 `dropped = true` 供调用方打 `report.dropped_total.<channel>`；对 Billing 额外打日志告警）；
    - 追加帧到 `wal.log` 并 `Flush/Sync`（Billing 每次或批量刷盘确保重启不丢账），绝不长时间持锁阻塞代理路径。
  - `PeekBatch(maxItems int, maxBytes int) []OutboxRecord`：读取队头待发批次（不删除！）。
  - `Commit(ackedOrDroppedEventIDs map[string]struct{}) error`：从待发索引移除对应记录并更新 checkpoint；当已确认前缀占比超过阈值（如 > 50% 或全部清空）时执行安全 Compact（写新 WAL 文件再原子替换），防止磁盘无限增长。
  - `Stats() OutboxStats`：返回 `Depth int`、`Bytes int64`、`OldestAge time.Duration`。

#### 3. 测试要求（M4-A）
- `pkg/report/outbox_test.go`：
  - 入队 → 关闭 → 重新 `Open` 后记录 100% 恢复且顺序不变；
  - 部分 `Commit`（模拟某条 `retryable=true` 留在 outbox、其余 ACK）后重启，只有未提交记录被重放；
  - 超出 `MaxQueueItems`/`MaxOutboxBytes` 时淘汰最旧并上报 `dropped=true`；
  - 尾部损坏帧（模拟进程 crash 写半截）可安全截断恢复而不报错崩盘；
  - Compact 后磁盘空间回收且剩余记录完好。

---

### 切片 M4-B：批量 gRPC Reporter、重试退避与优雅 Shutdown（`pkg/report/`）

#### 1. 接口定义（`pkg/report/reporter.go`）
```go
package report

type ChannelStatus struct {
    Channel           string `json:"channel"`
    QueueDepth        int    `json:"queue_depth"`
    OutboxBytes       int64  `json:"outbox_bytes"`
    OldestAgeMs       int64  `json:"oldest_age_ms"`
    DroppedTotal      uint64 `json:"dropped_total"`
    RetryTotal        uint64 `json:"retry_total"`
    PermanentRejected uint64 `json:"permanent_rejected"`
}

type UsageReporter interface {
    ReportUsage(ev *aigwv1.UsageReport) error // 非阻塞入队；内部先 proto.Clone/Marshal 深拷贝
    Flush(ctx context.Context) error
    Close(ctx context.Context) error
    Status() ChannelStatus
}

type BillingReporter interface {
    PublishBilling(ev *aigwv1.BillingEvent) error // 非阻塞入队；内部先深拷贝并落持久 outbox
    Flush(ctx context.Context) error
    Close(ctx context.Context) error
    Status() ChannelStatus
}
```
同时提供 `NoopUsageReporter` / `NoopBillingReporter`（当未配置 `reporting` 时使用，保持 M1/M2/M3 零开销兼容）。

#### 2. 批量发送 Worker 与 gRPC Adapter（`pkg/report/worker.go`、`grpc.go`）
- **批量触发**：`len(pending) >= batchSize`（由通知 channel 立即唤醒）或 `flushInterval` 定时器先到者触发发送；每批受 `batchSize` 和单批字节上限（如 4 MiB）约束。
- **Ack 与 Rejection 分流（D-8 强制规范）**：
  - 发送整个 batch 后，收集服务端返回的 `Ack.Rejected`：
    - `retryable == false`：从 outbox `Commit` 丢弃，递增 `report.rejected_permanent_total.<channel>`；
    - `retryable == true`：**保留在 outbox 中**，不 `Commit`，触发退避重试；
    - 未在 `Rejected` 中的所有 `event_id`：全部 `Commit` 确认！
  - RPC 级别失败（断连/超时/Unavailable）：整批留在 outbox，递增 `report.retry_total.<channel>`，按指数退避（如 `200ms` → `30s`）+ `±20%` jitter 重试。
- **指标注册**：
  - `report.queue_depth.<channel>`（Gauge）
  - `report.oldest_age_ms.<channel>`（Gauge）
  - `report.dropped_total.<channel>`（Counter）
  - `report.retry_total.<channel>`（Counter）
  - `report.rejected_permanent_total.<channel>`（Counter）
- **Shutdown**：`Close(ctx)` 停止接收新事件，在 `ctx` 限时内循环尝试 flush 剩余批次；若 `ctx` 到期仍有未发事件，**完整保留在磁盘 outbox 中**，不丢失，下次进程启动自动续传！

---

### 切片 M4-C：数据面事件构造与 Filter / Server 接线

#### 1. 全局唯一 ID 与事件构造器（`pkg/aigw/report_builder.go`）
- **全局唯一 `request_uuid` 与 `event_id`**（§7.2 强制要求，禁止复用进程递增 `X-Request-Id`）：
  - 使用 `crypto/rand` 生成标准 UUIDv4（纯标准库 `fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", ...)`，无第三方依赖）。
  - 一个下游请求在进入 `aigw` Filter 时生成一个 `RequestUUID`；
  - 每条逻辑事件（`UsageReport`、`BILLING_RESERVE`、`BILLING_SETTLE`/`RELEASE`/`UNKNOWN`）各自生成唯一 `event_id`，入队 outbox 后重试始终复用同一个 `event_id`。
- **隐私脱敏与不可变深拷贝**：
  - `BuildUsageReport(...) *aigwv1.UsageReport`：拷贝 `EventID`、`RequestUUID`、`RequestID`、`NodeID`、`OccurredAt`、`Duration`、`TTFB`、`Identity`、`RequestedModel`（截断至 ≤ 128 字符）、`UpstreamModel`、`APIPath`（**去除 `?query`！**）、`ResponseCode`、`FailureReason`、`TokenUsageSource`、`PromptTokens`/`CompletionTokens`/`TotalTokens`、`ConfigGeneration`、`PricingVersion`、`Attempts[]`（每条仅含 `Provider`/`Cluster`/`Target`/`CredentialID`（绝非密钥）/`StatusCode`/`Latency`/`Error`（已脱敏）/`PromptTokens`/`CompletionTokens`/`Billable`）、`Streamed: false`。
  - `BuildBillingEvent(...) *aigwv1.BillingEvent`：按 `eventType`（`BILLING_RESERVE`/`SETTLE`/`RELEASE`/`UNKNOWN`）构造独立不可变消息，携带 `ReservationID`、`RequestUUID`、`IdempotencyKey`、`Currency`、`EstimatedAmountMicros`（`*int64`）、`ActualAmountMicros`（已知时 `*int64`）、`Usage`、`Attempts[]`、`Reason`、`ConfigGeneration`、`NodeID`。

#### 2. `pkg/filter/http/aigw/filter.go` 埋点（覆盖全部终态！）
- **本地拒绝路径（400/401/403/429/503）**：
  - 凡是匹配到 AI 路由（或 `DecodeHeaders` 鉴权失败）的请求，无论在哪一步 `sendAIError` 返回，`OnDestroy` 的 `finalize()` **都必须产生一条 `UsageReport`**（包含 `ResponseCode`、`FailureReason`、已鉴权时的 `Identity`、`RequestedModel`），满足 §10.3“本地拒绝也必须生成 usage”。
- **Billing 预留事件（`BILLING_RESERVE`）**：
  - 在 `DecodeData` 中 **Quota 预留成功**的瞬间，立即调用 `BillingReporter.PublishBilling(reserveEv)`，并标记 `f.reserveEmitted = true`（若在 Quota 预留之前已被 401/403/QPM/Concurrency/TPM 拦下，则未发生额度预扣，不发 `RESERVE`）。
- **Billing 终态事件（`BILLING_SETTLE` / `BILLING_RELEASE` / `BILLING_UNKNOWN`）**：
  - 在 `finalize()` 中，若 `f.reserveEmitted == true`，严格与 M3 的 `FinalizeState` 一一对应发出恰好一条终态事件：
    - `SETTLED` → `BILLING_SETTLE`
    - `RELEASED` → `BILLING_RELEASE`
    - `UNKNOWN` → `BILLING_UNKNOWN`
  - 同一请求无论经过多少次 fallback，只产生 **1 条 `UsageReport`**、最多 **1 条 `BILLING_RESERVE` + 1 条终态 `BillingEvent`**。

#### 3. `pkg/server/runtime.go`、`server.go`、`admin.go`
- `GatewayRuntime` 持有 `UsageReporter`、`BillingReporter` 与 `NodeID`；
- `Server.Shutdown(ctx)` 严格按 D-8 顺序执行：
  1. `s.listeners.Drain(...)`（停止接收新请求，等待在途请求完成 `finalize()` 入队 outbox）；
  2. `s.istio.Close()`；
  3. `s.runtime.Close(flushCtx)`（限时 flush Usage & Billing outbox，超时则保留磁盘 outbox，再关 Redis）；
  4. `s.clusters.Close()` 与 `s.admin.Close(...)`。
- Admin 新增 `/reporting` 接口（及 `/config_dump` 包含 `reporting` 状态），输出两条通道的 `ChannelStatus`。

---

### 切片 M4-D：控制面 gRPC Ingest、整数计价与 PostgreSQL 幂等账本（`pkg/controlplane/`）

#### 1. PostgreSQL Schema（`pkg/controlplane/ledger/schema.sql`）
所有金额字段统一为 `BIGINT`（micros），所有事件表以 `event_id` 为主键确保幂等：

```sql
-- 1. 价格表（控制面权威，纯整数 micros per 1K tokens，严禁 FLOAT/DOUBLE）
CREATE TABLE IF NOT EXISTS pricing_rules (
    pricing_version       TEXT   NOT NULL,
    provider              TEXT   NOT NULL,
    upstream_model        TEXT   NOT NULL,
    currency              TEXT   NOT NULL,
    input_micros_per_1k   BIGINT NOT NULL CHECK (input_micros_per_1k >= 0),
    output_micros_per_1k  BIGINT NOT NULL CHECK (output_micros_per_1k >= 0),
    PRIMARY KEY (pricing_version, provider, upstream_model)
);

-- 2. 调用审计明细（与 Billing 通过 request_uuid 关联，允许乱序到达）
CREATE TABLE IF NOT EXISTS usage_reports (
    event_id            TEXT        PRIMARY KEY,
    request_uuid        TEXT        NOT NULL,
    request_id          TEXT        NOT NULL,
    node_id             TEXT        NOT NULL,
    occurred_at         TIMESTAMPTZ NOT NULL,
    duration_ms         BIGINT      NOT NULL,
    ttfb_ms             BIGINT      NOT NULL,
    team_id             TEXT        NOT NULL,
    member_id           TEXT        NOT NULL,
    virtual_key_id      TEXT        NOT NULL,
    requested_model     TEXT        NOT NULL,
    upstream_model      TEXT        NOT NULL,
    api_path            TEXT        NOT NULL,
    response_code       INTEGER     NOT NULL,
    failure_reason      TEXT        NOT NULL,
    token_usage_source  TEXT        NOT NULL,
    prompt_tokens       BIGINT      NOT NULL,
    completion_tokens   BIGINT      NOT NULL,
    total_tokens        BIGINT      NOT NULL,
    config_generation   TEXT        NOT NULL,
    pricing_version     TEXT        NOT NULL,
    attempts_json       JSONB       NOT NULL,
    streamed            BOOLEAN     NOT NULL DEFAULT FALSE,
    received_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_usage_reports_request_uuid ON usage_reports (request_uuid);

-- 3. 账务原始事件（event_id 唯一幂等约束）
CREATE TABLE IF NOT EXISTS billing_events (
    event_id                TEXT        PRIMARY KEY,
    request_uuid            TEXT        NOT NULL,
    request_id              TEXT        NOT NULL,
    reservation_id          TEXT        NOT NULL,
    idempotency_key         TEXT        NOT NULL,
    occurred_at             TIMESTAMPTZ NOT NULL,
    team_id                 TEXT        NOT NULL,
    member_id               TEXT        NOT NULL,
    virtual_key_id          TEXT        NOT NULL,
    event_type              TEXT        NOT NULL,
    currency                TEXT        NOT NULL,
    estimated_amount_micros BIGINT,
    actual_amount_micros    BIGINT,
    prompt_tokens           BIGINT      NOT NULL,
    completion_tokens       BIGINT      NOT NULL,
    total_tokens            BIGINT      NOT NULL,
    token_usage_source      TEXT        NOT NULL,
    pricing_version         TEXT        NOT NULL,
    reason                  TEXT        NOT NULL,
    config_generation       TEXT        NOT NULL,
    node_id                 TEXT        NOT NULL,
    attempts_json           JSONB       NOT NULL,
    received_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_billing_events_reservation_id ON billing_events (reservation_id);
CREATE INDEX IF NOT EXISTS idx_billing_events_request_uuid ON billing_events (request_uuid);

-- 4. Reservation 状态机（同一 reservation_id 在事务内 SELECT ... FOR UPDATE 串行化）
CREATE TABLE IF NOT EXISTS billing_reservations (
    reservation_id    TEXT        PRIMARY KEY,
    request_uuid      TEXT        NOT NULL,
    team_id           TEXT        NOT NULL,
    member_id         TEXT        NOT NULL,
    virtual_key_id    TEXT        NOT NULL,
    state             TEXT        NOT NULL, -- RESERVED | SETTLED | RELEASED | UNKNOWN | EXPIRED
    currency          TEXT        NOT NULL,
    estimated_micros  BIGINT      NOT NULL DEFAULT 0,
    actual_micros     BIGINT,
    pricing_version   TEXT        NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_billing_res_state_expires ON billing_reservations (state, expires_at);
CREATE INDEX IF NOT EXISTS idx_billing_res_request_uuid ON billing_reservations (request_uuid);

-- 5. 不可变账本流水（delta_micros 之和必须与 reservation 最终应扣金额严格对平）
CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id        BIGSERIAL   PRIMARY KEY,
    event_id        TEXT        NOT NULL,
    reservation_id  TEXT        NOT NULL,
    request_uuid    TEXT        NOT NULL,
    team_id         TEXT        NOT NULL,
    entry_type      TEXT        NOT NULL, -- RESERVE_HOLD | SETTLE_ADJUST | RELEASE_UNHOLD | EXPIRE_MARK | MANUAL_ADJUST
    currency        TEXT        NOT NULL,
    delta_micros    BIGINT      NOT NULL, -- 正数=冻结/扣费，负数=退回/解冻
    reason          TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, entry_type)
);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_reservation_id ON ledger_entries (reservation_id);
```

#### 2. 账本记账与对平不变量（`pkg/controlplane/ledger/`）
每一笔 `BillingEvent` 在单个数据库事务内串行处理（先对 `billing_events` 做 `INSERT ... ON CONFLICT (event_id) DO NOTHING`，若已存在直接幂等成功返回，**绝不二次入账**）：

1. **`BILLING_RESERVE`**：
   - 若 `billing_reservations` 不存在该 `reservation_id`：插入 `state = 'RESERVED'`，`estimated_micros = est`，同时写入流水 `entry_type = 'RESERVE_HOLD'`, `delta_micros = +est`。
   - 若因网络乱序该 `reservation_id` 已被提前到达的 `SETTLE`/`RELEASE` 终结：仅记录 `billing_events`，不再重新冻结，递增 `billing.finalize_conflict_total`。
2. **`BILLING_SETTLE`**：
   - 控制面按权威价格表用整数公式计算真实金额：
     `actualMicros = (promptTokens*inputRate + 500)/1000 + (completionTokens*outputRate + 500)/1000`（若未命中价格表且事件携带 `actual_amount_micros` 则使用之，全程 `int64`）。
   - 若当前为 `RESERVED` 或 `UNKNOWN`：
     - 计算差额 `diff = actualMicros - estimatedMicros`；
     - 写入流水 `entry_type = 'SETTLE_ADJUST'`, `delta_micros = diff`（**对平验证：`RESERVE_HOLD (+est) + SETTLE_ADJUST (actual - est) == actual`！**）；
     - 更新 `state = 'SETTLED'`, `actual_micros = actualMicros`。
   - 若因乱序 `RESERVE` 尚未到达：直接创建 `state = 'SETTLED'`, `estimated_micros = 0`, `actual_micros = actualMicros`，并写入 `entry_type = 'SETTLE_ADJUST'`, `delta_micros = +actualMicros`（**依然严格对平 == `actual`！**）。
   - 若已处于 `SETTLED` / `RELEASED`：记录 `billing.finalize_conflict_total`，不重复写入流水！
3. **`BILLING_RELEASE`**：
   - 若当前为 `RESERVED`：写入 `entry_type = 'RELEASE_UNHOLD'`, `delta_micros = -estimatedMicros`（**对平验证：`+est + (-est) == 0`！**），更新 `state = 'RELEASED'`, `actual_micros = 0`。
   - 若乱序先于 `RESERVE` 到达：创建 `state = 'RELEASED'`, `estimated_micros = 0`, `actual_micros = 0`（流水净额 `0`）。
   - 若已为 `UNKNOWN`：不自动全额解冻（除非显式 `ADJUST`），记录 `billing.finalize_conflict_total`。
4. **`BILLING_UNKNOWN`**：
   - 若当前为 `RESERVED`：更新 `state = 'UNKNOWN'`，**不写负向流水（保留 `+est` 冻结额度）**，等待对账任务终结。
5. **`BILLING_EXPIRE`**（控制面 Sweeper 生成）：
   - 仅作用于 `state = 'RESERVED'` 且已超期的 reservation：更新 `state = 'EXPIRED'`，写入 `entry_type = 'EXPIRE_MARK'`, `delta_micros = 0`（**明确语义：过期清理不等于免费，冻结额度保持直到对账或人工调整**），递增 `billing.reservation_expired_total`。
6. **`BILLING_ADJUST`**（控制面人工或上游账单对账生成）：
   - 允许带正/负 `actual_amount_micros` 修正差额，写入 `entry_type = 'MANUAL_ADJUST'`, `delta_micros = adjustMicros`，可终结 `UNKNOWN`/`EXPIRED` 状态。

#### 3. gRPC Ingest 服务（`pkg/controlplane/ingest/server.go`）
- 实现 `aigwv1.UsageIngestServer`（`Report`）与 `aigwv1.BillingIngestServer`（`Publish`）：
  - 对每条记录先做基础合法性校验（`event_id != ""`、`request_uuid != ""`、`BillingEvent.reservation_id != ""`、`event_type != UNSPECIFIED`）：格式错误返回 `Rejection{EventId, Reason, Retryable: false}`；
  - 写入 `LedgerStore`：
    - 成功或幂等重复 → `accepted++`；
    - 临时存储错误（连接断开/事务死锁/超时）→ 返回 `Rejection{EventId, Reason, Retryable: true}`，通知数据面留在 Outbox 退避重试！

---

### 切片 M4-E：过期清理、对账任务、控制面入口与端到端测试

#### 1. 过期清理与对账任务（`pkg/controlplane/reconcile/sweeper.go`）
- **`SweepExpired(ctx, now)`**：
  - 查询所有 `state = 'RESERVED' AND expires_at <= now` 的 reservation；
  - 为每条生成确定性 `event_id = "expire:" + reservationID` 的 `BILLING_EXPIRE` 事件并提交到 `LedgerStore`（幂等安全，多实例重复扫也不会重复记账）。
- **`ReconcileUnknown(ctx, now)`**：
  - 查询 `state = 'UNKNOWN'`（或 `EXPIRED`）的 reservation；
  - 按 `request_uuid` 查询 `usage_reports`：若已收到该请求的迟到 `UsageReport` 且 `token_usage_source` 为 `UPSTREAM` 或 `ESTIMATED`，则生成确定性 `event_id = "reconcile-settle:" + reservationID` 的 `BILLING_SETTLE` 事件，自动按价格表完成多退少补并终结为 `SETTLED`！
- 提供后台 `Run(ctx, interval)` 循环驱动两项周期任务。

#### 2. 参考控制面入口（`cmd/aigw-control-plane/main.go`）
按设计文档 §8.3 读取控制面配置，启动 `UsageIngest` / `BillingIngest` gRPC 服务与后台 `Sweeper/Reconciler`，支持 `SIGINT/SIGTERM` 优雅退出。

---

## 5. 不可违反的工程与账务不变量（Review 红线）

1. **绝不丢失账务且绝不双记**：同一 `event_id` 重发 N 次，数据库只记 1 笔流水；同一 `reservation_id` 重复 `SETTLE` 或 `RELEASE`，账本余额绝不二次退回。
2. **零 Float 金额运算**：`pkg/report`、`pkg/aigw`、`pkg/controlplane/ledger` 全程 `int64` micros 记账，禁止出现 `float64` 乘除法算钱。
3. **账本严格对平**：对任意已终结 `reservation_id`：
   - `SETTLED` → `SUM(ledger_entries.delta_micros) == actual_micros`；
   - `RELEASED` → `SUM(ledger_entries.delta_micros) == 0`；
   - `UNKNOWN` / `EXPIRED` → 保持 `estimated_micros` 冻结不擅自清零。
4. **Usage 与 Billing 故障域彻底隔离**：两条通道独立 Outbox 目录、独立 worker goroutine、独立 gRPC 连接；即使 Usage 服务端宕机或洪峰积压，Billing 通道与代理请求路径均不受阻塞。
5. **代理热路径非阻塞**：`ReportUsage`/`PublishBilling` 绝不同步等待网络 RPC；服务端不可用时代理请求仍正常返回 `200`，事件留存本地磁盘 Outbox，服务端恢复后自动续传。
6. **深拷贝与隐私脱敏**：事件入队前完成不可变拷贝；`UsageReport` / `BillingEvent` 绝不包含 prompt、completion、Authorization、VirtualKey 明文、厂商 API key 或 URL query string。
7. **既有测试零回归**：未配置 `ai_gateway.reporting` 时默认使用 `Noop` Reporter，M0/M1/M2/M3 全部 14 个测试包 100% 原样通过。

---

## 6. M4 测试矩阵与验收门禁

必须全部覆盖以下测试场景（逐条对应设计文档 §11 M4 的 5 条验收标准）：

| # | 测试文件与建议用例名 | 核心断言 | 对应 M4 验收 |
|---|---|---|---|
| 1 | `pkg/report/outbox_test.go`：`TestFileOutboxPersistenceCompactAndDropOldest` | 写入 → 重启恢复完整顺序；部分 Commit 仅重放未确认项；超容量淘汰最旧并计数；损坏尾帧可恢复 | 持久 Outbox 可靠性 |
| 2 | `pkg/report/worker_test.go`：`TestBatchWorkerRetryableAndPermanentRejection` | 批量触发（`batch_size` / `flush_interval`）；`retryable=true` 留在 outbox 退避重发成功；`retryable=false` 丢弃并计 `rejected_permanent_total`；Shutdown 限时保留未发 outbox 并在重启后续传 | 批量重试、Ack 语义与续传 |
| 3 | `pkg/controlplane/ledger/ledger_test.go`：`TestIdempotentConsumeOutOfOrderAndBalance` | ① 同一 `event_id` 重发 3 次只记 1 笔流水；<br>② `SETTLE` 先于 `RESERVE` 到达、`UsageReport` 晚于 `BillingEvent` 到达均能正确关联且账本 `SUM(delta_micros)` 严格对平；<br>③ 价格表纯 `int64` 计算无 float 误差 | 幂等消费 + 乱序关联 + 无 float 对平 |
| 4 | `pkg/controlplane/reconcile/sweeper_test.go`：`TestSweepExpiredAndReconcileUnknown` | 超期 `RESERVED` 被 Sweeper 标记 `EXPIRED`（`delta=0` 不当免费）且幂等；`UNKNOWN` 收到迟到 `UsageReport` 后自动结算为 `SETTLED` 并退回差额 | 过期清理与对账任务 |
| 5 | `pkg/server/aigw_m4_e2e_test.go`：`TestM4EndToEndReportingOutageRecoveryAndAudit` | 完整串联 `govoy`（带磁盘 Outbox）+ 控制面 `UsageIngest`/`BillingIngest` + `LedgerStore`：<br>① 成功请求、401 鉴权失败、429 限流、Fallback 切换、上游超时/取消 5 类请求均有准确 `UsageReport` 与明确最终状态，且零敏感信息泄露；<br>② 停掉控制面 gRPC 服务期间代理请求仍返回 `200` 不阻塞，事件积压在本地 Outbox；重启控制面服务后 Outbox 自动续传，且重复投递不重复入账，账本对平；<br>③ `/reporting` Admin 接口准确反映队列深度与状态 | 完整覆盖 M4 全部 5 条验收标准 |

> **PostgreSQL 真库联调**：在 `pkg/controlplane/ledger/postgres_test.go` 中增加可选测试：当环境变量 `AIGW_TEST_POSTGRES_DSN` 非空（例如用 Docker 启动 `postgres:16`）时，自动执行 `schema.sql` 并跑通与 `MemoryStore` 同一套幂等/乱序/对平测试矩阵；未设置环境变量时自动 `t.Skip`，确保离线 `go test ./...` 稳定全绿。

### 完成门禁命令（交付前必须全部退出码为 0）

```powershell
go build ./...
go vet ./...
buf lint
go test -count=1 ./...
```
（开启 CGO 或 Linux CI 环境下额外通过 `go test -race -count=1 ./...`。）

---

## 7. 示例 Bootstrap 配置（M4 目标形态）

可在实现 `M4-C/E` 时新增 `configs/aigw-m4-bootstrap.yaml` 并纳入 `TestLoadExampleConfigs`：

```yaml
node:
  id: govoy-aigw-01
  cluster: ai-gateway-dev

admin:
  address: 127.0.0.1:9901

istio:
  ads:
    address: 127.0.0.1:18010
    insecure: true
    initial_fetch_timeout: 15s
    required_types:
      - CDS
      - RDS
      - SDS
      - TEAM_MEMBER
      - VIRTUAL_KEY
      - PROVIDER_POOL
      - FALLBACK
      - RATE_LIMIT
      - QUOTA

ai_gateway:
  policy_store:
    redis:
      address: 127.0.0.1:6379
      username_env: GOVOY_REDIS_USERNAME
      password_env: GOVOY_REDIS_PASSWORD
      operation_timeout: 50ms
  reporting:
    usage:
      grpc_address: 127.0.0.1:18011
      insecure: true # 生产替换为 tls: { ca_file, cert_file, key_file }
      batch_size: 200
      flush_interval: 1s
      outbox_dir: var/outbox/usage
      max_outbox_bytes: 67108864
    billing:
      grpc_address: 127.0.0.1:18012
      insecure: true # 生产替换为 tls: { ca_file, cert_file, key_file }
      batch_size: 100
      flush_interval: 500ms
      outbox_dir: var/outbox/billing
      max_outbox_bytes: 67108864

static_resources:
  listeners:
    - name: ai_ingress
      address: 0.0.0.0:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ai_ingress
                server_name: go-voy
                request_timeout: 30s
                max_request_bytes: 2097152
                rds:
                  route_config_name: ai_routes
                  ads: true
                http_filters:
                  - name: go_voy.filters.http.aigw
                  - name: envoy.filters.http.router
```
