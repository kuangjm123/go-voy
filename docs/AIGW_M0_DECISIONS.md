# AI Gateway M0 决策记录

> 状态：生效中
> 日期：2026-12-11
> 关联：`docs/ISTIO_AI_GATEWAY_DESIGN.md`（设计提案，不承载最终决定）、
> `api/aigw/v1/report.proto`（已按本文 D-8 落型）
>
> 本文件与设计文档的分工：设计文档是"提案"；本文件记录**已冻结**的决定。
> 每条决定给出理由、首版形态、以及重开条件，避免后续实现者各自"合理推断"。

---

## D-8 首版 Reporter 传输：批量 gRPC + 有界持久 outbox

**对应设计文档 §13 决策 8 与 §11 M0 工作项"决定首版 gRPC reporter 或 MQ"。**

### 决定

首版 UsageReport 与 BillingEvent **都走 gRPC**：`report.proto` 已定义的
`UsageIngest.Report` / `BillingIngest.Publish` 批量 unary RPC。不引入
Kafka/NATS。两条通道的"至少一次投递"由数据面本地的**有界持久 outbox**
保证，不依赖消息中间件。

### 备选与放弃原因

| 备选 | 放弃原因 |
|---|---|
| Kafka / NATS | 仓库与 `go.mod` 目前没有任何 MQ 基础设施（仅 `gopkg.in/yaml.v3`），设计文档 §7.4 的前提也是"已有 Kafka/NATS 时再实现 MQ adapter"。首版引入 MQ 要背上 topic/分区规划、schema registry、broker 可用性、消费组再平衡、按 `event_id` 幂等消费的完整运维面，与当前要解决的问题不成比例。 |
| 自写"长得像 xDS"的 JSON 长连接上报 | 设计文档 §5.1 明确禁止：version/nonce/重连/删除语义会重复踩坑，且与 ADS 双向流产生第二套协议状态机。 |
| 无 outbox、内存 channel 直发 | 与 §0.6 "至少一次投递 + 幂等消费"的承诺直接矛盾：进程重启即丢账，Billing 不能接受。 |

**为什么这个选择不会产生日后要推翻的工作**：幂等键（`event_id`）在 gRPC
与 MQ 下都是必需品；`report.proto` 的批量消息与传输无关；未来 MQ
adapter 只需实现同一 `Reporter` 接口，消息定义零改动。选定 gRPC 只影响
传输层，不影响任何账务语义。

### 首版形态（M4 落地时必须遵守）

1. **传输**：unary 批量 RPC；Usage 与 Billing 独立地址、独立队列、
   独立故障域——审计洪峰不得拖慢账务事件，反之亦然。
2. **可靠层**：两条通道都配本地有界持久 outbox（即设计文档 §8.2
   bootstrap 示例中 `reporting.usage/billing.outbox_dir` 的形态）：
   - Usage：容量按"峰值事件速率 × 可容忍丢失窗口"配置；队列满时丢最旧
     并计数——审计明细允许有损，但必须有 `report_dropped_total` 指标。
   - Billing：容量按"控制面最长预期不可用时间 × 峰值事件速率"配置；
     队列满时丢最旧**必须触发告警**；不允许退化为纯内存 channel。
   - 批量与 flush：按 `batch_size` 或 `flush_interval` 先到者；发送失败
     指数退避加 jitter；批量有大小和时间上限。
3. **安全**：生产 mTLS，与 ADS 复用同一套 PKI；上报地址与凭证走本地
   bootstrap / 环境变量，不经 xDS 下发（§8）；仅本地开发允许 insecure。
4. **接口约束**：`pkg/report` 定义 `UsageReporter` / `BillingReporter`
   接口，gRPC 是其首个 adapter；业务与 Filter 代码不得直接依赖 grpc
   client 类型。同一时刻每条通道**只有一个后端**，禁止 gRPC 与 MQ 双写
   （双写 = 双倍投递，幂等消费也挡不住重复审计成本）。
5. **故障语义**：上报端不可用或队列满不得拖死代理请求路径；入队前生成
   不可变 deep copy，异步 worker 不长期持有可变的 `StreamContext`。
   Shutdown 顺序：停止接收新请求 → 完成在途结算 → 限时 flush；超时限
   保留 outbox，下次启动续传。
6. **观测**：`report_queue_depth{channel}`、`report_dropped_total{channel}`、
   队列最旧事件年龄；`Ack.rejected[].retryable=false` 丢弃并计数，
   `retryable=true` 留在 outbox 退避重试。

### 重开本决策的触发条件（满足其一即重估 MQ adapter）

1. 团队引入或已有 Kafka/NATS（最直接）；
2. 出现第二个消费方需要独立消费同一事件流（BI、审计、计费各自订阅，
   gRPC unary 无法多方投递）；
3. gRPC ingest 成为瓶颈，或需要跨集群/削峰投递。

---

## 决策清单状态（对应设计文档 §13）

| # | 决策 | 状态 |
|---|---|---|
| 1 | VirtualKey 格式、轮换、verifier | OPEN；proto 暂按 `<key_id>.<secret>` + HMAC-SHA256 落型 |
| 2 | TPM 请求前估算规则 | OPEN；proto 提供 `TokenEstimationStrategy` 三档枚举 |
| 3 | POST 重试默认与厂商 idempotency key | OPEN；`allow_retry_non_idempotent` 默认 false 已落型 |
| 4 | 429 冷却粒度 | OPEN；`CooldownScope` 默认 PROVIDER_CREDENTIAL 已落型 |
| 5 | Redis 故障时各类限流的 fail-open/closed | OPEN；`FailureMode` 必填、拒绝 UNSPECIFIED 已落型 |
| 6 | 断开/流式中断/usage 缺失的结算规则 | OPEN；BILLING_UNKNOWN 不自动全额解冻已冻结 |
| 7 | 时区、金额单位、价格版本、跨周期归属 | 部分冻结：金额 int64 micros、禁 float；周期归属建议按 reservation 创建时刻 |
| 8 | **首版 Usage/Billing 传输** | **已决：gRPC + 持久 outbox（本文 D-8）** |
| 9 | 全量 VirtualKey vs 分片、何时升 Delta ADS | OPEN；首版全量 + wildcard 订阅 |
| 10 | 首版是否只支持非流式 | OPEN；`allow_streaming` 已预留显式拒绝语义 |
