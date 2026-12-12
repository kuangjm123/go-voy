# M3 实施指导文档：VirtualKey 鉴权、限流、配额与幂等 Finalize

> 状态：可执行实施指南（面向负责落地 M3 的 Agent）  
> 日期：2026-12-12  
> 上游设计：[`docs/ISTIO_AI_GATEWAY_DESIGN.md`](ISTIO_AI_GATEWAY_DESIGN.md)（§4、§5.4–5.6、§6.1、§6.4–6.5、§8.1–8.2、§10.1/10.3/10.4、§11 M3、§12、§13）  
> 协议契约：[`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto)、[`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go)、[`docs/AIGW_M0_DECISIONS.md`](AIGW_M0_DECISIONS.md)  
> 前置基线：M0（协议冻结、校验器、P0 正确性修复）、M1（SotW ADS、CDS/RDS 热更新、Cluster 安全退休）与 M2（`SecretStore`/SDS、上游 HTTPS/mTLS、ProviderPool/FallbackPolicy、模型路由、OpenAI 非流式转发）均已落地并通过全部 13 个测试包。

---

## 0. 给执行 Agent 的核心指令

开始编码前请遵守以下总原则：

1. **严守范围，不越界做 M4/M5**：M3 只做 **剩余 4 类 AI 自定义资源（`TeamMemberConfig`/`VirtualKeyConfig`/`RateLimitPolicy`/`QuotaPolicy`）+ VirtualKey 鉴权与权限 + Redis/Local QPM/TPM/并发 Lease + 日/月 Quota 预留与结算 + 幂等 Finalize**。不要顺手实现 gRPC Reporter、持久 Outbox、PostgreSQL Ledger（M4）或 SSE 真流式（M5），但请在 `AIRequestContext` 上保留干净的强类型结果字段和可选 `FinalizeObserver` 钩子，便于 M4 无侵入接入。
2. **严格按 5 个切片（`M3-A` → `M3-E`）分步落地**：每完成一个切片即运行对应单测与全量 `go test ./...`，确保 M0/M1/M2 既有测试全程保持绿色。
3. **复用既有校验器与基础设施**：4 类新增资源的语义校验直接复用 [`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go) 的 `ValidateTeamMemberConfig`、`ValidateVirtualKeyConfig`、`ValidateRateLimitPolicy`、`ValidateQuotaPolicy`；ADS 测试复用 [`pkg/xds/ads/fake/server.go`](../pkg/xds/ads/fake/server.go)。
4. **账务与安全红线不可妥协**：
   - VirtualKey 明文与 `verifier.digest` 绝不进入日志、Admin API、`/config_dump`、`/xds`、NACK 错误或指标；
   - 金额与额度计算全程使用 `int64`（token 数或 micros），**严禁 `float64`**；
   - 并发 Lease 释放必须校验唯一 token；TPM/Quota 的 `Settle` / `Release` / `MarkUnknown` 必须按 `reservation_id` 幂等；`UNKNOWN` 绝不能自动全额解冻。

---

## 1. 范围与非目标

| M3 要做 | M3 不做（明确延期） |
|---|---|
| ADS 接入剩余 4 类根资源：`TeamMemberConfig`、`VirtualKeyConfig`、`RateLimitPolicy`、`QuotaPolicy` | `UsageReport` / `BillingEvent` gRPC Reporter 与本地持久 Outbox（M4） |
| 动态 SDS 订阅扩展：自动收集并订阅 `VirtualKeyConfig.verifier.secret_name`（HMAC key） | PostgreSQL 账务流水表与控制面 `EXPIRE`/`ADJUST` 对账任务（M4） |
| Coordinator 扩展依赖图、warming 与 `aigw.RuntimeSnapshot` 全量发布 | SSE / `stream:true` 真流式转发与流式 token 统计（M5） |
| VirtualKey 鉴权（`<key_id>.<secret>` + HMAC-SHA256 常量时间比对）、Key/成员 `ACTIVE` 检查、Route/Model 权限白名单（默认 fail-closed） | 独立控制面进程 `cmd/aigw-control-plane`（后续） |
| 本地 Bootstrap 配置 Redis（`ai_gateway.policy_store.redis`，密码走环境变量、不走 xDS、Admin 脱敏） | 厂商真实价格表同步（M3 额度为 `UNIT_MICROS` 时使用确定的单位估算/预留策略或 `UNIT_TOKENS`，真实费率结算仍在控制面 M4） |
| `pkg/policy`：QPM、TPM（预留/结算/退差额）、并发（TTL + 唯一 token Lease）、日/月 Quota（时区对齐窗口、hard/soft、预留状态机）的 Redis Lua 原子实现 + Local 单进程实现 | 第七类价格 xDS 资源（设计文档 §6.5 明确不做） |
| 显式 `FailureMode`（`FAIL_OPEN`/`FAIL_CLOSED`）与短超时控制、降级指标 | |
| 幂等 `Finalize` 状态机（覆盖成功、401/403/429 本地拒绝、上游异常、超时、客户端断开、panic）与多副本并发测试 | |

---

## 2. 新增依赖与当前代码基线

### 2.1 需要新增的 Go 依赖（`go.mod` 当前无 Redis 客户端）
```bash
go get github.com/redis/go-redis/v9
go get github.com/alicebob/miniredis/v2   # 仅测试用：支持内存模拟多副本共享 Redis 与 Lua EVAL/EVALSHA
```
> 注意：单测和 E2E 测试默认使用 `miniredis/v2`，避免依赖本机 Docker 才能跑 `go test ./...`；如后续需要对接真实 Redis，可由环境变量控制可选集成测试。

### 2.2 可直接复用的 M0/M1/M2 基线

| 模块 | 已有能力 | M3 改造点 |
|---|---|---|
| [`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go) | 已实现全部 6 类根资源校验（含 IANA timezone `time/tzdata` 校验） | 直接复用 |
| [`pkg/secret/store.go`](../pkg/secret/store.go) | 已有 `Store.GetGeneric`、`Has`、脱敏输出 | 直接存放 VirtualKey 的 HMAC key（`KindGeneric`） |
| [`pkg/xds/coordinator/coordinator.go`](../pkg/xds/coordinator/coordinator.go) | 已有 CDS/RDS/SDS/Pool/Fallback 依赖图、动态 `syncSecretNames` 与原子发布 | 扩展 4 类新资源 staging、依赖检查及 HMAC secret 动态订阅 |
| [`pkg/aigw/snapshot.go`](../pkg/aigw/snapshot.go) | 已有 `RuntimeSnapshot` 与 `SnapshotStore` | 扩充 `TeamMembers`、`VirtualKeys`、`RateLimits`、`Quotas` |
| [`pkg/aigw/context.go`](../pkg/aigw/context.go) | 已有强类型 `RequestContext` 与 `Attempts []AttemptRecord` | 扩充 `Identity`、`ReservationID`、`ConcurrencyLeases`、`Usage`、`FinalizeState` 等字段 |
| [`pkg/filter/http/aigw/filter.go`](../pkg/filter/http/aigw/filter.go) | 已有 `DecodeHeaders` / `DecodeData` / `OnDestroy` 编排骨架 | 补齐：鉴权 → 路由/模型权限 → QPM/并发/TPM/Quota 预留 → 响应 `usage` 提取 → `EncodeHeaders`/`OnDestroy` 幂等 `Finalize` |
| [`pkg/router/router.go`](../pkg/router/router.go) | `forwardAI` 已执行多 attempt fallback 并填充 `aiCtx.Attempts` | 无需在 `router` 里写任何 Redis/计费逻辑；仅确保 `Attempts` 与 `Response` 完整供 `aigw` Filter 在 `EncodeHeaders`/`OnDestroy` 结算 |
| [`pkg/server/runtime.go`](../pkg/server/runtime.go) | 已有跨 Listener 共享的 `GatewayRuntime` | 挂载共享的 `policy.Engine`（单个 Redis 连接池 + Local Limiter）并在 `Server.Shutdown` 优雅关闭 |

---

## 3. 目标目录与依赖方向

```text
pkg/config/
  config.go                     新增 AIGatewayConfig / PolicyStoreConfig / RedisConfig（含脱敏）
  loader.go                     校验 ai_gateway.policy_store.redis 与新增 4 类 required_types

pkg/xds/
  xds.go                        新增 TeamMemberType、VirtualKeyType、RateLimitPolicyType、QuotaPolicyType
  decode/aigw.go                新增 TeamMemberConfig / VirtualKeyConfig / RateLimitPolicy / QuotaPolicy 解码
  coordinator/coordinator.go    扩展 4 类资源 staging、跨资源依赖图、HMAC secret 收集、原子发布

pkg/aigw/
  config.go                     新增 TeamMember、VirtualKey、RateLimitPolicy、QuotaPolicy 内部 DTO
  snapshot.go                   RuntimeSnapshot 纳入 4 类只读索引（VirtualKey 按 key_id 索引）
  auth.go                       新增（M3-B）：Token 解析、HMAC-SHA256 常量时间校验、状态与权限判定
  usage.go                      新增（M3-D）：请求前 Token 估算、OpenAI 响应 usage 解析、TokenUsageSource
  context.go                    扩展 RequestContext：Identity、ReservationID、PolicyHandles、Usage、Finalize 状态
  metrics.go                    补充 auth_failure / rate_limited / quota_rejected / fail_open 指标

pkg/policy/                     新增（M3-C）：限流与额度引擎，不依赖 HCM/xDS/Router
  types.go                      PolicyScope、Lease、Reservation、QuotaState、Engine 接口
  period.go                     IANA 时区对齐的日/月窗口键与精确窗口到期 TTL 计算
  local.go                      单进程内存 Limiter（BACKEND_LOCAL）
  redis.go                      go-redis 客户端封装、环境变量凭证读取、短超时与故障策略执行
  scripts.go                    Redis 原子 Lua 脚本（QPM、TPM Reserve/Settle/Release、Concurrency Acquire/Release、Quota Reserve/Settle/Release/Unknown）
  engine.go                     统一策略门面（路由到 Redis/Local，按 FailureMode 处理超时/故障并打指标）

pkg/filter/http/aigw/
  filter.go                     扩展（M3-E）：完整请求链路编排 + EncodeHeaders usage 提取 + 幂等 Finalize

pkg/istio/
  module.go                     支持订阅与校验 TEAM_MEMBER / VIRTUAL_KEY / RATE_LIMIT / QUOTA

pkg/server/
  runtime.go / server.go        初始化共享 policy.Engine，注入 Filter，Shutdown 时关闭 Redis 连接
```

### 依赖方向铁律（严禁破坏）
- `pkg/policy` **只可** import `pkg/config`、`pkg/stats`、`pkg/aigw`（或其自身独立值类型），**不得** import `pkg/hcm`、`pkg/router`、`pkg/xds/*`、`pkg/server`。
- `pkg/router` **不得** import `pkg/policy`、`pkg/istio`、`pkg/report`。
- `pkg/aigw` **不得** import `pkg/hcm`、`pkg/xds/*`、`pkg/server`、Redis 客户端。
- **兼容性边界**：仅当 AI 路由启用了鉴权（如 `Snapshot` 中存在 `VirtualKeys` 或路由/配置开启鉴权，见第 7 节约定）或引用了策略时才执行对应检查，**绝不破坏 M1 纯路由测试和 M2 无 VirtualKey 时的既有 E2E 测试**！

---

## 4. 分步实施切片（按顺序逐片落地）

### 切片 M3-A：4 类自定义资源接入、Coordinator 依赖图与 Redis Bootstrap 配置

#### 1. 扩展 `pkg/xds/xds.go`
新增 4 个根资源 TypeURL 常量（与 `config.proto` 字面量逐字符一致）：
```go
const (
    TeamMemberType      TypeURL = "type.googleapis.com/govoy.aigw.v1.TeamMemberConfig"
    VirtualKeyType      TypeURL = "type.googleapis.com/govoy.aigw.v1.VirtualKeyConfig"
    RateLimitPolicyType TypeURL = "type.googleapis.com/govoy.aigw.v1.RateLimitPolicy"
    QuotaPolicyType     TypeURL = "type.googleapis.com/govoy.aigw.v1.QuotaPolicy"
)
```

#### 2. 扩展 `pkg/config/config.go` 与 `pkg/config/loader.go`
按设计文档 §8.2 新增本地启动配置（**严禁通过 xDS 下发 Redis 凭证**）：
```go
type AIGatewayConfig struct {
    PolicyStore *PolicyStoreConfig `yaml:"policy_store"`
}

type PolicyStoreConfig struct {
    Redis *RedisConfig `yaml:"redis"`
}

type RedisConfig struct {
    Address          string   `yaml:"address"`
    DB               int      `yaml:"db"`
    UsernameEnv      string   `yaml:"username_env"`
    PasswordEnv      string   `yaml:"password_env"`
    TLSCAFile        string   `yaml:"tls_ca_file"`
    OperationTimeout Duration `yaml:"operation_timeout"` // 默认 50ms
}
```
在 `Bootstrap` 中新增 `AIGateway *AIGatewayConfig`（`yaml:"ai_gateway"`）：
- `loader.go`：
  - 校验 `Redis.Address` 为合法 `host:port`、`OperationTimeout >= 0`；
  - `istio.ads.required_types` 新增支持：`TEAM_MEMBER`、`VIRTUAL_KEY`、`RATE_LIMIT`、`QUOTA`（及各自完整 TypeURL）；
- `Bootstrap.Redacted()`：将 `UsernameEnv`/`PasswordEnv` 原名可保留（不含值），若未来或配置中存在直接凭据字段必须掩码；绝不把从环境变量读出的真实密码存回 `Bootstrap` 结构体中！

#### 3. 扩展 `pkg/aigw/config.go`、`pkg/aigw/snapshot.go` 与 `pkg/xds/decode/aigw.go`
- 在 `pkg/aigw/config.go` 定义领域 DTO：
  - `TeamMember`：`Name`、`TeamID`、`MemberID`、`Role`、`Status`（`Active` / `Disabled`）
  - `VirtualKey`：`Name`、`KeyID`、`TeamID`、`MemberID`、`Status`、`Verifier{Algorithm, Version, SecretName, Digest []byte}`（`String()`/`MarshalJSON()` 强制脱敏 `Digest`！）、`AllowedModels []string`、`AllowedRoutes []string`、`RateLimitPolicy`、`QuotaPolicy`
  - `RateLimitPolicy`：`Name`、`Scope`、`QPM *uint64`、`TPM *uint64`、`Concurrency *uint32`、`FailureMode`、`OperationTimeout`、`Estimation`、`Backend`
  - `QuotaPolicy`：`Name`、`Period`、`Timezone`、`Unit`、`Currency`、`HardLimit`、`SoftLimit *uint64`、`MaxReservation`、`FailureMode`
- 在 `pkg/aigw/snapshot.go` 扩展 `RuntimeSnapshot`：
  - `TeamMembers map[string]*TeamMember`（key 为 `"tm/<team_id>/<member_id>"`）
  - `VirtualKeys map[string]*VirtualKey`（**key 为 `key_id`**，O(1) 鉴权查找，绝不保存明文 token）
  - `RateLimits map[string]*RateLimitPolicy`（key 为 `"ratelimit/<name>"`）
  - `Quotas map[string]*QuotaPolicy`（key 为 `"quota/<name>"`）
- 在 `pkg/xds/decode/aigw.go` 新增 4 个解码函数，**全部先调用 `aigwv1.Validate*`** 再转为 `pkg/aigw` DTO。

#### 4. 扩展 `pkg/xds/coordinator/coordinator.go` 与 `pkg/istio/module.go`
- `Factory` 新增返回 `&aigwv1.TeamMemberConfig{}`、`&aigwv1.VirtualKeyConfig{}`、`&aigwv1.RateLimitPolicy{}`、`&aigwv1.QuotaPolicy{}`。
- `Apply` 支持 4 个新 TypeURL，解码/校验失败立即 NACK，保留 last-known-good。
- **动态 SDS 订阅（`syncSecretNames`）**：除 CDS TLS Secret 和 `ProviderPool.Targets[].CredentialSecret` 外，新增收集所有 `stagedVirtualKeys[].Verifier.SecretName`！
- **跨资源依赖与 Warming 规则**：
  - `VirtualKeyConfig` 依赖：
    - 对应的 `TeamMemberConfig`（`tm/<team_id>/<member_id>`）必须存在；
    - `verifier.secret_name` 必须在 `SecretStore` 中存在且为 `secret.KindGeneric`；
    - 非空 `rate_limit_policy` 必须存在于 `stagedRateLimits`；
    - 非空 `quota_policy` 必须存在于 `stagedQuotas`；
    - 缺失任一依赖 → `VirtualKeyType` 进入 warming，不切换 `RuntimeSnapshot`！
  - `RDS AiRouteConfig` 新增依赖检查：
    - 非空 `rate_limit_policy` 必须存在于 `stagedRateLimits`；
    - 非空 `quota_policy` 必须存在于 `stagedQuotas`；
- **重要：即时失效语义（验收条款 1）**：当 `TeamMemberConfig` 或 `VirtualKeyConfig` 的 `status` 变为 `DISABLED` 或被从全量集合中删除时，不触发 warming 阻塞，必须**立刻发布新 `RuntimeSnapshot`**，使新请求立即被拒绝（在途请求继续使用开始时抓取的旧快照）。
- `pkg/istio/module.go`：
  - 支持 `TEAM_MEMBER` / `VIRTUAL_KEY` / `RATE_LIMIT` / `QUOTA` 的 `required_types`；
  - 仅在配置了 `AIGW != nil` 或 `required_types` 包含对应类型时订阅（注意：**保持 M1 和 M2 既有测试零破坏**——M2 E2E 测试只推 5 类资源，不把 M3 的 4 类资源自动标为 `Required`，且测试 `WaitRequestCount` 若受订阅数量影响，请只在新 `required_types` 包含 M3 类型或显式启用 M3 时追加订阅，或同步检查 M2 E2E 测试！推荐策略：在 `istio.Options` 中增加 `EnableM3Resources bool` 或按 `required_types` / `PolicyEngine != nil` 决定是否追加这 4 类订阅，确保 M1/M2 测试完全无回归）。

---

### 切片 M3-B：VirtualKey 鉴权与路由/模型权限（`pkg/aigw/auth.go`）

#### 1. Token 提取与校验契约（冻结自 `config.proto`）
- 提取来源：优先 `Authorization: Bearer <token>`（大小写不敏感匹配 `Bearer ` 前缀）；若缺省或格式不对返回 `401` + `WWW-Authenticate: Bearer realm="go-voy"`。
- Token 格式：`<key_id>.<secret>`（按首个 `.` 切分；`key_id` 必须匹配 `^vk_[a-z0-9_]{5,29}$`，`<secret>` 非空）。
- 校验流程：
  1. 在当前请求的不可变 `RuntimeSnapshot.VirtualKeys[keyID]` 中查找（找不到 → `401`，`reason="invalid_key"`）；
  2. 从 `secret.Store.GetGeneric(vk.Verifier.SecretName)` 获取 HMAC key（找不到 → `503` 或 `401`，记录告警，不泄露 secret 名）；
  3. 计算 `mac := hmac.New(sha256.New, hmacKey); mac.Write([]byte(rawToken)); got := mac.Sum(nil)`；
  4. **必须使用 `subtle.ConstantTimeCompare(got, vk.Verifier.Digest) == 1`**；不等 → `401`，`reason="invalid_signature"`；
  5. 检查 `vk.Status == StatusActive`（`DISABLED` → `401` 或 `403`，按设计文档 §6.1 line 428：**无效/禁用 VirtualKey 返回 `401`**，`reason="key_disabled"`）；
  6. 查找 `tm := snap.TeamMembers["tm/"+vk.TeamID+"/"+vk.MemberID]`，检查 `tm != nil && tm.Status == StatusActive`（禁用成员/团队 → `403`，`reason="member_disabled"`）。
- 返回强类型 `RequestIdentity{TeamID, MemberID, VirtualKeyID, Role}`，挂载到 `AIRequestContext.Identity`。

#### 2. 路由与模型权限检查（默认 Fail-Closed）
- **路由权限**（可在 `DecodeHeaders` 路由匹配后即执行）：
  - 检查 `vk.AllowedRoutes`：空列表 = **拒绝所有路由**（fail-closed）；包含 `"*"` 或精确包含 `route.Name` 才放行；否则返回 `403`（`reason="route_forbidden"`）。
- **模型权限**（在 `DecodeData` 解析出 JSON `model` 后执行）：
  - 检查 `vk.AllowedModels`：空列表 = **拒绝所有模型**（fail-closed）；包含 `"*"` 或精确包含 `requestedModel` 才放行；否则返回 `403`（`reason="model_forbidden"`）。

#### 3. 脱敏与测试要求（M3-B）
- 错误响应 body 必须是 OpenAI 风格 JSON，绝不回显 token、key_id 以外的密文或 verifier digest；
- `pkg/aigw/auth_test.go`：合法校验、篡改 secret、跨 key_id 挪用 digest、禁用 VirtualKey、禁用 TeamMember、空 `allowed_routes`/`allowed_models` 默认拒绝、`*` 通配、精确匹配、HMAC key 轮换后立即生效。

---

### 切片 M3-C：限流与额度引擎（`pkg/policy/`）

#### 1. 核心接口设计（`pkg/policy/types.go`）
```go
package policy

type QuotaState string

const (
    QuotaNew      QuotaState = "NEW"
    QuotaReserved QuotaState = "RESERVED"
    QuotaSettled  QuotaState = "SETTLED"
    QuotaReleased QuotaState = "RELEASED"
    QuotaUnknown  QuotaState = "UNKNOWN"
)

type ScopeTarget struct {
    PolicyName string
    ScopeKey   string // 按 Scope 计算出的稳定键，例如 key_id / member_id / team_id / model / provider
}

type ConcurrencyLease struct {
    PolicyName string
    ScopeKey   string
    Token      string        // 全局唯一 lease token，释放时必须比对
    Backend    aigw.RateLimitBackend
    ExpiresAt  time.Time
}

type TPMReservation struct {
    ReservationID string
    PolicyName    string
    ScopeKey      string
    WindowKey     string
    Estimated     int64
    Backend       aigw.RateLimitBackend
}

type QuotaReservation struct {
    ReservationID string
    PolicyName    string
    ScopeKey      string
    PeriodKey     string // e.g. "2026-12-12" or "2026-12" (in policy IANA timezone)
    Unit          aigw.QuotaUnit
    Currency      string
    Estimated     int64  // int64 only; never float64!
    SoftBreached  bool
}

type Engine interface {
    CheckQPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string) (allowed bool, retryAfter time.Duration, err error)
    AcquireConcurrency(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey string, ttl time.Duration) (*ConcurrencyLease, bool, error)
    ReleaseConcurrency(ctx context.Context, lease *ConcurrencyLease) error

    ReserveTPM(ctx context.Context, pol *aigw.RateLimitPolicy, scopeKey, reservationID string, estimated int64) (*TPMReservation, bool, time.Duration, error)
    SettleTPM(ctx context.Context, res *TPMReservation, actual int64) error
    ReleaseTPM(ctx context.Context, res *TPMReservation) error

    ReserveQuota(ctx context.Context, pol *aigw.QuotaPolicy, scopeKey, reservationID string, estimated int64, now time.Time) (*QuotaReservation, bool, error)
    SettleQuota(ctx context.Context, res *QuotaReservation, actual int64) error
    ReleaseQuota(ctx context.Context, res *QuotaReservation) error
    MarkQuotaUnknown(ctx context.Context, res *QuotaReservation) error

    Close() error
}
```

#### 2. 时区对齐窗口计算（`pkg/policy/period.go`）
严格遵守设计文档 §6.5 & `config.proto`：
- **QPM / TPM 窗口**：对齐 Unix epoch UTC 的固定 60 秒桶：`bucket = now.UTC().Unix() / 60`，窗口剩余秒数 `retryAfter = 60 - (now.UTC().Unix() % 60)`。
- **Quota 日/月窗口**：
  - 使用 `time.LoadLocation(tz)`（空串默认 `"UTC"`，依赖 `_ "time/tzdata"` 保证 Windows/Linux 行为一致）；
  - 请求归属到 **`ReserveQuota` 创建时刻 `now.In(loc)`** 所在的周期（即使过零点才 `Settle`，仍按 `res.PeriodKey` 记入原周期）；
  - `PERIOD_DAILY`：`periodKey = localNow.Format("2006-01-02")`，周期终点为次日 `00:00:00`（`loc`）；
  - `PERIOD_MONTHLY`：`periodKey = localNow.Format("2006-01")`，周期终点为次月 1 日 `00:00:00`（`loc`）；
  - Redis key TTL = `nextBoundary.Sub(now) + 7*24*time.Hour`（**绝不能简单写成 `24*time.Hour`**！）。

#### 3. Redis Lua 原子脚本设计（`pkg/policy/scripts.go`）

必须用原子 Lua 脚本保证多副本强一致与幂等性：

1. **QPM (`luaCheckQPM`)**：
   - `KEYS[1]` = `aigw:qpm:{policy}:{scopeKey}:{minuteBucket}`
   - `ARGV[1]` = `limit`, `ARGV[2]` = `ttlSeconds` (120)
   - 逻辑：读取当前值 `cur = tonumber(redis.call('GET', KEYS[1]) or '0')`；若 `cur + 1 > limit` 返回 `0`（不自增）；否则 `INCR` + 首次 `EXPIRE`，返回 `1`。

2. **并发 Lease (`luaAcquireConcurrency` / `luaReleaseConcurrency`)**：
   - `KEYS[1]` = `aigw:conc:{policy}:{scopeKey}`（Redis ZSET：`member = lease_token`，`score = expire_unix_ms`）
   - **Acquire**：`ZREMRANGEBYSCORE KEYS[1] -inf nowMs`（清理已过期崩溃节点遗留 lease）→ 若 `ZCARD KEYS[1] >= limit` 返回 `0` → `ZADD KEYS[1] (nowMs+ttlMs) token` → `PEXPIRE KEYS[1] (ttlMs*2)` → 返回 `1`。
   - **Release**：`ZREM KEYS[1] token`（**只删匹配自己唯一 `token` 的条目**，即使租约已过期被其他请求复用，也绝不会误删别人的 lease！）。

3. **TPM 预留 / 结算 / 释放 (`luaReserveTPM` / `luaSettleTPM` / `luaReleaseTPM`)**：
   - `KEYS[1]` = `aigw:tpm:{policy}:{scopeKey}:{minuteBucket}`
   - `KEYS[2]` = `aigw:tpm:res:{reservationID}`（Hash：`state`, `estimated`, `counter_key`）
   - **Reserve**：
     - 幂等保护：若 `HEXISTS KEYS[2] state` 已存在直接返回成功（防重复预扣）；
     - 校验 `cur + estimated > limit` → 返回 `0`；
     - 否则 `INCRBY KEYS[1] estimated` + `EXPIRE KEYS[1] 180`，写 `KEYS[2]` (`state=RESERVED`, `estimated=est`) + `EXPIRE KEYS[2] 3600`，返回 `1`。
   - **Settle**：
     - 读取 `state = HGET KEYS[2] state`；若 `state ~= 'RESERVED'` 直接返回 `0`（**严格幂等，重复 Finalize 不重复退差额**！）；
     - `est = tonumber(HGET KEYS[2] estimated)`；`delta = actual - est`；
     - 若 `delta ~= 0` 执行 `INCRBY KEYS[1] delta`（实际更低时 `delta < 0` 自动退回差额；若减到 `< 0` 钳制为 `0`）；
     - `HSET KEYS[2] state SETTLED actual actual`，返回 `1`。
   - **Release**：
     - 若 `state ~= 'RESERVED'` 返回 `0`（幂等）；
     - `DECRBY KEYS[1] est`（钳制 `>= 0`）；`HSET KEYS[2] state RELEASED`，返回 `1`。

4. **Quota 预留 / 结算 / 释放 / UNKNOWN (`luaReserveQuota` / `luaSettleQuota` / `luaReleaseQuota` / `luaMarkQuotaUnknown`)**：
   - `KEYS[1]` = `aigw:quota:{policy}:{scopeKey}:{periodKey}`
   - `KEYS[2]` = `aigw:quota:res:{reservationID}`（Hash：`state`, `estimated`, `actual`）
   - **Reserve**：
     - 幂等保护：若 `KEYS[2]` 已存在直接返回 `{1, softBreached}`；
     - 校验 `estimated <= maxReservation` 且 `cur + estimated <= hardLimit`；超限返回 `{0, 0}`；
     - 否则 `newVal = INCRBY KEYS[1] estimated`，`EXPIRE KEYS[1] ttlSec`（仅当 `TTL < 0` 时设置，保留周期到期时间），`HSET KEYS[2] state RESERVED estimated estimated`，`EXPIRE KEYS[2] 604800`；
     - 计算 `softBreached = (softLimit > 0 and newVal >= softLimit)`，返回 `{1, softBreached}`。
   - **Settle**：仅当 `state == 'RESERVED'` 时执行 `INCRBY KEYS[1] (actual - estimated)`（钳制 `>= 0`）并置 `state = 'SETTLED'`；重复调用为 no-op。
   - **Release**：仅当 `state == 'RESERVED'` 时执行 `DECRBY KEYS[1] estimated`（钳制 `>= 0`）并置 `state = 'RELEASED'`；重复调用为 no-op。
   - **MarkUnknown**：仅当 `state == 'RESERVED'` 时置 `state = 'UNKNOWN'`，**绝对不退回 `estimated` 额度**（等待后续控制面对账）！

#### 4. 故障策略与短超时（`pkg/policy/engine.go`）
- 每次 Redis 调用使用独立短超时 `opCtx, cancel := context.WithTimeout(ctx, timeout)`（`timeout` 取策略的 `OperationTimeout`，若未设则取 Bootstrap 的 `Redis.OperationTimeout`，默认 `50ms`）；
- 当 Redis 不可达、超时或返回错误时：
  1. 递增 `redis.policy_error_total.<operation>`（如 `qpm`/`tpm_reserve`/`concurrency_acquire`/`quota_reserve`）；
  2. 严格按策略必填字段 `FailureMode` 决策：
     - `FAIL_CLOSED` → 拒绝请求（返回 `503` 或 `429`，建议在文档和测试中固定为 `503` `policy_backend_unavailable` 或 `429`，见第 7 节）；
     - `FAIL_OPEN` → 放行请求，并递增 `aigw.policy_fail_open_total.<operation>` 降级指标；
- `BACKEND_LOCAL`：使用带 `sync.Mutex` 的内存实现支持与 Redis 完全相同的 QPM/TPM/Concurrency 语义（仅限单实例，代码注释严禁宣称为全局限流）。

---

### 切片 M3-D：Token 估算、Usage 提取与幂等 Finalize 状态机

#### 1. 请求前 Token 估算（`pkg/aigw/usage.go`）
扩展 `ParseChatCompletionsBody`（或新增 `EstimateRequestTokens`）：
- 从请求 JSON 提取 `max_tokens` / `max_completion_tokens`（若均未指定，使用安全默认上限如 `defaultMaxCompletionTokens = 1024`）以及 prompt 内容字节数（`messages` 字段的原始 UTF-8 字节长度，无需把 prompt 正文保存到 `AIRequestContext` 或日志！）；
- 按 `RateLimitPolicy.Estimation` 计算 `estimatedTokens int64`：
  - `ESTIMATION_CHARS_DIV_4`：`promptEst = (len(messagesRaw) + 3) / 4`，`total = promptEst + maxCompletionTokens`；
  - `ESTIMATION_MAX_TOKENS_ONLY`：`total = maxCompletionTokens`；
  - `ESTIMATION_PROVIDER_TOKENIZER`：v1 未实现，可返回显式错误或在校验/估算时明确按 `CHARS_DIV_4` 降级并标注（推荐：与 `config.proto` 一致，M3 若未实现 tokenizer，明确降级到 `CHARS_DIV_4` 或在 decode 阶段拒绝，文档中写死即可）。
- 当 `QuotaPolicy.Unit == UNIT_TOKENS` 时，预留量 = `min(estimatedTokens, quota.MaxReservation)`（若 `estimatedTokens > quota.MaxReservation`，直接以 `429` 拒绝请求或按 `MaxReservation` 上限校验——**按 `config.proto` 注释“单个请求最大可预留的量”，超过 `max_reservation` 应直接拒绝并返回 `429`！**）。
- 当 `QuotaPolicy.Unit == UNIT_MICROS` 时，因价格表权威在控制面（M4），M3 使用确定的整数预留估算（如 `min(estimatedTokens * defaultMicrosPerToken, quota.MaxReservation)`，且 `actual` 同理用 `int64` 计算，无任何 `float64`；并明确标注 `PricingVersion = "m3-local-estimate"` 供 M4 替换）。

#### 2. 上游响应 Usage 提取（`pkg/aigw/usage.go`）
解析 OpenAI 非流式响应体 JSON 中的 `"usage"` 块：
```json
{
  "usage": {
    "prompt_tokens": 12,
    "completion_tokens": 34,
    "total_tokens": 46
  }
}
```
- 解析成功且 `total_tokens > 0`（或 `prompt_tokens + completion_tokens > 0`）：`TokenUsageSource = UsageUpstream`。
- 响应 `2xx` 但缺少 `usage` 字段：按响应体字节数 `ceil(len(body)/4)` 估算 completion tokens，标记 `TokenUsageSource = UsageEstimated`。
- 非 `2xx` 且存在 `Billable == true` 的 attempt（例如请求发出后超时或连接 reset，或下游断开）：标记 `TokenUsageSource = UsageUnknown`。

#### 3. 幂等 Finalize 状态机（`pkg/filter/http/aigw/filter.go` + `pkg/aigw/context.go`）
严格遵守设计文档 §6.5 & §10.4：
- **唯一 `reservation_id`**：在 `DecodeData` 进入预留阶段时为当前下游请求生成唯一 `reservation_id`（例如 `res-<unixNano>-<seq>`），**所有 fallback attempt 共享同一个 `reservation_id`，绝不在 fallback 时二次预扣**。
- **`Finalize` 入口与幂等保证**：
  - 在 `AIRequestContext` 或 filter 上挂载 `finalizeOnce sync.Once`；
  - `EncodeHeaders` 中解析上游响应 `usage` 后调用 `f.finalize(ctx)`；
  - `OnDestroy` 中再次调用 `f.finalize(ctx)` 兜底（覆盖 panic、本地拒绝、未进 `EncodeHeaders`、客户端断开等所有路径）；
  - 若 `DecodeData` 尚未做任何预留或 lease（例如 401/403 在鉴权阶段就被拦下），`finalize` 必须是安全的 no-op。
- **`Finalize` 分支决策表**：

| 请求终态 | Concurrency Lease | TPM 预留 | Quota 预留 | FinalizeState |
|---|---|---|---|---|
| 确定未调用上游（本地 400/401/403/429，或所有 attempt 在拨号/发包前失败且无 `Billable` attempt） | `ReleaseConcurrency`（校验 token） | `ReleaseTPM`（全额退还） | `ReleaseQuota`（全额解冻） | `RELEASED` |
| 上游返回 `2xx` 且拿到真实/估算 usage | `ReleaseConcurrency` | `SettleTPM(actualTotalTokens)`（多退少补） | `SettleQuota(actualAmount)`（多退少补） | `SETTLED` |
| 上游返回确定非计费错误（如所有 attempt 均为 `429`/`400`/`503` 且 `Billable == false`） | `ReleaseConcurrency` | `ReleaseTPM` | `ReleaseQuota` | `RELEASED` |
| 结果不确定（上游超时、连接 reset、客户端中途断开，且存在 `Billable == true` 的 attempt） | `ReleaseConcurrency` | 不退差额（保持预留或记录 unknown） | **`MarkQuotaUnknown`（保留预留，严禁自动全额解冻！）** | `UNKNOWN` |

> **关键细节**：`Finalize` 里释放并发和结算 Redis 时，必须使用独立的短超时 `context.Background()`（如 `200ms`），**不要复用已经被客户端取消的 `ctx.RequestContext()`**，否则客户端断开时会导致释放 lease 和 `MarkQuotaUnknown` 直接因为 `context.Canceled` 而失败！

---

### 切片 M3-E：Filter 完整编排、`GatewayRuntime` 与多副本 E2E 测试

#### 1. `go_voy.filters.http.aigw` 完整请求链路
1. **`DecodeHeaders`**：
   - 获取路由快照（warming → 503，无匹配 → 404，非 AI 路由 → 透传）；
   - 抓取一次不可变 `snap := f.deps.Snapshots.Get()` 固定给本次请求（整个生命周期绝不切换版本）；
   - 若启用 VirtualKey 鉴权（`len(snap.VirtualKeys) > 0` 或配置开启）：
     - 执行 VirtualKey 提取与 HMAC-SHA256 校验（失败 → 401 + `WWW-Authenticate: Bearer`，打 `aigw.auth_failure_total.<reason>`）；
     - 执行 `allowed_routes` 检查（失败 → 403，打 `aigw.auth_failure_total.route_forbidden`）；
   - 若 `endStream == true`（无 body）→ 400。
2. **`DecodeData(endStream=true)`**：
   - 解析 JSON body 提取 `model`、`stream` 与估算用字段（非法 JSON → 400，`stream:true` → 400）；
   - 若已鉴权：执行 `allowed_models` 检查（失败 → 403，打 `aigw.auth_failure_total.model_forbidden`）；
   - 收集生效策略（`VirtualKey` 绑定的策略 + `AiRouteConfig` 绑定的策略，去重后按序执行）：
     1. QPM 检查（超限 → `429` + `Retry-After` 头，打 `aigw.rate_limited_total.<scope>`）；
     2. 并发 Lease 获取（超限 → `429`，打 `aigw.rate_limited_total.<scope>`；**注意：若后面步骤失败，必须通过 `finalize` 立即释放已获取的所有 lease！**）；
     3. 生成唯一 `reservation_id`，按估算量执行 TPM 预留（超限 → `429` + `Retry-After`，并立即释放前面获取的并发 lease）；
     4. 执行 Quota 预留（超限 → `429`，打 `aigw.quota_rejected_total`，并立即释放前面获取的 TPM 预留与并发 lease；命中 `soft_limit` 时打 `aigw.quota_soft_limit_total` 并继续放行）；
   - 构建 `AttemptPlan`，挂载完整 `AIRequestContext`（含 `Identity`、`ReservationID`、`ConcurrencyLeases`、`TPMReservations`、`QuotaReservations`）交由 `router` 转发。
3. **`EncodeHeaders` & `OnDestroy`**：
   - `EncodeHeaders` 中提取上游响应 `usage` 并触发 `finalize(ctx)`；
   - `OnDestroy` 再次调用幂等 `finalize(ctx)` 并递减 `aigw.active_requests`。

#### 2. `pkg/server/runtime.go` & `server.go`
- `GatewayRuntime` 增加 `Policy policy.Engine`；
- `server.New` 若 `cfg.AIGateway != nil && cfg.AIGateway.PolicyStore != nil && cfg.AIGateway.PolicyStore.Redis != nil`，从环境变量读取 `UsernameEnv`/`PasswordEnv`（不落日志）并创建 Redis-backed `policy.Engine`；否则创建仅支持 `BACKEND_LOCAL` 的默认 `policy.Engine`（保持静态/M1/M2 启动无需 Redis）；
- `server.Shutdown` 在 `listeners.Drain` 完成后调用 `s.runtime.Close()` 关闭 Redis 客户端连接池。

#### 3. M3 必备指标（对照设计文档 §12.1）
- `aigw.auth_failure_total.<reason>`（`invalid_key`/`invalid_signature`/`key_disabled`/`member_disabled`/`route_forbidden`/`model_forbidden`）
- `aigw.rate_limited_total.<scope>`（`key`/`member`/`team`/`model`/`provider`）
- `aigw.quota_rejected_total`、`aigw.quota_soft_limit_total`
- `redis.policy_error_total.<operation>`
- `aigw.policy_fail_open_total.<operation>`

---

## 5. 不可违反的工程与安全不变量（Review 红线）

1. **绝不泄露密钥与校验器**：`VirtualKey` 明文、`verifier.digest`、SDS HMAC key、Redis 密码严禁出现在任何日志、错误、Admin 接口、`/config_dump`、`/xds` 或 metrics 中。
2. **权限默认 Fail-Closed**：`allowed_models` 或 `allowed_routes` 为空表示全部拒绝，绝不能把空列表解释成“不限制”。
3. **无 Float 记账**：`pkg/policy` 和 `pkg/aigw` 中所有 token/quota/micros 预留与结算字段必须为 `int64` / `uint64`，禁止 `float64`。
4. **单请求单预留，Fallback 不重复预扣**：无论经过多少次 credential failover 或 provider fallback，只创建一个 `reservation_id`；`Finalize` 重复调用（如 `EncodeHeaders` + `OnDestroy`）只能生效一次。
5. **`UNKNOWN` 禁止自动解冻**：请求超时、上游 reset 或客户端中途断开且可能已被上游执行时，Quota 状态必须转为 `UNKNOWN` 并保留预留，严禁调用 `ReleaseQuota`。
6. **Finalize 独立 Context**：释放并发 Lease 和结算/标记 Unknown 时必须使用独立短超时 `context.Background()`，不能使用已被下游取消的 `reqCtx`。
7. **并发 Lease 释放校验 Token**：Redis 释放 Lua 脚本必须校验 `token` 一致，防止旧请求误删其他请求新获得的 Lease。
8. **既有测试零回归**：M0/M1/M2 的全部 13 个测试包（不含 Redis/VirtualKey 的静态路由、ADS 路由、M2 AI 转发）必须保持 100% 通过。

---

## 6. M3 测试矩阵与验收门禁

必须全部覆盖以下测试场景（逐条对应设计文档 §11 M3 的 5 条验收标准）：

| # | 测试文件与建议用例名 | 核心断言 | 对应 M3 验收 |
|---|---|---|---|
| 1 | `pkg/aigw/auth_test.go`：`TestVirtualKeyAuthAndPermissions` | 合法 `<key_id>.<secret>` 验通；篡改密文/跨 key 挪用/禁用 key → 401；禁用 member → 403；空 `allowed_routes`/`allowed_models` 默认 403；`*` 与精确匹配放行 | 鉴权与权限控制 |
| 2 | `pkg/xds/coordinator/coordinator_test.go`：`TestM3ResourcesWarmingAndImmediateDisable` | 缺 HMAC secret/TeamMember/Policy 时 warming；到齐后发布；将 VirtualKey 或 TeamMember 改为 `DISABLED` 后立刻切新快照，旧快照不阻塞 | 禁用 key/团队立即生效 |
| 3 | `pkg/policy/redis_test.go`：`TestRedisQPMTPMConcurrencyAndQuotaAtomicity` | 基于 `miniredis` 验证 QPM 窗口、Concurrency TTL 过期回收与唯一 token 释放（伪造/过期 token 释放不误删他人 lease）、TPM 预留+低 usage 退差额+重复 Settle 幂等、Quota 时区边界与 `SETTLED`/`RELEASED`/`UNKNOWN` | TPM 退差额 + 幂等 + 状态机 |
| 4 | `pkg/policy/redis_test.go`：`TestRedisFailureModeOpenAndClosed` | 关闭 `miniredis` 模拟断连/超时：`FAIL_CLOSED` 严格拒绝、`FAIL_OPEN` 放行并递增 `redis.policy_error_total` 与 `aigw.policy_fail_open_total` | Redis 故障策略 |
| 5 | `pkg/server/aigw_m3_e2e_test.go`：`TestM3MultiReplicaConcurrencyAndQuota` | 启动 **2 个 `server.Server` 副本共享同一个 `miniredis`**：<br>① 并发发送 20 个慢请求，策略 `concurrency=3`，断言任一时刻后端观测到的最大并发数 **严格 ≤ 3**，请求结束后 lease 全部归零；<br>② 禁用 key/team 推送后新请求立刻被 401/403 拒绝；<br>③ 触发 429 fallback（2 次上游 attempt）只预扣 1 次，且返回低 usage 时 TPM/Quota 退回差额，重复 finalize 不二次退款；<br>④ 客户端中途断开或超时时，并发 lease 被释放且 Quota 进入 `UNKNOWN`（不退回预留）；<br>⑤ 关闭 `miniredis` 后，`FAIL_CLOSED` 拒绝、`FAIL_OPEN` 放行并打指标 | 完整覆盖 M3 全部 5 条验收标准 |

### 完成门禁命令（交付前必须全部退出码为 0）

```powershell
go build ./...
go vet ./...
buf lint
go test -count=1 ./...
```
（若在开启 CGO 或 Linux CI 环境中，**必须额外通过** `go test -race -count=1 ./...`。）

---

## 7. M3 涉及的决策默认值（避免实现者自行猜测）

对照 [`docs/AIGW_M0_DECISIONS.md`](AIGW_M0_DECISIONS.md) §13，以下与 M3 相关的行为在本阶段按如下规则执行：

1. **VirtualKey 格式与校验（§13 #1）**：按 `config.proto` 已冻结格式 `<key_id>.<secret>` + `HMAC-SHA256(sds_hmac_key, raw_token)`；轮换时推送同名新版本 SDS HMAC key 或新 `VirtualKeyConfig.verifier.version`（`secret.Store` 原子替换）。
2. **何时强制要求 VirtualKey（向后兼容 M2）**：若当前 `RuntimeSnapshot` 含有 `VirtualKeys`（或 `istio.ads.required_types` 包含 `VIRTUAL_KEY`），AI 路由**强制要求**合法 VirtualKey；若均未配置（例如纯 M2 测试场景），跳过 VirtualKey 鉴权以保持 M2 测试向后兼容。
3. **TPM 请求前估算（§13 #2）**：实现 `ESTIMATION_CHARS_DIV_4`（`ceil(messages_bytes/4) + max_tokens`）与 `ESTIMATION_MAX_TOKENS_ONLY`；请求未传 `max_tokens` 时采用可配置安全默认值（如 `1024`）。
4. **Redis 故障返回码（§13 #5）**：`FailureMode` 严格按策略必填字段执行，不做隐式兜底；`FAIL_CLOSED` 在后端故障时返回 `503` OpenAI JSON 错误（`code: "policy_backend_unavailable"`），与正常限流 `429` 区分便于排障。
5. **异常/断开结算（§13 #6）**：
   - 未向任何上游发起请求（或仅连接失败尚未发包）→ `RELEASED`（释放 TPM 与 Quota 预留）；
   - 请求已发出后超时、reset 或客户端中途断开 → 释放并发 Lease，Quota 标记为 `UNKNOWN` **绝不自动解冻**，TPM 保持预留不退差额。
6. **时区与跨周期归属（§13 #7）**：按 `ReserveQuota` 创建时刻在策略 IANA 时区下的日期/月份归属周期；金额/token 全程 `int64`。

---

## 8. 示例 Bootstrap 配置（M3 目标形态）

可在实现 `M3-E` 时新增 `configs/aigw-m3-bootstrap.yaml` 并纳入 `TestLoadExampleConfigs`：

```yaml
node:
  id: govoy-aigw-01
  cluster: ai-gateway-dev

admin:
  address: 127.0.0.1:9901

istio:
  ads:
    address: 127.0.0.1:18010
    insecure: true # 生产替换为 tls: { ca_file, cert_file, key_file }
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
