# M2 实施指导文档：SDS、HTTPS 与 AI 基本转发

> 状态：可执行实施指南（面向负责落地 M2 的 Agent）  
> 日期：2026-12-12  
> 上游设计：[`docs/ISTIO_AI_GATEWAY_DESIGN.md`](ISTIO_AI_GATEWAY_DESIGN.md)（§4、§5.3–5.6、§6.1–6.3、§10、§11 M2、§12）  
> 协议契约：[`api/aigw/v1/config.proto`](../api/aigw/v1/config.proto)、[`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go)  
> 前置基线：M0（协议冻结、校验器、P0 正确性修复含下游取消传播）与 M1（SotW ADS Client、CDS/RDS 解码、Coordinator warming/last-known-good、RouteProvider 原子替换、Cluster 安全退休）均已落地并通过全部测试。

---

## 0. 给执行 Agent 的核心指令

在开始写代码前，先遵守以下四条总原则：

1. **严守范围，不越界做 M3/M4/M5**：M2 只做 **SDS + 上游 HTTPS/mTLS + ProviderPool/FallbackPolicy + 模型路由 + 非流式 `/v1/chat/completions`**。不要顺手实现 VirtualKey 鉴权、TeamMember、Redis 限流/配额、Usage/Billing 上报、SSE 流式转发。
2. **先读现有代码，再按切片提交**：严格按第 4 节的 5 个切片（`M2-A` → `M2-E`）分步落地，每个切片独立可编译、测试全绿，不破坏任何既有静态 Cluster/Router 和 M1 ADS 测试。
3. **复用既有校验器与测试基础设施**：AI 配置消息校验直接复用 [`api/aigw/v1/validate.go`](../api/aigw/v1/validate.go) 中的 `ValidateResource` / `ValidateProviderPool` / `ValidateFallbackPolicy` / `ValidateProviderClusterConfig` / `ValidateAiRouteConfig`；ADS 集成测试直接复用 [`pkg/xds/ads/fake/server.go`](../pkg/xds/ads/fake/server.go)。
4. **安全与正确性红线不可妥协**：真实厂商 API key 与 TLS 私钥绝不能出现在日志、NACK `error_detail`、metrics label、`/config_dump`、`/xds`、CDS metadata 或 RDS header 中；绝不把下游 `Authorization` 原样透传给上游厂商。

---

## 1. 范围与非目标

| M2 要做 | M2 不做（明确延期） |
|---|---|
| `SecretStore`：支持 SDS `GenericSecret`、`TlsCertificate`、`ValidationContext`，按需动态订阅与无重启轮换 | `TeamMemberConfig` / `VirtualKeyConfig` / VirtualKey 鉴权（M3） |
| 上游 HTTPS、SNI、自定义 CA、mTLS 客户端证书、TLS 代际连接淘汰、HTTPS 健康检查 | `RateLimitPolicy` / `QuotaPolicy` / Redis 限流与预留（M3） |
| CDS `Cluster.metadata.filter_metadata["go_voy.aigw"]`（`ProviderClusterConfig`）与 `transport_socket` 解码 | `UsageReport` / `BillingEvent` / Outbox / Reporter（M4） |
| RDS `Route.typed_per_filter_config["go_voy.filters.http.aigw"]`（`AiRouteConfig`）解码 | SSE / `stream:true` 真流式转发（M5；M2 必须显式 400 拒绝） |
| ADS 接入 `ProviderPool`、`FallbackPolicy` 与动态 `SDS` 订阅；Coordinator 跨资源依赖图与 warming | EDS / LDS / Delta xDS / CRD / Anthropic & Responses Adapter（后续） |
| `pkg/aigw`：不可变 `RuntimeSnapshot`、模型提取/映射、双层选择（Pool→Cluster→Host）、429 冷却、Attempt Planner、OpenAI 非流式 Adapter | 价格计算与计费账本（控制面 / M4） |
| `go_voy.filters.http.aigw` Filter、`GatewayRuntime` 与 `pkg/server` / `pkg/istio` 接线 | 控制面独立进程 `cmd/aigw-control-plane`（可仅用 fake ADS + `go-control-plane` 测试覆盖） |

---

## 2. 当前代码基线（可直接复用的能力）

开始前请确认以下既有模块及其职责，不要重复实现：

| 模块 | 现有能力 | M2 改造点 |
|---|---|---|
| [`api/aigw/v1/`](../api/aigw/v1/) | 已生成 6 类根资源与 2 个扩展载荷的 `.pb.go`，并含完整语义校验函数 [`validate.go`](../api/aigw/v1/validate.go) | 直接 import 使用，无需修改 proto |
| [`pkg/xds/xds.go`](../pkg/xds/xds.go) | 已定义 `ClusterType`、`RouteType`、`SecretType` | 新增 `ProviderPoolType`、`FallbackPolicyType` 常量（与 `config.proto` 一致） |
| [`pkg/xds/ads/client.go`](../pkg/xds/ads/client.go) | 已有 SotW ADS Client、ACK/NACK、`SetResourceNames(typeURL, names)`、`SetWarming`、`Ready()` | **无需改协议层**，直接通过 `Subs`、`Factory` 和 `SetResourceNames(xds.SecretType, ...)` 驱动 SDS/AI 资源 |
| [`pkg/xds/decode/envoy.go`](../pkg/xds/decode/envoy.go) | 已实现 CDS/RDS 基础解码 | 扩展 CDS 解码（`transport_socket` TLS + `ProviderClusterConfig`）与 RDS 解码（`AiRouteConfig`）；新增 `sds.go` 与 `aigw.go` |
| [`pkg/xds/coordinator/coordinator.go`](../pkg/xds/coordinator/coordinator.go) | 已实现 CDS/RDS staging、warming 回调、`last-known-good` | 扩展为支持 SDS、`ProviderPool`、`FallbackPolicy`、动态 SDS 订阅回调与 `aigw.RuntimeSnapshot` 原子发布 |
| [`pkg/upstream/host.go`](../pkg/upstream/host.go) | 已修复 `connPool` 槽位计数、支持 `ctx` 取消唤醒 | 为 `PoolConfig`/`connPool` 增加 TLS/SNI/mTLS、`tlsGeneration` 淘汰、响应体上限 `MaxResponseBytes` |
| [`pkg/upstream/cluster.go`](../pkg/upstream/cluster.go) | 已实现 `Cluster`、`BeginUse()`、`ActiveRequests()` | 保留域名原始 `Authority`/`Host`（不因 DNS 解析丢失）、接入 `SecretStore` TLS 解析、健康检查支持 HTTPS/TLS |
| [`pkg/http/filter.go`](../pkg/http/filter.go) | 已支持 `StreamContext.Context` 与 `RequestContext()` | 增加结构化 JSON 响应方法（支持自定义状态码、Header、`Content-Type: application/json`） |
| [`pkg/router/router.go`](../pkg/router/router.go) | 已支持 `ProviderHandle` 原子替换、下游取消传播 | 保持普通静态/动态路由行为不变；扩展支持从 `AIRequestContext` 执行 Attempt Plan（或由可插拔 executor/planner 驱动） |
| [`pkg/server/server.go`](../pkg/server/server.go) | 已接线 `istio.Module`、`/ready`、`/xds`、`/config_dump` 脱敏 | 引入跨 Listener 共享的 `GatewayRuntime`，注册 `go_voy.filters.http.aigw` Filter |

---

## 3. 目标目录与依赖方向

```text
api/aigw/v1/                    已有：proto + pb.go + validate.go
pkg/secret/                     新增（M2-A）：SecretStore、GenericSecret、TLSCertificate、ValidationContext、脱敏类型
pkg/xds/
  xds.go                        补充 ProviderPoolType、FallbackPolicyType 常量
  decode/
    envoy.go                    扩展：CDS TLS + ProviderClusterConfig；RDS AiRouteConfig
    sds.go                      新增（M2-A）：envoy Secret proto -> pkg/secret DTO
    aigw.go                     新增（M2-C）：ProviderPool / FallbackPolicy / 扩展载荷解码
  coordinator/
    coordinator.go              扩展（M2-C）：SDS/CDS/RDS/ProviderPool/FallbackPolicy 依赖图、动态 SDS 订阅、原子发布
pkg/upstream/
  host.go                       扩展（M2-B）：TLS 拨号、SNI、代际连接淘汰、MaxResponseBytes
  cluster.go                    扩展（M2-B）：保留 Authority/SNI、传入 TLSConfigResolver
  cluster_manager.go            扩展（M2-B）：向 Cluster 注入 SecretStore/TLSResolver
  health_check.go               扩展（M2-B）：HTTPS/TLS 健康检查
pkg/aigw/                       新增（M2-C/D）：AI 领域纯逻辑，不含 proto/YAML 传输细节
  config.go                     ProviderClusterConfig、AiRouteConfig、ProviderPool、FallbackPolicy 内部 DTO
  snapshot.go                   不可变 RuntimeSnapshot + SnapshotStore (atomic.Pointer)
  context.go                    强类型 AIRequestContext 与 AttemptRecord（挂在 StreamContext.Metadata 固定 key）
  cooldown.go                   按 CooldownScope（默认 provider+credential）的并发安全冷却表
  provider.go                   ProviderPool 目标选择（WRR / Weighted Random、模型匹配、冷却跳过）
  fallback.go                   Attempt Planner（primary + credential failover + provider fallback + 总预算）
  adapter.go                    ProviderAdapter 接口 + OpenAI /v1/chat/completions 非流式实现
pkg/filter/http/aigw/           新增（M2-E）：AI HTTP Filter 与 Factory
  filter.go                     JSON body 解析、stream:true 拦截、模型路由、构建 AttemptPlan、写 OpenAI 错误响应
  factory.go                    注入 SnapshotStore、SecretStore、Cooldown、Metrics
pkg/router/
  router.go                     扩展（M2-D）：保留静态路由路径不变；支持 AI Attempt Plan 执行与结果回填
pkg/istio/
  module.go                     扩展（M2-C/E）：注册 SDS/ProviderPool/FallbackPolicy 订阅、required_types 支持
pkg/server/
  runtime.go                    新增（M2-E）：跨 Listener/HCM 共享的 GatewayRuntime
  server.go                     扩展（M2-E）：组装 GatewayRuntime、注册 go_voy.filters.http.aigw
```

### 依赖方向铁律（严禁循环或跨层污染）

```text
api/aigw/v1  &  pkg/config  &  pkg/secret
                     ↓
          pkg/xds/decode  &  pkg/aigw  &  pkg/upstream
                     ↓
     pkg/xds/coordinator  &  pkg/router  &  pkg/filter/http/aigw
                     ↓
                pkg/istio
                     ↓
                pkg/server
```

- `pkg/router` **不得** import `pkg/istio`、`pkg/controlplane`、`pkg/report` 或 `pkg/xds/*`。
- `pkg/aigw` **不得** import `pkg/hcm`、`pkg/server` 或 `pkg/xds/*`（只放领域类型与逻辑）。
- `pkg/secret` **不得** import `pkg/xds/*`、`pkg/upstream`、`pkg/router`、`pkg/aigw`（最底层值对象与只读存储）。
- `pkg/xds/ads` 保持零业务依赖，**不得** import `pkg/aigw`、`pkg/secret`、`pkg/upstream`、`pkg/router`。

---

## 4. 分步实施切片（强烈建议按顺序落地并逐片验证）

### 切片 M2-A：SDS 解码、`SecretStore` 与密钥脱敏边界

#### 1. 新建 `pkg/secret`
设计不可变只读存储，支持三类 SDS 载荷：
- `KindGeneric`：`[]byte`（厂商 API key 裸字节，按 `config.proto` 约定不做 JSON 解包）
- `KindTLSCertificate`：`CertPEM []byte`、`KeyPEM []byte`（并预编译 `tls.Certificate`，编译失败直接在 Apply 阶段返回 error 触发 NACK）
- `KindValidationContext`：`TrustedCAPEM []byte`（并预编译 `*x509.CertPool`，PEM 非法直接 NACK）

**核心接口建议**：
```go
package secret

type Kind int

const (
    KindGeneric Kind = iota + 1
    KindTLSCertificate
    KindValidationContext
)

type Entry struct {
    Name       string
    Kind       Kind
    Version    string          // ADS response version_info
    Generation uint64          // 每次内容变更单调递增，用于驱动 TLS 连接代际淘汰
    Generic    []byte          // KindGeneric；调用方读取必须返回副本，禁止外泄引用
    Cert       tls.Certificate // KindTLSCertificate
    RootCAs    *x509.CertPool  // KindValidationContext
}

// String / MarshalJSON 必须永远脱敏，防止意外打印到日志或 /config_dump。
func (e Entry) String() string { return fmt.Sprintf("secret(%s, kind=%v, gen=%d, [REDACTED])", e.Name, e.Kind, e.Generation) }

type Store struct { /* sync.RWMutex + map[string]*Entry + atomic.Uint64 gen */ }

func NewStore() *Store
func (s *Store) Sync(version string, entries []Entry) error
func (s *Store) GetGeneric(name string) ([]byte, uint64, bool) // 返回独立拷贝 + generation
func (s *Store) GetTLSCertificate(name string) (tls.Certificate, uint64, bool)
func (s *Store) GetValidationContext(name string) (*x509.CertPool, uint64, bool)
func (s *Store) Has(name string, kind Kind) bool
func (s *Store) SnapshotRedacted() []RedactedEntry // 仅含 Name/Kind/Version/Generation，绝不含载荷
```

**关键语义**：
- `Sync` 对比同 `Name` 的原始字节哈希（如 SHA-256）：内容未变时保留原 `Generation`，避免无意义的 TLS 连接重建；内容变更时递增 `Generation`。
- `Sync` 采用全量原子替换（SotW）；但对于正在被已构建 attempt 使用的 secret，因为 `GetGeneric` 返回的是字节拷贝、`tls.Certificate` 是值拷贝，所以不会发生读写竞争或中途篡改。
- **空字节校验**：`GenericSecret` 载荷为空、`TlsCertificate` 缺 cert 或 key、`ValidationContext` 缺有效 PEM CA 时，返回 error → 触发 ADS NACK，保留旧 `Store`。

#### 2. 新建 `pkg/xds/decode/sds.go`
解码 `envoy.extensions.transport_sockets.tls.v3.Secret`：
- 校验 `Secret.Name != ""`；
- 仅支持 `DataSource_InlineBytes` 与 `DataSource_InlineString`（明确拒绝 `Filename` 防止控制面通过 SDS 路径任意读宿主机文件！这是一条重要安全边界）；
- 映射为 `secret.Entry` 并预解析 `tls.X509KeyPair` / `x509.NewCertPool().AppendCertsFromPEM`。

#### 3. 测试要求（M2-A）
- `pkg/secret/store_test.go`：并发读写、同名轮换 generation 递增、同内容幂等不递增、脱敏 `String()`/`json.Marshal()` 不含真实密钥字节。
- `pkg/xds/decode/sds_test.go`：三类合法 Secret 解码；空载荷、非法 PEM、`Filename` 数据源、缺私钥等非法用例均返回 error。

---

### 切片 M2-B：上游 HTTPS / TLS / SNI / mTLS 与连接池代际淘汰

#### 1. 扩展 `pkg/config/config.go`（与 CDS DTO 对齐）
为 `config.Cluster` 增加上游 TLS 与 AI 扩展字段（均保持零值兼容现有静态 YAML 配置）：
```go
type UpstreamTLSConfig struct {
    Enabled                  bool   `yaml:"enabled"`
    SNI                      string `yaml:"sni"`
    CAFile                   string `yaml:"ca_file"`                    // 静态配置可选
    CertFile                 string `yaml:"cert_file"`                  // 静态配置可选
    KeyFile                  string `yaml:"key_file"`                   // 静态配置可选
    ValidationContextSecret  string `yaml:"validation_context_secret"`  // SDS ValidationContext 名
    ClientCertificateSecret  string `yaml:"client_certificate_secret"`  // SDS TlsCertificate 名
    UseSystemRoots           bool   `yaml:"use_system_roots"`           // 无自定义 CA 时使用系统根证书（默认 true）
}

type ProviderClusterMeta struct {
    Provider          string `yaml:"provider"`
    BaseURL           string `yaml:"base_url"`
    APIStyle          string `yaml:"api_style"`
    SupportsStreaming bool   `yaml:"supports_streaming"`
}
```
在 `config.Cluster` 上新增：
- `TLS *UpstreamTLSConfig`
- `MaxResponseBytes int`（默认如 `16 * 1024 * 1024` = 16 MiB，防止上游异常超大响应 OOM）
- `Provider *ProviderClusterMeta`（仅 AI Cluster 存在）

同时在 `Bootstrap.Redacted()` 中确保新增静态 TLS `KeyFile` 同样脱敏。

#### 2. 扩展 `pkg/xds/decode/envoy.go` 的 CDS 解码
- **解析 `Cluster.TransportSocket`**：
  - 支持标准名称 `envoy.transport_sockets.tls`，解包 `tlsv3.UpstreamTlsContext`；
  - 提取 `Sni`；
  - 若存在 `CommonTlsContext.TlsCertificateSdsSecretConfigs`，提取 `Name` 到 `ClientCertificateSecret`（仅支持 1 个，多了报错）；
  - 若存在 `CommonTlsContext.ValidationContextSdsSecretConfig` 或 `CombinedValidationContext.ValidationContextSdsSecretConfig`，提取 `Name` 到 `ValidationContextSecret`；
  - 若 `ValidationContext` 未指定，默认 `UseSystemRoots = true`（连接公网 HTTPS 厂商时使用系统根证书）；
  - 不支持的 `TransportSocket` 名称或非法 TLS 配置返回 error（NACK）。
- **解析 `Cluster.Metadata.FilterMetadata["go_voy.aigw"]`**：
  - 将 `structpb.Struct`（经 `protojson` 或字段映射）解为 `*aigwv1.ProviderClusterConfig`，调用 `aigwv1.ValidateProviderClusterConfig` 校验；
  - 若 `ProviderClusterConfig` 存在且 `base_url` 为 `https://host[:port]`：
    - 若 CDS 未显式设置 `TLS`，自动启用默认 `TLS{Enabled: true, UseSystemRoots: true, SNI: parsedBaseURL.Hostname()}`；
    - 若 CDS 已设置 `TLS` 但 `SNI == ""`，自动以 `parsedBaseURL.Hostname()` 填充 `SNI`。

#### 3. 改造 `pkg/upstream/cluster.go`、`host.go`、`health_check.go`、`cluster_manager.go`
- **分离 Dial Address 与 Original Hostname / Authority（§2 缺口）**：
  - `Host` 新增字段：`OriginalHost string`（解析前域名或 IP）、`Port uint32`、`Authority string`（`host` 或非默认端口 `host:port`）。
  - `resolveEndpoint` 返回 `[]resolvedAddr{dialAddr, originalHost, port}`，不再丢弃原始域名。
- **TLS 拨号与代际淘汰（`pkg/upstream/host.go`）**：
  - 定义 `TLSConfigProvider func() (*tls.Config, uint64, error)` 挂在 `PoolConfig` 上（由 `Cluster` 根据 `cfg.TLS` + `SecretStore` 构造）。
  - `pooledConn` 新增 `tlsGen uint64` 字段。
  - `acquire` 复用 idle 连接前，若 `p.cfg.TLSProvider != nil`，检查当前最新 `tlsGen`：若 `pc.tlsGen != curGen`，**视为过期并关闭该 idle 连接**，继续循环重新拨号，确保 TLS 证书/CA 轮换后旧 idle 连接不会无限沿用。
  - `dial` 建完 TCP 连接后，若 `p.cfg.TLSProvider != nil`：
    - 获取 `tlsCfg, gen, err`（克隆一份并确保 `MinVersion >= tls.VersionTLS12`，若 `ServerName == ""` 用 `host.OriginalHost`）；
    - 使用 `tls.Client(tcpConn, tlsCfg)` + `HandshakeContext(ctx)`（必须在 `ctx` 取消/超时时可中止握手！）；
    - 握手失败关闭 `tcpConn`、计 `onConnectError`、释放 `p.open`。
  - `roundTrip` 读取响应 body 时使用 `io.LimitReader(resp.Body, maxBytes+1)`，超过 `MaxResponseBytes` 时标记连接不可复用并返回明确错误。
- **健康检查支持 HTTPS/TLS（`pkg/upstream/health_check.go`）**：
  - 若 `cluster.cfg.TLS != nil && cluster.cfg.TLS.Enabled`，HTTP 健康检查使用 `https://` 且使用同一 `TLSProvider` + `SNI` + `Host`（连接池/自定义 `http.Transport` 拨 `host.Address` 但校验证书的 `ServerName` 为 `SNI`/`OriginalHost`）。
  - **注意**：仅在 Cluster 显式配置了 `HealthChecks` 时才启动主动健康检查，绝不对 AI 推理集群自动开启默认健康检查。
- **`ClusterManager` 注入 `SecretStore`**：
  - `upstream.Manager` 增加 `SetSecretStore(s *secret.Store)`（可选，静态无 TLS 测试传 `nil` 即可，保证零破坏）。

#### 4. 测试要求（M2-B）
- `pkg/upstream/tls_test.go`：
  - 自签名 CA + HTTPS `httptest.NewTLSServer`：CA 匹配成功、CA 不匹配失败、SNI 校验正确（即使 `dialAddress` 是 `127.0.0.1:port` 且 `SNI` 是 `api.openai.test`）；
  - 双向 mTLS：客户端证书来自 `secret.Store` 的 `KindTLSCertificate`，服务端开启 `RequireAndVerifyClientCert` 验通；
  - **TLS 轮换代际淘汰**：轮换服务端+客户端证书并更新 `secret.Store` 后，已有 idle 连接被丢弃并重新握手，新请求无重启成功；
  - `MaxResponseBytes` 超限保护；
  - 静态明文 HTTP 既有测试全部保持通过。

---

### 切片 M2-C：AI 自定义资源解码、`RuntimeSnapshot` 与 Coordinator 依赖图

#### 1. 扩展 `pkg/xds/xds.go`
新增 M2 两个根资源 TypeURL 常量（与 `config.proto` 字面量完全一致）：
```go
const (
    ProviderPoolType   TypeURL = "type.googleapis.com/govoy.aigw.v1.ProviderPool"
    FallbackPolicyType TypeURL = "type.googleapis.com/govoy.aigw.v1.FallbackPolicy"
)
```

#### 2. 扩展 RDS 解码（`pkg/xds/decode/envoy.go`）与新建 `pkg/xds/decode/aigw.go`
- **RDS `AiRouteConfig`**：
  - 在 `decodeRoute` 中检查 `r.GetTypedPerFilterConfig()["go_voy.filters.http.aigw"]`；
  - 若存在：解包为 `*aigwv1.AiRouteConfig`，调用 `aigwv1.ValidateAiRouteConfig` 校验，并转换为内部 DTO（挂在 `config.RouteAction.AI *config.AIRouteConfig`）；
  - **关键边界**：若某条 Route 配置了 `AiRouteConfig`，标准的 `RouteAction.Cluster` 可以为空（因为目标由 `ProviderPool` + `ModelRoutes` 动态决定）！普通非 AI 路由仍要求 `RouteAction.Cluster != ""`！请务必在 `decodeRouteAction`、`server.validateRouteClusters` 和 `coordinator.missingClusters` 中妥善处理这一区别。
- **`pkg/xds/decode/aigw.go`**：
  - `ProviderPool(msg proto.Message) (aigw.ProviderPool, error)`：类型断言 + `aigwv1.ValidateProviderPool` + 转 `pkg/aigw` DTO；
  - `FallbackPolicy(msg proto.Message) (aigw.FallbackPolicy, error)`：类型断言 + `aigwv1.ValidateFallbackPolicy` + 转 `pkg/aigw` DTO；
  - `ProviderClusterConfig(st *structpb.Struct) (config.ProviderClusterMeta, error)`：供 CDS 解码复用。

#### 3. 新建 `pkg/aigw/config.go` 与 `pkg/aigw/snapshot.go`
- `aigw.RuntimeSnapshot` 是**完全不可变**结构：
  ```go
  type RuntimeSnapshot struct {
      Generation       uint64
      Pools            map[string]*ProviderPool
      Fallbacks        map[string]*FallbackPolicy
      ProviderClusters map[string]ProviderClusterInfo // clusterName -> {Provider, BaseURL, APIStyle, SupportsStreaming}
  }
  ```
- `aigw.SnapshotStore` 封装 `atomic.Pointer[RuntimeSnapshot]`，提供 `Get() *RuntimeSnapshot` 与 `Swap(next *RuntimeSnapshot)`。

#### 4. 扩展 `pkg/xds/coordinator/coordinator.go`
M2 是 Coordinator 从“单表 CDS/RDS”升级为“完整依赖图引擎”的关键：

- **`Factory(typeURL)`** 新增返回：
  - `xds.SecretType` → `&tlsv3.Secret{}`
  - `xds.ProviderPoolType` → `&aigwv1.ProviderPool{}`
  - `xds.FallbackPolicyType` → `&aigwv1.FallbackPolicy{}`
- **动态 SDS 订阅计算**：
  - Coordinator 接收可选回调 `SetSecretNames func(names []string) error`（由 `pkg/istio/module.go` 绑定为 `func(names []string) error { return client.SetResourceNames(xds.SecretType, names) }`）。
  - 每次 `applyCDS` 或 `applyProviderPools` 更新 staging 后，收集所有引用的 SDS Secret 名（CDS TLS `ValidationContextSecret` / `ClientCertificateSecret` + `ProviderPool.Targets[].CredentialSecret`），去重排序；仅当集合变化时调用 `SetSecretNames(sortedNames)`！
- **依赖图与非法引用 vs Warming 的严格区分（对照 §5.5）**：
  - **立即 NACK（返回 error，不改 staging 和 active）**：
    - Proto 解码失败、`aigwv1.Validate*` 失败；
    - `FallbackPolicy` 存在**循环引用**或非法 `target_ref`（如 `pool/p/target/t` 在对应 pool 已就绪时发现 `t` 不存在？注意：若 pool 尚未到达则应视为 warming；若 `target_ref` 语法非法直接 NACK；若同一 `FallbackPolicy` 内重复无意义循环或引用语法错误直接 NACK）；
    - CDS 企图覆盖静态 Cluster；
    - SDS 类型不匹配：例如 `CredentialSecret` 引用的 Secret 在 `SecretStore` 中已存在但却是 `KindTLSCertificate` 而非 `KindGeneric` → 明确告警/warming 或校验失败。
  - **进入 Warming（保留 last-known-good，不破坏旧快照）**：
    - CDS Cluster 引用的 TLS Secret 尚未到达 `SecretStore`；
    - `ProviderPool` 引用的 Cluster 尚未到达 `ClusterManager`，或其 `CredentialSecret` 尚未到达 `SecretStore`；
    - `FallbackPolicy` 引用的 `ProviderPool` 或具体 `target` 尚未到达；
    - RDS `AiRouteConfig` 引用的 `ProviderPool`、`FallbackPolicy` 或其中间接依赖的 Cluster/Secret 尚未就绪。
- **原子发布顺序（对照 §5.5）**：
  1. 先同步 `SecretStore` 与 `ClusterManager`（准备新 Cluster/连接池）；
  2. 校验依赖图全部就绪后，构建新不可变 `aigw.RuntimeSnapshot`；
  3. 先 `snapshotStore.Swap(nextSnap)`，再 `routeHandle.Swap(nextProvider)`（确保路由指向的新 pool/fallback 在 snapshot 中已可见；请求在 `aigw` Filter 开始时抓取一次 `RuntimeSnapshot` 与 `Route`，全程不混用两代快照）。
- **Admin 可观测**：`coordinator.Status` 增加 `StagedSecrets`（仅名称+代际，绝不含内容）、`StagedPools`、`StagedFallbacks` 及各类型的 `WarmingReasons`。

#### 5. 扩展 `pkg/istio/module.go` 与 `pkg/config/loader.go`
- `required_types` 校验与解析新增支持：`SDS`、`PROVIDER_POOL`、`FALLBACK`（及对应完整 TypeURL）。
- `istio.Options` 增加 `Secrets *secret.Store`、`AIGW *aigw.SnapshotStore` 与开关（如仅在存在 AI Filter 或 `required_types` 包含 AI/SDS 时订阅对应类型，或者默认在启用 ADS 时按配置订阅——**注意兼容 M1 的纯 CDS/RDS 测试**：M1 现有测试只推送 CDS/RDS，默认 `required_types` 为空时仍只把 CDS/RDS 设为 Required，不破坏既有 M1 测试！）。

---

### 切片 M2-D：`pkg/aigw` 领域层与 `router` Attempt Plan 执行

#### 1. 强类型 `AIRequestContext`（`pkg/aigw/context.go`）
严格遵守 §6.1 / §10.4：不要把字段散落到 `StreamInfo` 或字符串 map 中，使用固定私有/导出 typed key 挂在 `StreamContext.Metadata`：
```go
const RequestContextKey = "go_voy.aigw.request_context"

type AttemptRecord struct {
    Attempt      int
    Provider     string
    Cluster      string
    Pool         string
    Target       string
    CredentialID string // SDS secret 名，绝不是真实 key
    StatusCode   int
    Latency      time.Duration
    Error        string // 脱敏错误原因
    Billable     bool   // 请求已发出且可能已被上游计费
}

type AttemptCandidate struct {
    Pool             string
    Target           string
    Cluster          string
    Provider         string
    BaseURL          string // origin-only: https://host[:port]
    APIStyle         string
    CredentialSecret string // SDS secret 名
    UpstreamModel    string
    SupportsStreaming bool
}

type RequestContext struct {
    Snapshot         *RuntimeSnapshot
    RouteName        string
    RequestedModel   string
    StreamRequested  bool
    PrimaryPool      string
    FallbackPolicy   *FallbackPolicy
    Plan             []AttemptCandidate
    AllowRetryPost   bool
    IdempotencyKey   string // 当 AllowRetryPost=true 时生成一次，跨 attempt 复用
    ConfigGeneration uint64
    FallbackReason   string
    Attempts         []AttemptRecord
}
```

#### 2. 冷却器（`pkg/aigw/cooldown.go`）
- 并发安全（`sync.RWMutex` + `map[cooldownKey]time.Time`），支持按 `CooldownScope` 生成键：
  - `COOLDOWN_PROVIDER_CREDENTIAL`（默认）：`(provider, credentialSecret)`
  - `COOLDOWN_PROVIDER`：`(provider)`
  - `COOLDOWN_CREDENTIAL`：`(credentialSecret)`
  - `COOLDOWN_MODEL`：`(provider, upstreamModel)`
- 冷却仅作用于 AI Target 选择，**不修改 `upstream.Host.Healthy()`**（§6.2 明确要求 429 冷却与网络健康分离）。
- 当某 pool 下所有 enabled target 都处于冷却期时，记录降级或按冷却最早到期者兜底/跳过到下一 fallback pool（需在代码注释和测试中明确：若还有未冷却的 fallback target，优先切到 fallback；若全链都冷却，则尝试主候选或直接返回最后一次错误）。

#### 3. ProviderPool 选择与模型映射（`pkg/aigw/provider.go`）
- **模型路由优先级**（与 `config.proto` 一致）：
  1. `AiRouteConfig.ModelRoutes` 精确匹配 `requestedModel` → 取对应 `provider_pool`；
  2. `AiRouteConfig.ModelRoutes` 兜底 `"*"` → 取对应 `provider_pool`；
  3. 否则取 `AiRouteConfig.ProviderPool`。
- **上游模型名映射优先级**（与 `config.proto` 一致）：
  1. 选中 `ProviderTarget.Models` 精确匹配 `requestedModel` → `upstream_model`；
  2. `ProviderTarget.Models` 兜底 `"*"` → `upstream_model`；
  3. 否则若 `AiRouteConfig.UpstreamModel != ""` → `AiRouteConfig.UpstreamModel`；
  4. 否则原样透传 `requestedModel`。
- **Target 筛选与权重选择**：
  - 过滤掉 `Enabled == false`、不匹配 `requestedModel`（当 `len(target.Models) > 0` 且既无精确匹配也无 `"*"` 时）、处于冷却期的 target；
  - 支持 `WEIGHTED_ROUND_ROBIN`（原子平滑/确定性加权轮转）与 `WEIGHTED_RANDOM`（权重为 0 归一为 1）。

#### 4. Attempt Planner（`pkg/aigw/fallback.go`）
构建完整的有序候选队列（去重同一 `(pool, target)`）：
1. **主 Pool 首选 target**（按 WRR / Weighted Random 选出）；
2. **主 Pool 其余可用 target**（同厂商多密钥 **Credential Failover**）；
3. **`FallbackPolicy.TargetRefs` 列表顺序**：
   - `"pool/<pool>"`：按该 pool 的选择策略展开其可用 targets；
   - `"pool/<pool>/target/<name>"`：固定加入该 target（若 enabled 且支持该模型）。
4. 整个规划受 `max_attempts`（缺省为 1，有 `FallbackPolicy` 时取 `FallbackPolicy.MaxAttempts`）总上限约束。

#### 5. OpenAI `/v1/chat/completions` 非流式 Adapter（`pkg/aigw/adapter.go`）
- **请求体解析**：
  - 校验 `Content-Type` 为 `application/json`（允许带 `; charset=utf-8`）；
  - 限制 JSON 深度（如 ≤ 32）与 `model` 长度（如 ≤ 128 字节，防恶意大输入，对应 §12.2）；
  - 提取 `model`（非空字符串）和 `stream`（bool，缺省 false）；
  - 非法 JSON 或缺少 `model` → 返回 `400` OpenAI 风格错误 JSON：
    ```json
    {"error":{"message":"...","type":"invalid_request_error","code":"invalid_request"}}
    ```
  - 当 `stream == true` 且 `!route.AllowStreaming || !candidate.SupportsStreaming` → 返回 `400` OpenAI 风格错误 JSON（`code: "streaming_not_supported"`），**严禁把响应缓冲完再伪装流式成功**！
- **单次 Attempt 请求构造（每次从原始 Request 不可变快照重建！）**：
  - 若 `candidate.UpstreamModel != requestedModel`，仅替换 JSON 顶层 `"model"` 字段（使用 `map[string]json.RawMessage` 保留所有其他 OpenAI 字段无损透传）；
  - 清理下游敏感头：强制删除 `Authorization`、`Proxy-Authorization`、`X-Api-Key`、`Api-Key`（不把下游客户端凭证透传给厂商）；
  - 从 `SecretStore.GetGeneric(candidate.CredentialSecret)` 读取本次 attempt 的真实密钥，注入 `Authorization: Bearer <key>`；
  - 设置 `Accept-Encoding: identity`（避免厂商返回 gzip 压缩体影响后续解析，对应 §7.2）；
  - 当 `AllowRetryPost == true` 时注入稳定的幂等键头（如 `X-Idempotency-Key` / `Idempotency-Key`）；
  - 按 `ProviderClusterMeta.BaseURL` 设置 `URL.Scheme = "https"`、`Host = baseURL.Host`（不重复拼接路径，路径仍由 RDS `PrefixRewrite` 管理）。

#### 6. Router 执行 AI Attempt Plan（`pkg/router/router.go`）
为保持 `pkg/router` 职责清晰且零破坏静态路径：
- 若 `ctx.Metadata[aigw.RequestContextKey]` **不存在**：走现有普通路由路径，逻辑一行不改，确保 M0/M1 所有静态/动态路由测试 100% 原样通过。
- 若 `ctx.Metadata[aigw.RequestContextKey]` **存在**（AI 请求）：
  - 注意：`DecodeHeaders` 阶段在匹配到带 `AI` 配置的路由时，**不要在 `DecodeHeaders` 提前转发**（等待 `DecodeData(endStream=true)` 让 `aigw` Filter 解析完 JSON body 并挂载 `AIRequestContext` 后再转发）；对于没有 body 的普通路由仍保持 `DecodeHeaders` 即时转发；
  - 在 `forward` 中执行 AI Attempt 循环（通过小接口解耦或由 `router` 调用 `aigw` 提供的 `AttemptExecutor`）：
    - **总预算**：`totalTimeout` 取 `FallbackPolicy.TotalTimeout`（为空则用 `Route.Timeout`，再为空用 `defaultTimeout`），从 `ctx.RequestContext()` 派生 `baseCtx`；
    - **单次超时**：`perTryTimeout` 不可超过剩余总预算；
    - **触发判断**：
      - 收到上游响应后，先检查是否命中 `ProviderPool.Cooldown` 状态码（默认 `{429}`），命中则写入 `CooldownTracker`；
      - 检查是否允许继续下一次 attempt：
        - 下游已取消（`reqCtx.Err() != nil`）或总预算已耗尽（`baseCtx.Err() != nil`）→ 立刻停止；
        - 已达 `max_attempts` → 停止；
        - 非幂等请求（如 `POST`）且 `!allow_retry_non_idempotent`：
          - 对**确定未进入上游推理或显式限流拒绝**的策略需与 `FallbackPolicy.AllowRetryNonIdempotent` 保持一致（建议严格按 `config.proto` 注释：`allow_retry_non_idempotent == false` 时对 POST 不自动重试/fallback，或仅在明确启用 `allow_retry_non_idempotent: true` 时跨 attempt 切换；文档与测试需明确锁定行为，见第 8 节）；
        - 检查 `FallbackPolicy.Triggers`：
          - `429` ↔ `TRIGGER_RATE_LIMITED`
          - 命中 `retriable_status_codes`（默认 `500/502/503/504`）↔ `TRIGGER_SERVER_ERROR`
          - 拨号失败 ↔ `TRIGGER_CONNECT_FAILURE`
          - 读/写连接 reset ↔ `TRIGGER_RESET`
          - 单次 attempt 超时（且总预算还有余量）↔ `TRIGGER_TIMEOUT`
      - 若 `RespectRetryAfter == true` 且响应带 `Retry-After`：解析等待时长，钳制到 `min(retryAfter, maxRetryAfter, remainingBudget)`，并用 `select { case <-time.After(wait): case <-baseCtx.Done(): break }` 等待。
    - **全失败响应保留（§6.3 硬规则）**：
      - 如果至少收到过一次有意义的上游 HTTP 响应（如 `429` 或 `503`），所有候选耗尽后**必须把最后一次有意义的上游响应（状态码、Header、Body）原样返回给客户端**，禁止统一覆写成 `502`！
      - 仅当所有尝试均为网络/超时错误（无上游 HTTP 响应）时，才返回 `504`（超时）或 `502`（连接失败）或 `499`（下游取消）。
    - **每次 Attempt 记录**：写入 `AIRequestContext.Attempts`（含 `Provider`、`Cluster`、`Target`、`CredentialID`、`StatusCode`、`Latency`、`Error`、`Billable`），**绝不记录密钥**。

---

### 切片 M2-E：`go_voy.filters.http.aigw` Filter、`GatewayRuntime` 与 Server 接线

#### 1. 新建 `pkg/server/runtime.go`（`GatewayRuntime`）
对应设计文档 §10.1：创建跨 Listener/HCM 共享的进程级 `GatewayRuntime`，不要每个 HCM 各自 new 一套：
```go
type GatewayRuntime struct {
    Secrets   *secret.Store
    Snapshots *aigw.SnapshotStore
    Cooldown  *aigw.CooldownTracker
    Metrics   *aigw.Metrics
}
```
在 `server.New` 中创建一次，分别注入：
- `upstream.Manager.SetSecretStore(rt.Secrets)`
- `istio.Options{Secrets: rt.Secrets, AIGW: rt.Snapshots, ...}`
- `buildHCM` 中的 `go_voy.filters.http.aigw` FilterFactory 与 `envoy.filters.http.router`

#### 2. 新建 `pkg/filter/http/aigw/`
- Filter 名称固定为 **`go_voy.filters.http.aigw`**，在 `http_filters` 中位于 `envoy.filters.http.router` 之前。
- 执行流程：
  1. `DecodeHeaders`：
     - 从 `routeHandle.Get()` 匹配路由（或在 `StreamContext` 上与 `router` 共享预匹配结果，避免重复 Match）；
     - 若匹配到的路由**没有 `AiRouteConfig`**（普通非 AI 路由），直接 `ContinueHeaders`，全程透传无开销；
     - 若 `routeHandle.Get() == nil`（warming），返回 `503`；
     - 若有 `AiRouteConfig` 且请求无 body（`endStream == true`），返回 `400` OpenAI JSON 错误（missing JSON body）。
  2. `DecodeData(endStream=true)`：
     - 抓取一次不可变 `snap := runtime.Snapshots.Get()`；若 `snap == nil`，返回 `503`（`aigw snapshot warming`）；
     - 调用 OpenAI Adapter 解析 `model` 与 `stream`；解析失败返回 `400` OpenAI JSON 错误；
     - 校验 `allow_streaming`：若 `stream == true` 且 `!aiRoute.AllowStreaming`，直接返回 `400` OpenAI JSON 错误（`streaming_not_supported`）；
     - 解析主 `ProviderPool` 与可选 `FallbackPolicy`，构建 `AttemptPlan`；若无可用候选（例如请求模型不受任何 target 支持或所有 target 禁用），返回 `400`/`503` OpenAI JSON 错误；
     - 校验选中候选的 `SupportsStreaming`（二次保护）；
     - 挂载 `*aigw.RequestContext` 到 `ctx.Metadata[aigw.RequestContextKey]`，返回 `ContinueData`，交由后面的 `envoy.filters.http.router` 执行转发。
  3. `OnDestroy`：
     - 释放/递减 `aigw.active_requests`（保证幂等，即使 `DecodeHeaders` 未执行也能安全 no-op）。

#### 3. 扩展 `pkg/http/filter.go`
新增结构化本地响应辅助方法（不破坏现有 `SendLocalReply`）：
```go
func (c *StreamContext) SendLocalReplyWithHeaders(statusCode int, contentType string, body []byte, extra HeaderMap)
```

#### 4. M2 必备指标（对照 §12.1，低基数，无 team/key/model label）
在 `pkg/aigw/metrics.go` 中通过 `pkg/stats` 注册：
- `aigw.active_requests`（Gauge）
- `aigw.provider_request_total.<provider>.<result>`（Counter，其中 `result` ∈ `2xx`/`429`/`4xx`/`5xx`/`error`/`canceled`）
- `aigw.fallback_total.<from_provider>.<to_provider>.<reason>`（Counter）

---

## 5. 不可违反的工程与安全不变量（Review 红线）

执行 Agent 在提交 PR / 完成每个切片前，必须逐条自检以下红线：

1. **零密钥泄露**：
   - `secret.Entry` 任何日志、错误、`fmt.Sprintf("%+v")`、`json.Marshal` 均只能输出 `[REDACTED]`；
   - `AttemptRecord.CredentialID` 只能存 SDS 资源名（如 `cred/openai-1`），绝不能存密钥字节；
   - NACK 的 `error_detail` 绝不能包含 secret 内容或完整配置原文；
   - `/config_dump`、`/xds` 输出只含 Secret 名称/类型/版本/代际，不含字节。
2. **禁止透传下游凭证**：
   - 发往上游厂商前必须删除下游 `Authorization`、`Proxy-Authorization`、`X-Api-Key`、`Api-Key`，再注入本次 attempt 对应的 SDS 密钥。
3. **每次 Attempt 独立不可变构造**：
   - 严禁在 `ctx.Request.Headers` 或 `ctx.Request.Body` 上就地修改；每次 fallback/retry 都必须从原始请求快照克隆后构造新的 `*http.Request`，防止第二次尝试继承第一次尝试的 `Authorization`、`Host` 或已改写的 `model`。
4. **全失败时保留最后一次有意义的上游响应**：
   - 如所有候选均返回 `429`，必须把最后一次 `429` 的状态码、关键头（如 `Retry-After`）和 body 返回给客户端，不得改成 `502`。
5. **`stream:true` 显式拒绝**：
   - M2 不支持真流式时，收到 `{"model":"...","stream":true,...}` 必须立刻返回明确的 `400` OpenAI JSON 错误，绝不能转发给上游并缓冲整包后返回 `200`。
6. **普通静态/动态路由 100% 向后兼容**：
   - 不含 `go_voy.filters.http.aigw` 和 `AiRouteConfig` 的路由与 Cluster（含所有 M0/M1 单测与 `configs/bootstrap.yaml`、`configs/ads-bootstrap.yaml`、`configs/tcp-proxy.yaml`）必须零回归。
7. **下游取消即时传播**：
   - 在 `Retry-After` 等待期、TLS 握手期、上游等待响应期，客户端断开都必须通过 `ctx.RequestContext().Done()` 立刻中止，不再发起下一次 fallback。

---

## 6. M2 测试矩阵与验收门禁

必须全部覆盖以下测试场景（对应设计文档 §11 M2 的 5 条验收标准）：

| # | 测试文件与建议用例名 | 核心断言 | 对应 M2 验收 |
|---|---|---|---|
| 1 | `pkg/secret/store_test.go`：`TestSecretStoreRedactionAndRotation` | `String()`/`JSON` 不含真实 key；轮换后 generation 递增且原读取拷贝不受影响 | 密钥不可见 + 轮换 |
| 2 | `pkg/xds/decode/sds_test.go`：`TestDecodeSDSValidAndInvalid` | `GenericSecret`/`TlsCertificate`/`ValidationContext` 合法通过；空载荷/非法 PEM/`Filename` 报错 | SDS 安全边界 |
| 3 | `pkg/upstream/tls_test.go`：`TestUpstreamHTTPSAndMTLS` | HTTPS 校验证书+SNI 成功；错误 CA 失败；mTLS 客户端证书验通 | 上游 HTTPS/SNI/CA/mTLS |
| 4 | `pkg/upstream/tls_test.go`：`TestTLSRotationDrainsStaleIdleConns` | 轮换 SDS TLS 证书后，旧代际 idle 连接被淘汰并重新握手成功 | secret 轮换不重启 |
| 5 | `pkg/xds/coordinator/coordinator_test.go`：`TestM2DependencyGraphAndDynamicSDS` | 推 CDS+Pool 后触发 `SetSecretNames`；缺 Secret 时保持 warming 与旧快照；Secret 到达后自动切换；非法配置 NACK 不破坏 active | 动态 SDS + warming |
| 6 | `pkg/aigw/provider_test.go`：`TestModelRoutingAndTargetSelection` | 精确模型 > `"*"` > 默认 pool；target `ModelMapping` > route `upstream_model` > 原样；WRR 权重分布与 429 冷却跳过 | ProviderPool & 模型路由 |
| 7 | `pkg/aigw/fallback_test.go`：`TestAttemptPlannerBudgetAndTriggers` | `max_attempts` 总上限、`total_timeout`/`per_try_timeout`、`Retry-After` 钳制、POST 默认不重试 vs 开启 `allow_retry_non_idempotent` | fallback 预算与触发器 |
| 8 | `pkg/aigw/adapter_test.go`：`TestOpenAIAdapterRewriteAndStreamReject` | 非法 JSON → 400；`stream:true` → 400；`model` 改写保留其余字段；剥离下游 `Authorization` | 非流式 `/v1/chat/completions` & `stream:true` 限制 |
| 9 | `pkg/server/aigw_m2_e2e_test.go`：`TestM2EndToEndHTTPSRotationAndFallback` | 全链路：fake ADS 推 SDS + HTTPS CDS + ProviderPool + FallbackPolicy + RDS → 客户端发 `/v1/chat/completions`：<br>① 主厂商 429 → 自动换同池备用 key → 再 503 → 跨 provider 切备用 HTTPS 厂商成功；<br>② 校验上游收到的 `Authorization` 来自 SDS，绝非客户端原 header，且 `/config_dump`、`/xds`、访问日志中均不出现真实 key；<br>③ 轮换 SDS key 不重启进程，下一次请求立即带新 key；<br>④ 全部 429 时客户端收到 429 而非 502；<br>⑤ `stream:true` 返回 400 明确拒绝 | 完整覆盖 M2 全部 5 条验收标准 |

### 完成门禁命令（交付前必须全部退出码为 0）

```powershell
go build ./...
go vet ./...
go test -count=1 ./...
buf lint
```
（若在开启 CGO 或 Linux CI 环境中，**必须额外通过** `go test -race -count=1 ./...`。）

---

## 7. M2 涉及的决策默认值（避免实现者自行猜测）

对照 [`docs/AIGW_M0_DECISIONS.md`](AIGW_M0_DECISIONS.md) §13，以下 4 条与 M2 直接相关的行为在本阶段按 `config.proto` 已落型约束执行：

1. **POST 重试与幂等（§13 #3）**：严格遵守 `FallbackPolicy.allow_retry_non_idempotent`（默认 `false`）。仅当策略显式设为 `true` 时，才对 `POST /v1/chat/completions` 执行失败后的 credential failover / provider fallback，并在整个下游请求内复用同一生成的 idempotency key；为 `false` 时不做跨 attempt 重试（直接返回首次结果）。
2. **429 冷却粒度（§13 #4）**：默认 `COOLDOWN_PROVIDER_CREDENTIAL`（同厂商另一把 key 仍可用），且严格遵循 `ProviderPool.cooldown.scope` 配置。
3. **流式支持策略（§13 #10）**：M2 明确只支持非流式，通过 `AiRouteConfig.allow_streaming`（默认 `false`）与 `ProviderClusterConfig.supports_streaming` 双重门控；收到 `stream:true` 立即返回 `400` OpenAI 风格 JSON 错误，并在注释中留好 M5 接入点。
4. **SDS Secret 载荷格式（`config.proto` 约定）**：`GenericSecret` 的字节直接作为裸 API key 使用（允许 trim 尾随换行 `\r\n` 需在文档/测试中明确，建议严格原样使用或仅不包裹 JSON，不发明第二套 JSON schema）。

---

## 8. 示例 Bootstrap 配置（M2 目标形态，供 E2E 与联调参考）

可在实现 `M2-E` 时新增 `configs/aigw-m2-bootstrap.yaml`（并加入 `pkg/config/loader_test.go` 的 `TestLoadExampleConfigs`）：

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
    required_types: [CDS, RDS, SDS, PROVIDER_POOL, FALLBACK]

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
