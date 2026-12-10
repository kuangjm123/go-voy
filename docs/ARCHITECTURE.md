# go-voy 架构与代码框架

> 参照 Envoy（源码：`../envoy`，参考版本 `v1.40.0-969-gde68359f1b`）的组件划分，用 Go 实现一个可运行的 L4/L7 代理骨架。
>
> 本文说明每个组件的职责、与谁对接、关键接口和当前实现方式，并给出后续扩展路线。代码当前处于 **Phase 1：静态配置 + HTTP/1.1 + TCP 代理**。

---

## 1. 目标与边界

### 1.1 设计目标

- **组件边界对齐 Envoy**：配置、监听、网络过滤、HTTP 连接管理、路由、上游集群、负载均衡、健康检查、连接池、访问日志、统计、管理面分别成包，避免把逻辑堆在一个 `main` 里。
- **先跑通数据面**：静态配置启动，监听端口，接收 HTTP/1.1 或 TCP，按路由转发到上游，能观测、能优雅退出。
- **接口可替换**：未来接 xDS、HTTP/2、TLS、WASM 时，不改动上下游组件的调用方。
- **Go 惯例**：一个连接一个 goroutine；同步调用优先；配置 DTO 与运行时对象分离；所有共享状态用锁或原子变量保护。

### 1.2 当前已实现

| 能力 | 状态 |
|---|---|
| 静态 Bootstrap（YAML） | ✅ |
| Listener / FilterChain / Network Filter 链 | ✅（默认链） |
| HTTP Connection Manager（HTTP/1.0、1.1） | ✅（请求/响应缓冲） |
| HTTP Filter 链（router） | ✅ |
| 静态路由、前缀/精确/正则/Header 匹配、前缀重写、Host 重写 | ✅ |
| Cluster / Host / 连接池 | ✅（HTTP/1.1，每 host 池化） |
| 负载均衡：RoundRobin、Random、LeastRequest | ✅ |
| 主动健康检查（HTTP/TCP，阈值） | ✅ |
| 重试（5xx、connect-failure、reset、per-try timeout） | ✅（基础版） |
| TCP Proxy 网络过滤器 | ✅ |
| 访问日志（文件/stdout，Envoy 风格命令操作符子集） | ✅ |
| Stats（counter/gauge/histogram）与 Admin 端点 | ✅ |
| 优雅排空与退出 | ✅ |
| xDS / ADS | ⏳ 接口与缓存已留，未接 gRPC |
| HTTP/2、HTTP/3、TLS、WebSocket 升级 | ⏳ |
| 流式 HTTP Filter（边收边转发） | ⏳ 当前整包缓冲 |
| 线程/Worker 分片模型 | ⏳ Go 使用 goroutine-per-connection |
| 熔断、异常点检测、限流、WASM | ⏳ 仅保留扩展点 |

### 1.3 非目标（本阶段）

- 不追求和 Envoy proto 完全兼容；配置字段只取当前用到的子集。
- 不实现 Envoy 的热重启、共享内存、xDS 增量协议。
- 不实现完整的 HTTP/2 帧层和 HTTP/3 QUIC。

---

## 2. 总体架构

```mermaid
flowchart LR
    CFG[config.Bootstrap] --> SRV[server.Server]

    SRV --> CM[upstream.Manager]
    SRV --> LM[listener.Manager]
    SRV --> AD[admin.Server]

    LM --> L[listener.Listener]
    L --> FCM[FilterChainManager]
    FCM --> NFM[network.FilterManager]

    NFM --> HCM[hcm.HCM]
    NFM --> TCP[tcpproxy.Filter]

    HCM --> HFM[HTTP Filter Chain]
    HFM --> R[router.Filter]
    R --> CM

    CM --> CL[upstream.Cluster]
    CL --> LB[LoadBalancer]
    CL --> HC[HealthChecker]
    CL --> H[Host]
    H --> POOL[HTTP/1.1 ConnPool]
    POOL --> UP[(Upstream)]

    HCM --> AL[accesslog.Sink]
    HCM --> ST[stats.Registry]
    R --> ST
    CL --> ST
    HC --> ST

    AD --> ST
    AD --> CM
    AD --> LM

    X[xds.Client] -. Phase 2 .-> LM
    X -. Phase 2 .-> CM
```

控制面与数据面分离：

- **控制面**：`config` 读取 Bootstrap，`server` 组装对象，`admin` 提供运行时视图，`xds` 是未来动态配置入口。
- **数据面**：`listener` 接收连接，`network` 驱动过滤器链，`hcm` 解析 HTTP，`router` 选路，`upstream` 选 host 并转发，最后原路返回。

---

## 3. 目录结构与 Envoy 对应关系

```text
go-voy/
├── cmd/govoy/main.go                  进程入口：加载配置、启动、等待信号、优雅关闭
├── configs/bootstrap.yaml             示例静态配置
├── examples/backend/main.go           示例上游服务
├── pkg/
│   ├── config/                        Bootstrap / Cluster / Listener / Route 等配置 DTO
│   ├── server/                        组件组装、生命周期、过滤器工厂
│   ├── listener/                      ListenerManager / Listener / FilterChainManager
│   ├── network/                       Connection、网络过滤器接口、FilterManager
│   ├── buffer/                        网络与 HTTP 的字节缓冲
│   ├── http/                          HTTP 数据模型、HTTP Filter 接口与链执行
│   ├── hcm/                           HTTP Connection Manager（HTTP/1.x 编解码）
│   ├── router/                        路由表、匹配、Router Filter、重试、上游请求构造
│   ├── upstream/                      ClusterManager、Cluster、Host、LB、健康检查、连接池
│   ├── accesslog/                     访问日志 Sink 与格式化
│   ├── stats/                         Counter / Gauge / Histogram / Registry
│   ├── streaminfo/                    每请求 StreamInfo
│   ├── admin/                         管理面 HTTP 服务
│   ├── xds/                           xDS 资源类型、Watcher、Client、Cache 接口
│   └── filter/network/tcpproxy/       TCP Proxy 网络过滤器
├── docs/ARCHITECTURE.md               本文
├── go.mod
└── go.sum
```

| go-voy 包 | Envoy 组件 / 源码位置 | 说明 |
|---|---|---|
| `pkg/config` | `envoy/config/*`、`source/server/configuration_impl.*` | 配置 DTO、默认值、校验 |
| `pkg/server` | `source/server/instance_impl.*`、`source/server/server.cc` | 进程级组装与生命周期 |
| `pkg/listener` | `source/common/listener_manager/*` | LDS 结果落地、Listener、FilterChain |
| `pkg/network` | `envoy/network/filter.h`、`source/common/network/filter_manager_impl.*` | 连接抽象与网络过滤器管理 |
| `pkg/http` | `envoy/http/filter.h`、`source/common/http/filter_manager.*` | HTTP Filter 接口与链执行 |
| `pkg/hcm` | `source/extensions/filters/network/http_connection_manager/*` | HCM 扩展与 HTTP/1 编解码 |
| `pkg/router` | `source/common/router/*`、`source/extensions/filters/http/router/*` | 路由与转发 |
| `pkg/upstream` | `source/common/upstream/*`、`envoy/upstream/*` | 集群、host、LB、健康检查、连接池 |
| `pkg/accesslog` | `source/common/access_log/*` | 访问日志 |
| `pkg/stats` | `source/common/stats/*` | 指标 |
| `pkg/admin` | `source/server/admin/*` | 管理面 |
| `pkg/xds` | `source/common/config/*`、`source/common/upstream/cds_api_impl.*` | 动态资源订阅（接口占位） |
| `pkg/filter/network/tcpproxy` | `source/extensions/filters/network/tcp_proxy/*` | TCP 代理扩展 |

---

## 4. 组件详解

### 4.1 配置：`pkg/config`

**职责**

- 读取 YAML、反序列化、补默认值、做结构校验。
- 提供静态资源 DTO：`Bootstrap`、`Listener`、`FilterChain`、`FilterConfig`、`Cluster`、`LoadAssignment`、`RouteConfig`、`HealthCheck`、`AccessLogConfig`。
- 把扩展配置保留为 `yaml.Node`，由具体扩展在构建时解码（对应 Envoy 的 `typed_config`）。

**与谁对接**

- 上游：`cmd/govoy` 调用 `config.Load`。
- 下游：`pkg/server` 消费 DTO；`pkg/hcm`、`pkg/router`、`pkg/upstream`、`pkg/accesslog` 各自解码自己的 typed config。
- 未来：`pkg/xds` 的 LDS/CDS/RDS 结果可以转换成同一组 DTO，复用运行时构建逻辑。

**关键接口**

```go
func Load(path string) (*Bootstrap, error)
func Parse(data []byte) (*Bootstrap, error)

type Duration time.Duration // 支持 "250ms" / "15s" / 整数毫秒
func (d Duration) Std() time.Duration

type FilterConfig struct {
    Name        string
    TypedConfig yaml.Node
}
func (f *FilterConfig) Decode(v any) error
```

**实现要点**

- `Duration` 自定义 `UnmarshalYAML`，兼容 Envoy 的字符串时长写法。
- `ApplyDefaults`：默认 `lb_policy=ROUND_ROBIN`、`connect_timeout=1s`、`max_connections=1024`、`idle_timeout=60s`、健康检查默认阈值等。
- `Validate`：监听地址可解析、cluster/listener 名称唯一、静态 cluster 必须有 endpoint、LB 策略受支持、filter chain 非空。
- 扩展配置校验不放在 `config`，而放在 `server.buildNetworkFilter` / `buildHCM`，因为只有扩展自己知道字段含义。

**对应 Envoy**：`source/server/configuration_impl.*`、`envoy/config/bootstrap/v3/bootstrap.proto`。

---

### 4.2 服务组装：`pkg/server`

**职责**

- 按依赖顺序创建：`stats.Registry` → `upstream.Manager` → `listener.Manager` → `admin.Server`。
- 将静态配置转换成运行时对象：Cluster、Listener、FilterChain、Network FilterFactory、HTTP FilterFactory、AccessLog Sink。
- 暴露 `Start` / `Shutdown` / `Drain`，驱动优雅退出。
- 作为扩展注册表：根据 `filter.name` 选择构造函数。

**与谁对接**

- 上游：`cmd/govoy`。
- 下游：所有运行时包（config、listener、hcm、router、upstream、admin、accesslog、tcpproxy）。

**实现要点**

- `New` 阶段就绑定 listener socket，配置错误 fail-fast；`Start` 只启动 admin。
- `buildNetworkFilter` 目前识别：
  - `envoy.filters.network.http_connection_manager`
  - `envoy.filters.network.tcp_proxy`
- `buildHCM` 负责：
  1. 解码 `hcm.Config`；
  2. 校验 `route_config`（RDS 暂未实现）；
  3. 校验路由引用的 cluster 存在；
  4. 编译 `router.Provider`；
  5. 为每个 HTTP filter 创建 factory（当前只支持 `envoy.filters.http.router`）；
  6. 创建 access log sink；
  7. 返回 `hcm.New(...)` 生成的 network FilterFactory。
- `Shutdown` 顺序：置 draining → `/ready` 返回 503 → listener 停止 accept 并等待 5s → 关闭 cluster / 健康检查 / 连接池 → 关闭 admin。

**对应 Envoy**：`source/server/instance_impl.*`、`source/server/configuration_impl.*`。

---

### 4.3 监听与过滤器链：`pkg/listener` + `pkg/network`

#### 4.3.1 ListenerManager

**职责**

- 管理所有 Listener 的增删改和查询。
- 启动、排空、关闭；为 admin 提供快照。

**与谁对接**

- 上游：`server`。
- 下游：`listener.Listener`、`stats.Registry`。

**关键接口**

```go
type Manager struct { /* listeners map, stats registry */ }

func NewManager(registry *stats.Registry) *Manager
func (m *Manager) AddOrUpdate(cfg ListenerConfig) error
func (m *Manager) Remove(name string)
func (m *Manager) Drain(timeout time.Duration)
func (m *Manager) Close()
func (m *Manager) Snapshot() []Snapshot
```

**实现要点**

- `AddOrUpdate` 先关闭同名旧 listener，再绑定新地址；当前主要用于启动期。
- `Drain` 并发对每个 listener 执行排空。

#### 4.3.2 Listener

**职责**

- 绑定 `host:port`，accept 连接。
- 为每个连接创建 ID、记录连接统计。
- 选择 filter chain，创建 `network.FilterManager` 并阻塞运行。
- 排空：停止 accept，等待活跃连接结束，超时后强制关闭。

**关键实现**

```go
func New(cfg ListenerConfig, registry *stats.Registry) (*Listener, error)
func (l *Listener) Start()
func (l *Listener) Drain(timeout time.Duration)
func (l *Listener) Snapshot() Snapshot
```

- 每个 accepted connection：`network.NewConnection(netConn, id)`。
- 连接统计：`listener.<name>.downstream_cx_total`、`downstream_cx_active`、`downstream_cx_destroy`。
- `Drain` 先 `ln.Close()` 停止 accept，再等待 `wg`，超时后 `closeAllConnections()`。

#### 4.3.3 FilterChainManager

**职责**

- 保存所有 filter chain，按连接属性选择一条。
- 当前只实现默认链；TLS SNI、ALPN、目标端口匹配是扩展点。

```go
type ChainInfo struct {
    DestinationPort   uint32
    ServerName        string
    TransportProtocol string
}

func (m *FilterChainManager) FindChain(info ChainInfo) *FilterChain
```

#### 4.3.4 Network FilterManager

**职责**

- 持有连接和过滤器实例。
- 驱动读循环：socket → read filters。
- 提供写路径：filter → write filters → socket。
- 统一关闭和 `OnDestroy` 清理。

**与谁对接**

- 上游：Listener（每个连接一个实例）。
- 下游：HCM、TCP Proxy 等 `network.Filter`。

**关键接口**

```go
type ReadFilter interface {
    OnNewConnection() FilterStatus
    OnData(data *buffer.Buffer, endStream bool) FilterStatus
}

type WriteFilter interface {
    OnWrite(data *buffer.Buffer, endStream bool) FilterStatus
}

type Filter interface {
    ReadFilter
    WriteFilter
    OnDestroy()
}

type FilterFactory func(callbacks FilterCallbacks) Filter
```

**实现要点**

- 读循环 32KB 一块；`Read` 返回 EOF 时以 `endStream=true` 调一次 `OnData`，然后关闭。
- 过滤器返回 `StopIteration` 时停止后续过滤器，但连接保持打开；HCM 是链尾，天然如此。
- `FilterManager.Write` 串行化写，先走 write filters，再写 socket。
- `Close` 使用 `sync.Once`，逆序调用 `OnDestroy`。

**对应 Envoy**：`envoy/network/filter.h`、`source/common/network/filter_manager_impl.*`。

---

### 4.4 HTTP 连接管理：`pkg/hcm`

**职责**

- 把字节流解析成 HTTP/1.x 请求。
- 为每个请求创建 `StreamInfo`、HTTP Filter 实例、`StreamContext`。
- 驱动 HTTP filter 链的解码/编码。
- 序列化响应并写回连接。
- 处理 keep-alive、请求大小限制、错误响应、访问日志和统计。

**与谁对接**

- 上游：`network.FilterManager`（作为 network filter）。
- 下游：`http.StreamFilter` 链、`router.Filter`、`accesslog.Sink`、`stats`。

**关键接口**

```go
type Config struct {
    StatPrefix      string
    ServerName      string
    RequestTimeout  config.Duration
    MaxRequestBytes int
    RouteConfig     *config.RouteConfig
    RDS             *config.ConfigSource
    HTTPFilters     []config.HTTPFilterConfig
    AccessLog       []config.AccessLogConfig
}

func New(cfg Config, factories []voyhttp.FilterFactory, sinks []accesslog.Sink, registry *stats.Registry) network.FilterFactory
```

**实现要点**

- `OnData` 追加到连接级缓冲区，循环调用 `parseRequest`：
  - 支持 `Content-Length` 和 `Transfer-Encoding: chunked`；
  - 支持绝对 URI 形式的请求行；
  - 同时出现 chunked 和 Content-Length 时拒绝，避免请求走私；
  - 超过 `max_request_bytes` 返回 413/431。
- 每个完整请求：
  1. 生成 `X-Request-Id`（若客户端未带）；
  2. 创建 `streaminfo.StreamInfo`；
  3. 创建 HTTP filter 实例；
  4. `http.RunDecode`；
  5. 若 filter 没产生响应，补 500；
  6. `http.RunEncode`；
  7. `encodeResponse` 序列化；
  8. 写回、统计、访问日志；
  9. 根据 `Connection` 头和协议版本决定 keep-alive。
- 状态码统计：`downstream_rq_2xx/3xx/4xx/5xx`；时延直方图：`downstream_rq_time`。
- 当前 HTTP 请求/响应都**整包缓冲**，不是流式转发；这是 Phase 1 的明确取舍。

**对应 Envoy**：`source/extensions/filters/network/http_connection_manager/*`。

---

### 4.5 HTTP Filter 链：`pkg/http`

**职责**

- 定义 HTTP filter 接口、状态机、每请求上下文。
- 按 Envoy 语义执行：解码按正序，编码按逆序。
- 提供 `PassThroughFilter` 基类，减少样板代码。

**与谁对接**

- 上游：HCM。
- 下游：router 等具体 filter。

**关键接口**

```go
type StreamFilter interface {
    DecodeHeaders(ctx *StreamContext, headers HeaderMap, endStream bool) FilterHeadersStatus
    DecodeData(ctx *StreamContext, data []byte, endStream bool) FilterDataStatus
    DecodeTrailers(ctx *StreamContext, trailers HeaderMap) FilterTrailersStatus

    EncodeHeaders(ctx *StreamContext, headers HeaderMap, endStream bool) FilterHeadersStatus
    EncodeData(ctx *StreamContext, data []byte, endStream bool) FilterDataStatus
    EncodeTrailers(ctx *StreamContext, trailers HeaderMap) FilterTrailersStatus

    OnDestroy()
}
```

**上下文**

```go
type StreamContext struct {
    Request    *Request
    Response   *Response
    StreamInfo *streaminfo.StreamInfo
    RouteMeta  *RouteMeta
    Route      any
    Metadata   Metadata
}

func (c *StreamContext) SendLocalReply(statusCode int, body string)
```

**实现要点**

- `RunDecode`：先 headers，再 data，再 trailers；任一 filter 设置 `ctx.Response` 或返回 `StopIteration*` 就停止。
- `RunEncode`：逆序调用；`SendLocalReply` 产生的响应也走编码链。
- 状态枚举目前只保留 `Continue` / `StopIteration`，没有 Envoy 的 `StopAllIterationAndBuffer`、watermark 等复杂状态。
- `RouteMeta` 用独立结构而不是直接引用 `router.Route`，避免 `http` 与 `router` 循环依赖。

**对应 Envoy**：`envoy/http/filter.h`、`source/common/http/filter_manager.*`。

---

### 4.6 路由与转发：`pkg/router`

**职责**

- 编译静态路由表：VirtualHost、Route、HeaderMatcher、正则。
- 按 Host/Authority 选 VirtualHost，再按 path/header 选 Route。
- Router Filter 负责：匹配路由、选 cluster、选 host、构造上游请求、重试、回填响应。
- 处理前缀重写、Host 重写、请求/响应头增删、`X-Forwarded-*`、`X-Request-Id`。

**与谁对接**

- 上游：HTTP filter 链（HCM）。
- 下游：`upstream.Manager` / `Cluster` / `Host` / 连接池。

**关键类型**

```go
type Provider struct { /* 编译后的 virtual hosts */ }

func NewProvider(cfg *config.RouteConfig) (*Provider, error)
func (p *Provider) Match(req *voyhttp.Request) *Route

func NewFactory(cm *upstream.Manager, provider *Provider, scope *stats.Scope, defaultTimeout time.Duration) voyhttp.FilterFactory
```

**匹配规则**

- 域名：
  - `*` 匹配所有；
  - `*.example.com` 匹配 `example.com` 及任意子域；
  - 其他为精确匹配；匹配前去掉端口、转小写。
- 路径：
  - `path` 精确匹配；
  - `prefix` 前缀匹配；
  - `regex` 正则匹配；
  - 都为空视为全部匹配。
- Header：`exact_match`、`prefix_match`、`suffix_match`、`regex_match`、`present_match`。
- 顺序：第一个匹配的 VirtualHost 下的第一条匹配 Route 生效（与 Envoy 的 first-match 一致）。

**转发流程**

1. `DecodeHeaders` 匹配路由；无匹配 → 本地 404。
2. 写入 `ctx.RouteMeta`，回填 `StreamInfo` 的 route/vhost。
3. 若请求无 body，立即 `forward`；否则在 `DecodeData(endStream=true)` 时 `forward`。
4. `forward`：
   - 查 cluster；不存在 → 503；
   - 计算超时（路由超时或默认 15s）；
   - 解析重试策略；
   - 循环尝试：`PickHost` → 构造上游请求 → `host.RoundTrip`；
   - 5xx/连接失败按策略重试；
   - 成功则拷贝状态码、响应头、body、trailer，回填 `StreamInfo`；
   - 失败按 502/504/最后一次 5xx 返回本地响应。
5. 响应头处理：移除 hop-by-hop、应用路由的响应头增删、加 `X-Envoy-Upstream-Service-Time`。

**上游请求构造**

- 复制并清理下游 header：删除 hop-by-hop、`Content-Length`、`Host`。
- 应用路由的 `request_headers_to_add/remove`。
- 追加 `X-Forwarded-For`、`X-Forwarded-Proto`、`X-Forwarded-Host`、`X-Envoy-Attempt-Count`。
- 用 `url.ParseRequestURI` 保留 path/query；`prefix_rewrite` 只替换路径前缀。
- `Host` 头：路由 `host_rewrite` 优先，否则保留原始 authority。
- `net/http.Request.Write` 以 origin-form 写到上游 socket。

**重试语义（基础版）**

- `retry_on` 支持 `5xx`、`connect-failure`、`reset`、`retriable-status-codes`（当前按 5xx 处理）。
- `num_retries` 控制额外尝试次数。
- `per_try_timeout` 为每次尝试单独设置超时。
- 未实现：重试预算、退避、`x-envoy-retry-on` 请求头覆盖、幂等性判断、重试优先级。

**对应 Envoy**：`source/common/router/*`、`source/extensions/filters/http/router/*`。

---

### 4.7 上游集群：`pkg/upstream`

这是组件最多的包，内部再分为 ClusterManager、Cluster、Host、LoadBalancer、HealthChecker、ConnPool。

#### 4.7.1 ClusterManager

**职责**

- 按名字管理 Cluster 的增删改查。
- 为 Router 提供 `Get(name)`。
- 为 Admin 提供 `Snapshot()`。
- 更新时原子替换，并关闭旧 cluster。

```go
type Manager struct { /* map[string]*Cluster */ }

func NewManager(root *stats.Scope) *Manager
func (m *Manager) AddOrUpdate(cfg config.Cluster) error
func (m *Manager) Get(name string) *Cluster
func (m *Manager) Snapshot() []ClusterSnapshot
func (m *Manager) Close()
```

**对应 Envoy**：`source/common/upstream/cluster_manager_impl.*`、`envoy/upstream/cluster_manager.h`。

#### 4.7.2 Cluster

**职责**

- 持有一组 Host、负载均衡器、统计、健康检查器。
- `PickHost` 只从 healthy host 中选；全部不健康返回 nil。
- 支持 `STATIC` 与 `STRICT_DNS`（启动时解析一次）。
- 维护 membership 指标。

```go
func NewCluster(cfg config.Cluster, root *stats.Scope) (*Cluster, error)
func (c *Cluster) PickHost(ctx *LBContext) *Host
func (c *Cluster) Snapshot() ClusterSnapshot
func (c *Cluster) Close()
```

**实现要点**

- `NewCluster` 把 `load_assignment.endpoints[].lb_endpoints[]` 展平成 Host 列表。
- 每个 Host 独立连接池、独立统计前缀：`cluster.<name>.host.<addr>.`。
- `membership_total`、`membership_healthy` 为 Gauge。
- `Close` 先停健康检查，再关闭所有 host 连接池。

#### 4.7.3 Host

**职责**

- 表示一个上游地址。
- 维护健康状态、活跃请求数、连接池、host 级统计。
- `RoundTrip` 是 Router 访问上游的唯一入口。

```go
type Host struct {
    Address  string
    Weight   uint32
    Metadata map[string]string
}

func (h *Host) Healthy() bool
func (h *Host) SetHealthy(bool)
func (h *Host) ActiveRequests() int64
func (h *Host) RoundTrip(ctx context.Context, req *nethttp.Request) (*nethttp.Response, error)
```

**统计**

- `upstream_cx_total`、`upstream_cx_connect_fail`
- `upstream_rq_total`、`upstream_rq_error`、`upstream_rq_active`、`upstream_rq_time`

#### 4.7.4 LoadBalancer

**职责**

- 从 healthy host 列表中选择一个。

```go
type LoadBalancer interface {
    Name() string
    ChooseHost(hosts []*Host, ctx *LBContext) *Host
}
```

**已实现**

- `ROUND_ROBIN`：原子计数轮询。
- `RANDOM`：均匀随机。
- `LEAST_REQUEST`：随机取两个不同 host，选活跃请求更少的（power-of-two-choices）。

**未实现**：权重、locality、priority、一致性哈希、ring hash、maglev。

**对应 Envoy**：`source/common/upstream/load_balancer_impl.*`、`envoy/upstream/load_balancer.h`。

#### 4.7.5 HealthChecker

**职责**

- 每个 cluster 的每种健康检查配置启动一组 goroutine，周期性检查每个 host。
- 支持 HTTP GET（2xx 健康）和 TCP connect。
- 维护连续成功/失败计数，达到 `healthy_threshold` / `unhealthy_threshold` 后翻转状态。
- 更新 `membership_healthy` 和健康检查统计。

```go
type healthChecker struct { /* cluster, cfg, states map[*Host]*hostHealthState */ }
func newHealthChecker(cluster *Cluster, cfg config.HealthCheck) *healthChecker
func (h *healthChecker) start()
func (h *healthChecker) stop()
```

**统计**：`health_check.attempt`、`health_check.success`、`health_check.failure`。

**简化点**：静态 host 初始为 healthy；Envoy 主动健康检查通常初始为 unhealthy。多健康检查器共享同一 host 状态时，阈值计数目前是每个检查器独立维护的。

**对应 Envoy**：`source/common/upstream/health_checker_impl.*`、`envoy/upstream/health_checker.h`。

#### 4.7.6 HTTP/1.1 连接池

**职责**

- 每个 Host 一个池，限制最大连接数。
- 复用 keep-alive 连接；连接过期或不可复用则关闭。
- 一次请求独占一条连接（HTTP/1.1 无多路复用）。
- 上下文取消时通过 `SetDeadline` 打断阻塞读写。

**实现结构**

```go
type connPool struct {
    address string
    cfg     PoolConfig

    idle  chan *pooledConn // 空闲连接
    slots chan struct{}    // 并发/总连接配额
}

func (p *connPool) roundTrip(ctx context.Context, req *nethttp.Request) (*nethttp.Response, error)
```

**流程**

1. `slots <- struct{}{}` 申请配额（带 ctx 取消）。
2. 从 `idle` 取连接；超过 idle timeout 则关闭重拨。
3. 无空闲则 `net.Dialer.DialContext`。
4. 设置连接 deadline；写入请求；`http.ReadResponse`。
5. 读完整 body（为了确定性归还连接）。
6. `resp.Close == false` 且池未关闭 → 放回 `idle`；否则关闭并释放配额。

**未实现**：HTTP/2 多路复用、连接预热、每连接最大请求数、连接池排队指标、TLS。

**对应 Envoy**：`source/common/http/conn_pool_base.*`、`envoy/http/conn_pool.h`。

#### 4.7.7 Outlier Detection

当前未实现。预留位置在 `Cluster`：可以在 `RoundTrip` 失败后调用 `outlierDetector.ReportFailure(host)`，在健康检查/定时器里做 eject。对应 Envoy `source/common/upstream/outlier_detection_impl.*`。

---

### 4.8 访问日志：`pkg/accesslog`

**职责**

- 每个请求结束后输出一行日志。
- 支持文件或 stdout。
- 支持 Envoy 风格命令操作符子集。

**与谁对接**

- 上游：HCM 在响应完成后调用 `Sink.Log`。
- 下游：`os.File` / `os.Stdout`。

**关键接口**

```go
type Sink interface {
    Log(info *streaminfo.StreamInfo, requestHeaders, responseHeaders HeaderMap)
    Close() error
}

func NewSinks(cfgs []config.AccessLogConfig) ([]Sink, error)
```

**支持的操作符**

- `%START_TIME%`、`%REQUEST_ID%`、`%PROTOCOL%`
- `%REQ(:METHOD)%`、`%REQ(:PATH)%`、`%REQ(:AUTHORITY)%`、`%REQ(Header-Name)%`
- `%RESP(Header-Name)%`
- `%RESPONSE_CODE%`、`%RESPONSE_FLAGS%`、`%DURATION%`
- `%BYTES_RECEIVED%`、`%BYTES_SENT%`
- `%UPSTREAM_HOST%`、`%UPSTREAM_CLUSTER%`、`%UPSTREAM_ATTEMPTS%`
- `%DOWNSTREAM_REMOTE_ADDRESS%`、`%DOWNSTREAM_LOCAL_ADDRESS%`
- `%ROUTE_NAME%`、`%VIRTUAL_HOST%`

**实现要点**

- 解析格式串为 literal + command 段。
- Header 查找大小写不敏感。
- 文件 sink 自动创建父目录，追加写，互斥保护。
- `Close` 由进程退出时交给 OS；当前 `server` 未显式关闭 sink（无关键资源泄漏，文件会在进程结束时关闭）。

**对应 Envoy**：`source/common/access_log/*`、`envoy/access_log/access_log.h`。

---

### 4.9 统计：`pkg/stats`

**职责**

- 提供线程安全的 Counter、Gauge、Histogram。
- 按 scope 组织命名，如 `http.ingress_http.downstream_rq_total`、`cluster.backend.upstream_rq_time`。
- 供 Admin `/stats` 导出。

**关键接口**

```go
type Registry struct { /* maps */ }
func NewRegistry() *Registry
func (r *Registry) Scope(prefix string) *Scope
func (r *Registry) Snapshot() []Metric

type Counter struct{ /* atomic */ }
type Gauge struct{ /* atomic */ }
type Histogram struct{ /* mutex + count/sum/min/max */ }
```

**命名约定**

- Listener：`listener.<name>.downstream_cx_*`
- HCM：`http.<stat_prefix>.downstream_rq_*`
- Router：`http.<stat_prefix>.router.upstream_rq_*`
- Cluster：`cluster.<name>.*`
- Host：`cluster.<name>.host.<sanitized-addr>.*`
- TCP Proxy：`tcp.<stat_prefix>.*`

**简化点**：Histogram 只保留 count/sum/min/max，没有分桶和百分位；没有 stats sink/flush 线程。

**对应 Envoy**：`source/common/stats/*`、`envoy/stats/*`。

---

### 4.10 管理面：`pkg/admin`

**职责**

- 独立 HTTP server，提供运行时观测和排空信号。
- 通过回调依赖注入，避免 `admin` 反向依赖数据面包。

**端点**

| 端点 | 说明 |
|---|---|
| `/ready` | LIVE / DRAINING；draining 时 503 |
| `/stats` | 所有指标 JSON |
| `/clusters` | cluster/host/健康状态快照 |
| `/listeners` | listener 快照与活跃连接数 |
| `/config_dump` | bootstrap + 当前运行时快照 |
| `/server_info` | 版本、uptime、node、状态 |

**关键接口**

```go
type Dependencies struct {
    Address    string
    Ready      func() bool
    Stats      func() any
    Clusters   func() any
    Listeners  func() any
    ConfigDump func() any
    ServerInfo func() any
}

func New(deps Dependencies) *Server
func (s *Server) Start() error
func (s *Server) Close(ctx context.Context) error
```

**实现要点**

- `http.Server` + `ServeMux`。
- JSON 输出带缩进。
- `Shutdown` 使用带超时的 context。

**对应 Envoy**：`source/server/admin/*`、`envoy/server/admin.h`。

---

### 4.11 动态配置：`pkg/xds`（预留）

**职责**

- 定义 xDS 资源类型、版本化缓存、Watcher/Client 接口。
- 未来接入 ADS 或独立 LDS/CDS/RDS/EDS 订阅。

**关键接口**

```go
type TypeURL string
const (
    ListenerType TypeURL = "type.googleapis.com/envoy.config.listener.v3.Listener"
    ClusterType  TypeURL = "type.googleapis.com/envoy.config.cluster.v3.Cluster"
    RouteType    TypeURL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"
    EndpointType TypeURL = "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment"
)

type Update struct {
    TypeURL   TypeURL
    Version   string
    Resources []Resource
    Err       error
}

type Watcher interface { OnUpdate(Update) }

type Client interface {
    Watch(typeURL TypeURL, names []string, watcher Watcher) (cancel func(), err error)
    Close() error
}
```

**当前实现**

- `Cache`：内存版本化资源存储，供测试和未来 ADS 桥接。
- 没有 gRPC、没有增量 xDS、没有 ACK/NACK。

**未来接入方式**

1. 实现 `xds.Client`（基于 `google.golang.org/grpc` + Envoy `DiscoveryRequest/Response`）。
2. 新增 `pkg/xds/lds`、`cds`、`rds`、`eds` 适配器：把 proto 转成 `config.*` DTO 或直接构造运行时对象。
3. `server` 在收到更新时调用 `listener.Manager.AddOrUpdate` / `Remove`、`upstream.Manager.AddOrUpdate` / `Remove`、`router.Provider` 热替换。
4. 需要版本号、nonce、资源名过滤、连接重连、初始资源等待（warmup）。

**对应 Envoy**：`source/common/config/*`、`source/common/upstream/cds_api_impl.*`、`source/common/listener_manager/lds_api.*`、`source/common/router/rds_impl.*`。

---

### 4.12 TCP Proxy：`pkg/filter/network/tcpproxy`

**职责**

- 作为网络过滤器，把下游 TCP 流量转发到指定 cluster 的 host。
- 支持首字节懒连接、半关闭、空闲超时、统计。

**与谁对接**

- 上游：`network.FilterManager`。
- 下游：`upstream.Manager` / `Cluster` / `Host`，以及原始 `net.Conn`。

**关键接口**

```go
type Config struct {
    StatPrefix  string
    Cluster     string
    IdleTimeout config.Duration
}

func New(cfg Config, cm *upstream.Manager, registry *stats.Registry) network.FilterFactory
```

**实现要点**

- `OnNewConnection` 只计数，不立即连接上游。
- 第一次 `OnData` 时：
  - 通过 cluster 选 host；
  - `net.DialTimeout` 建立上游连接；
  - 启动 `readLoop`，把上游数据通过 `callbacks.Write` 写回下游。
- 下游数据直接写上游；`endStream` 时对 `*net.TCPConn` 调 `CloseWrite`，保留半关闭语义。
- `OnDestroy` 关闭上游、关闭下游。
- 当前未使用 upstream 的 TCP 连接池；每个下游连接对应一个上游连接。后续可扩展 `pkg/upstream` 的 TCP pool。

**对应 Envoy**：`source/extensions/filters/network/tcp_proxy/*`。

---

## 5. 关键流程

### 5.1 启动流程

```text
main
 ├─ config.Load(path)
 │   ├─ yaml.Unmarshal
 │   ├─ ApplyDefaults
 │   └─ Validate
 ├─ server.New(cfg)
 │   ├─ stats.NewRegistry
 │   ├─ upstream.NewManager
 │   ├─ for cluster: Manager.AddOrUpdate
 │   │   ├─ 解析 endpoint（STATIC / STRICT_DNS）
 │   │   ├─ 创建 Host + ConnPool
 │   │   └─ 启动 HealthChecker goroutine
 │   ├─ listener.NewManager
 │   ├─ for listener:
 │   │   ├─ buildListenerConfig
 │   │   │   └─ buildNetworkFilter
 │   │   │       ├─ HCM: decode config → router.Provider → HTTP filters → access log → hcm.New
 │   │   │       └─ TCP: decode config → tcpproxy.New
 │   │   └─ Manager.AddOrUpdate → net.Listen + accept goroutine
 │   └─ admin.New(deps)
 └─ server.Start
     └─ admin.Start (listener 已在 New 中开始 accept)
```

### 5.2 HTTP 请求流程

```text
client
  │ TCP
  ▼
listener.Listener.acceptLoop
  │ network.NewConnection(id)
  ▼
FilterChainManager.FindChain (默认链)
  │
  ▼
network.FilterManager.Run
  │ Read → OnData
  ▼
hcm.HCM.OnData
  │ 累积、parseRequest
  │ 创建 StreamInfo、Filter 实例
  ▼
http.RunDecode
  │ headers → data → trailers
  ▼
router.Filter.DecodeHeaders / DecodeData
  │ Provider.Match
  │ cluster.PickHost
  │ host.RoundTrip
  ▼
connPool.roundTrip
  │ dial / reuse → Request.Write → ReadResponse → read body
  ▼
router 回填 ctx.Response / StreamInfo
  │
  ▼
http.RunEncode（逆序）
  │
  ▼
hcm.encodeResponse
  │ FilterManager.Write → write filters → socket
  ▼
accesslog.Sink.Log + stats
  │
  └─ keep-alive ? 继续读 : close
```

### 5.3 TCP 请求流程

```text
client → Listener → FilterManager → tcpproxy.OnData
  ├─ 首次：cluster.PickHost → net.DialTimeout
  ├─ 下游→上游：conn.Write
  ├─ 上游→下游：readLoop → callbacks.Write → write filters → socket
  └─ EOF：CloseWrite / close
```

### 5.4 关闭与排空

```text
SIGINT / SIGTERM
  ▼
server.Shutdown
  ├─ draining = true（/ready 返回 503）
  ├─ listener.Manager.Drain(5s)
  │   ├─ 每个 Listener：ln.Close() 停止 accept
  │   ├─ 等待活跃连接 wg
  │   └─ 超时后强制关闭剩余连接
  ├─ upstream.Manager.Close
  │   ├─ 停止健康检查 goroutine
  │   └─ 关闭所有 host 连接池
  └─ admin.Close
```

### 5.5 健康检查流程

```text
Cluster.New
  └─ for health_checks:
       newHealthChecker → start
         └─ 每个 Host 一个 goroutine
              ├─ 立即检查一次
              └─ ticker(interval)
                   ├─ HTTP GET /path 或 TCP dial
                   ├─ 成功/失败计数
                   ├─ 达到阈值 → SetHealthy
                   └─ 更新 membership_healthy / stats
```

### 5.6 重试流程

```text
router.forward
  ├─ attempts = num_retries + 1
  ├─ 每次：
  │   ├─ cluster.PickHost
  │   ├─ buildUpstreamRequest（每次重新构造 body reader）
  │   ├─ per_try_timeout（可选）
  │   ├─ host.RoundTrip
  │   ├─ 连接失败且 retry_on 包含 connect-failure → 重试
  │   ├─ body 读失败且 retry_on 包含 reset → 重试
  │   └─ 5xx 且 retry_on 包含 5xx → 重试
  └─ 成功：回填响应；失败：502/504
```

---

## 6. 配置示例

完整示例见 `configs/bootstrap.yaml`。核心结构：

```yaml
node:
  id: go-voy-local
  cluster: go-voy

admin:
  address: 127.0.0.1:9901

static_resources:
  clusters:
    - name: backend
      type: STATIC
      lb_policy: ROUND_ROBIN
      connect_timeout: 1s
      idle_timeout: 60s
      max_connections: 512
      load_assignment:
        cluster_name: backend
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: 127.0.0.1
                      port_value: 8080
      health_checks:
        - timeout: 1s
          interval: 5s
          unhealthy_threshold: 3
          healthy_threshold: 2
          http_health_check:
            path: /healthz

  listeners:
    - name: http_ingress
      address: 0.0.0.0:10080
      filter_chains:
        - name: default
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                stat_prefix: ingress_http
                server_name: go-voy
                request_timeout: 15s
                max_request_bytes: 1048576
                route_config:
                  name: local_route
                  virtual_hosts:
                    - name: backend_vhost
                      domains: ["*"]
                      routes:
                        - name: backend_route
                          match:
                            prefix: "/"
                          route:
                            cluster: backend
                            timeout: 15s
                            retry_policy:
                              retry_on: "5xx,connect-failure"
                              num_retries: 2
                              per_try_timeout: 5s
                http_filters:
                  - name: envoy.filters.http.router
                access_log:
                  - name: envoy.access_loggers.file
                    typed_config:
                      path: logs/access.log
                      format: '...'
```

**typed_config 的分发**

- `config.FilterConfig.TypedConfig` 保留原始 YAML。
- `server.buildNetworkFilter` 根据 `name` 选择扩展，再 `Decode` 成对应结构：
  - HCM → `hcm.Config`
  - TCP Proxy → `tcpproxy.Config`
- HCM 内部再根据 `HTTPFilters[].name` 选择 HTTP filter：
  - `envoy.filters.http.router` → `router.NewFactory`

> 示例端口使用 `10080` 而不是 Envoy 文档常见的 `10000`，避免与本机可能占用 `127.0.0.1:10000` 的服务冲突。

### 6.1 TCP 代理配置

`configs/tcp-proxy.yaml` 展示了同一个 `backend` cluster 上的 L4 代理：

```yaml
listeners:
  - name: tcp_ingress
    address: 0.0.0.0:10081
    filter_chains:
      - name: default
        filters:
          - name: envoy.filters.network.tcp_proxy
            typed_config:
              stat_prefix: tcp_demo
              cluster: backend
              idle_timeout: 30s
```

运行：

```bash
go run ./cmd/govoy -c configs/tcp-proxy.yaml
curl http://127.0.0.1:10081/hello
```

---

## 7. 构建、运行与测试

### 7.1 构建

```bash
go build ./...
go build -o bin/govoy ./cmd/govoy
go build -o bin/backend ./examples/backend
```

### 7.2 运行

```bash
# 终端 1：启动示例上游（监听 127.0.0.1:8080）
go run ./examples/backend

# 终端 2：启动代理（监听 0.0.0.0:10080，admin 127.0.0.1:9901）
go run ./cmd/govoy -c configs/bootstrap.yaml

# 终端 3：验证
curl -v http://127.0.0.1:10080/hello
curl http://127.0.0.1:9901/ready
curl http://127.0.0.1:9901/clusters
curl http://127.0.0.1:9901/stats
```

预期：

```text
HTTP/1.1 200 OK
Content-Length: 83
Content-Type: text/plain; charset=utf-8
Date: ...
Server: go-voy
X-Envoy-Upstream-Service-Time: 1

hello from backend
method=GET
path=/hello
host=127.0.0.1:10080
request-id=00000001
```

### 7.3 测试

```bash
go test ./...
# 需要 CGO 的环境可追加竞态检测
go test -race ./...
```

当前测试覆盖：

- `pkg/hcm`：HTTP/1 请求解析（headers、Content-Length、chunked、不完整请求）、响应序列化。
- `pkg/router`：域名/路径/Header 匹配、前缀重写、上游请求构造、hop-by-hop 清理。
- `pkg/upstream`：RoundRobin、Random、LeastRequest。
- `pkg/config`：Bootstrap 解析、默认值、重复 cluster 校验、Duration 解析。

### 7.4 Admin 端点

```bash
curl http://127.0.0.1:9901/ready
curl http://127.0.0.1:9901/stats
curl http://127.0.0.1:9901/clusters
curl http://127.0.0.1:9901/listeners
curl http://127.0.0.1:9901/config_dump
curl http://127.0.0.1:9901/server_info
```

---

## 8. 与 Envoy 的差异

| 维度 | Envoy | go-voy 当前实现 | 影响 / 后续 |
|---|---|---|---|
| 线程模型 | 主线程 + 多个 worker event loop，per-worker 连接 | goroutine-per-connection，共享 ClusterManager | 简单；高连接数下调度的确定性不如 Envoy；Phase 3 可做 shard worker |
| 缓冲区 | 零拷贝切片、watermark、流控 | `[]byte` 缓冲，整包读写 | HTTP 大 body 内存占用高；Phase 2 流式化 |
| HTTP 协议 | HTTP/1、HTTP/2、HTTP/3、WebSocket | HTTP/1.0、HTTP/1.1 | 不支持多路复用和 TLS；Phase 4 |
| HTTP Filter | 异步、可暂停、可注入、watermark | 同步、整包、Stop/Continue | 无法实现 WAF/限流等需要暂停的过滤器；Phase 2 |
| 路由 | RDS、加权集群、shadow、direct response、redirect、hash policy | 静态路由、单 cluster、基础重试 | 功能子集；Phase 3 |
| 负载均衡 | 权重、locality、priority、ring hash、maglev、subset | RR/Random/LeastRequest | 无权重和多级优先级；Phase 3 |
| 健康检查 | 多种类型、事件日志、被动检查 | HTTP/TCP 主动检查 | 无 outlier detection；Phase 3 |
| 连接池 | HTTP/1、HTTP/2、HTTP/3、混合池、连接网格 | HTTP/1.1 池 | 每连接串行请求；Phase 4 |
| xDS | ADS、增量、SotW、ACK/NACK、warmup | 接口 + 内存 Cache | 静态配置；Phase 2 |
| TLS | 完整 transport socket 体系 | 无 | Phase 4 |
| 统计 | scope/tag、sink、flush、Prometheus | 内存 registry + JSON | 无指标导出器；Phase 5 |
| 管理面 | 大量端点、profiling、config dump | 6 个只读端点 | Phase 5 |
| 热重启 | 共享内存热重启 | 无 | 非目标 |
| 扩展机制 | C++ 动态扩展、WASM、dynamic modules | Go 编译期 switch 注册 | 简单；可改为注册表 |

**为什么这样取舍**

- Go 的标准库 `net/http` 和 goroutine 模型适合快速搭出正确的数据面；先保证路由、连接池、健康检查、观测这些“代理骨架”正确，再逐步替换成流式/多路复用实现。
- 组件接口按 Envoy 命名和职责划分，后续替换某一层（例如把 HCM 的缓冲编解码换成流式状态机）不会影响 router/upstream。

---

## 9. 演进路线

### Phase 2：流式 HTTP 与动态路由

- HCM 改为边读边解析、边转发；引入 `FilterDataStatus::StopIterationAndWatermark` 类似的暂停/恢复。
- 请求/响应 body 使用 `io.Reader` / `io.Writer` 流，不再整包 `[]byte`。
- Router 支持 `direct_response`、`redirect`、`weighted_clusters`、`hash_policy`。
- RDS：`router.Provider` 支持热替换；HCM 的 `rds` 字段接入。

### Phase 3：xDS 与集群治理

- 实现 ADS gRPC client：`DiscoveryRequest` / `DiscoveryResponse`、nonce、version、ACK/NACK、重连。
- LDS/CDS/RDS/EDS 适配到 `config.*` DTO。
- Cluster 支持权重、locality、priority、subset、outlier detection、circuit breakers。
- Listener 支持 filter chain match（SNI/ALPN/destination port）。

### Phase 4：HTTP/2、TLS、WebSocket

- HTTP/2 帧层与连接池多路复用；`Host` 支持 h2 pool。
- TLS transport socket：下游 listener TLS、上游 cluster TLS、SNI、证书校验。
- WebSocket / CONNECT 升级支持。

### Phase 5：可观测性与运维

- Prometheus/StatsD sink；直方图分桶与百分位。
- Access log 更多操作符、JSON 格式、gRPC access log。
- Admin：`/config_dump` 分段、`/runtime`、`/hot_restart_version`、pprof。
- 分布式追踪（OpenTelemetry）。

### Phase 6：生产化

- Worker shard / 连接迁移 / 过载保护。
- 连接池排队、熔断、限流、重试预算。
- 基准测试、内存/GC 调优、优雅重启。
- 安全：请求走私防护、header 大小限制、TLS 最佳实践。

---

## 10. 扩展指南

### 10.1 新增 Network Filter

1. 在 `pkg/filter/network/<name>` 实现：

```go
type Filter struct{ network.PassThroughFilter }
func (f *Filter) OnNewConnection() network.FilterStatus
func (f *Filter) OnData(*buffer.Buffer, bool) network.FilterStatus
func (f *Filter) OnWrite(*buffer.Buffer, bool) network.FilterStatus
func (f *Filter) OnDestroy()
```

2. 提供 `New(cfg, deps...) network.FilterFactory`。
3. 在 `server.buildNetworkFilter` 增加 `case "<filter name>"`，解码 typed config。
4. 在 `configs/bootstrap.yaml` 的 `filters[]` 引用。

### 10.2 新增 HTTP Filter

1. 在 `pkg/filter/http/<name>` 实现 `voyhttp.StreamFilter`，嵌入 `voyhttp.PassThroughFilter`。
2. 提供 `NewFactory(...) voyhttp.FilterFactory`。
3. 在 `server.buildHCM` 的 HTTP filter switch 中注册。
4. HCM 的 `http_filters` 列表决定顺序；router 通常放最后。

### 10.3 新增 LoadBalancer

1. 在 `pkg/upstream/loadbalancer.go` 实现 `LoadBalancer`。
2. 在 `NewLoadBalancer` 增加策略名。
3. 在 `config.Validate` 允许该 `lb_policy`。

### 10.4 新增 Access Logger

1. 实现 `accesslog.Sink`。
2. 在 `NewSinks` 增加 `cfg.Name` 分支并解码 typed config。
3. 如需异步写，可在 Sink 内部加 channel + worker。

### 10.5 接入 xDS

1. 实现 `xds.Client`（gRPC ADS）。
2. 在 `server` 启动时创建 client，注册 LDS/CDS/RDS watcher。
3. 收到 `Update` 后：
   - LDS：`listener.Manager.AddOrUpdate/Remove`；
   - CDS：`upstream.Manager.AddOrUpdate/Remove`；
   - RDS：替换 `router.Provider`（需要 HCM 持有可替换的 provider 引用）；
   - EDS：`Cluster` 增加 `UpdateHosts`。
4. 注意资源版本、warmup、失败回退和连接排空。

---

## 11. 已知限制与待办

- [ ] HCM 整包缓冲，不支持大 body 流式转发。
- [ ] HTTP/1.1 响应序列化未处理 `101 Switching Protocols`。
- [ ] `max_requests_per_connection` 配置未生效。
- [ ] `STRICT_DNS` 只在启动时解析，没有周期刷新。
- [ ] 连接池没有 pending queue 指标和连接数上限的等待超时。
- [ ] 健康检查初始状态为 healthy，与 Envoy 默认不同。
- [ ] 多健康检查器共享 host 时阈值计数独立。
- [ ] 访问日志 sink 未在 `server.Shutdown` 中显式关闭。
- [ ] `config_dump` 直接序列化 YAML Node，输出较冗长。
- [ ] 没有 TLS、HTTP/2、HTTP/3、WebSocket、gRPC 代理。
- [ ] 没有 xDS/ADS、RDS、EDS、SDS。
- [ ] 没有 outlier detection、circuit breaking、rate limiting、WASM。
- [ ] 没有 worker shard 和连接迁移。

---

## 12. 参考资料

- Envoy 源码：`../envoy`
  - `envoy/network/filter.h`
  - `envoy/http/filter.h`
  - `envoy/upstream/cluster_manager.h`
  - `envoy/upstream/load_balancer.h`
  - `source/common/listener_manager/*`
  - `source/common/upstream/*`
  - `source/common/router/*`
  - `source/extensions/filters/network/http_connection_manager/*`
  - `source/extensions/filters/network/tcp_proxy/*`
- Envoy 官方文档：Life of a Request、Listener、HTTP connection management、Cluster manager、xDS。
