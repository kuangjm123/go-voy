# M1-A 实现方案：SotW ADS client、ACK/NACK、重连、每类型状态与 fake ADS 测试服务器

> 状态：方案已评审待实施
> 日期：2026-12-11
> 关联：`docs/ISTIO_AI_GATEWAY_DESIGN.md` §5（ADS 配置平面）、§11（M1 验收）、
> `docs/AIGW_M0_DECISIONS.md`（协议契约已冻结）、`api/aigw/v1/`（M0 已交付的 proto 与契约测试）
>
> 范围对应设计文档 §11 M1 的第一颗子弹：
> “实现 SotW ADS client、ACK/NACK、重连、每类型状态和 fake ADS 测试服务器”。

---

## 1. 范围与非目标

本方案**只做协议层**：client 状态机、fake server、测试矩阵。
RDS/CDS 解码成运行时对象、动态 RouteProvider、warming/last-known-good 的
coordinator 属于 M1 的第二、三颗子弹。但本方案必须把 **Applier 契约**定义好，
让后续子弹即插即用。

| 做 | 不做（后续子弹） |
|---|---|
| gRPC 拨号、双向流、退避重连 | RDS/CDS proto → 内部 DTO 的解码 |
| 每类型 (version, nonce, warming) 状态机 | 动态 RouteProvider、ClusterManager 热更新 |
| ACK / NACK（应用成功才 ACK） | coordinator 的依赖图与原子切换 |
| 订阅变更（`resource_names` 更新） | `/ready` 接线（本方案提供 `Ready()` 供其消费） |
| fake ADS 测试服务器（bufconn） | AI 自定义资源的业务语义 |
| 指标 + 状态快照（admin 形状先定） | |

**交付判据**：协议状态机被 ~14 个场景测试钉死；fake server 可被后续所有阶段
复用；用真实 go-control-plane `SnapshotCache` 服务端做一次 interop 对表。

---

## 2. 依赖与包结构

```bash
go get github.com/envoyproxy/go-control-plane/envoy@latest   # Envoy v3 proto（独立 module）
go get github.com/envoyproxy/go-control-plane@latest         # SnapshotCache / sotw server（interop 测试用）
```

```text
pkg/xds/xds.go            保持现状：无 gRPC 依赖，TypeURL/Cache 留给静态路径
pkg/xds/ads/
  client.go               dial、流循环、退避重连、单 sender 纪律
  state.go                每类型订阅状态 + ACK/NACK 决策
  config.go               Config（node、地址、TLS、超时、订阅、必需类型）
  metrics.go              xds.* 指标（scope 前缀模拟 label）
  fake/
    server.go             脚本化 fake ADS server（仅测试 import，不进生产二进制）
```

依赖方向：`ads` → `pkg/xds`（复用 `TypeURL` 类型）+ envoy proto + grpc；
**不知道** router/upstream/hcm/aigw 的任何存在。这是设计文档 §4 依赖方向的
具体化。

---

## 3. 核心契约（本方案最重要的一张接口图）

现有 `pkg/xds.Watcher.OnUpdate(Update)` 无返回值，**表达不了 NACK**，所以
新契约放在 `pkg/xds/ads`，不动 `pkg/xds`（server 接线子弹再清理旧接口）：

```go
package ads

// Subscription 是一个 type_url 的订阅规格。Names 为空 = wildcard。
type Subscription struct {
    TypeURL  xds.TypeURL
    Names    []string
    Required bool // 参与 Ready() 判定；RDS/CDS 必需，AI 资源后续按配置
}

// MessageFactory 为已知 TypeURL 返回空消息；nil = 该类型未注册。
// client 用它把 Any 解成 typed message 并按 xDS 约定读取 name 字段。
type MessageFactory func(typeURL xds.TypeURL) proto.Message

// Resource 是解包后的一条资源：wire 原文 + 解码结果 + 提取出的资源名。
type Resource struct {
    Name    string        // proto 反射读 name 字段（Envoy 与我们的自定义资源同约定）
    Raw     *anypb.Any    // 原始字节，供 admin/config_dump 脱敏展示
    Message proto.Message // factory 解出的 typed message
}

// Applier 由 coordinator 实现（M1 第三颗子弹）。client 对内容零业务理解。
type Applier interface {
    // Apply 安装某类型的权威全量集合（SotW：缺席即删除）。
    // nil  → client 发 ACK；
    // err  → client 发 NACK；实现必须保证 err 路径不触碰已生效配置。
    Apply(typeURL xds.TypeURL, version string, resources []Resource) error
}
```

**分工边界**（避免两层抢职责）：

| 检查 | 谁做 | 结果 |
|---|---|---|
| `resp.TypeUrl` 未订阅 | client | 忽略 + 计数（不断流） |
| `Any.TypeUrl != resp.TypeUrl` | client | NACK `type_url_mismatch` |
| factory 未注册 / unmarshal 失败 / 无 name 字段 | client | NACK 具体原因 |
| 资源名重复 | client（用提取出的 name） | NACK `duplicate_name` |
| 引用不合法、编译失败 | Applier | NACK applier 原因 |
| 版本号语义 | 谁都不解释 | `version_info` 是 opaque 字符串 |

> 设计文档 §5.3 的“Watcher.OnUpdate 不足以表达 nonce 和 apply 结果，应替换为
> 能向 ADS client 返回 apply 结果的内部契约”——上面的 `Applier` 就是那个契约。

---

## 4. 每类型状态机

```go
type subState struct {
    spec         Subscription
    ackVersion   string   // 最后一次成功应用的版本；NACK 后保持不变
    latestNonce  string   // 最近一次响应的 nonce；重连时清空
    warming      bool     // 收到但依赖未齐（M1 第三颗子弹消费）
    lastNACK     string   // 脱敏原因，供 admin
    appliedAt    time.Time
    firstACKDone bool     // InitialFetchTimeout 的判据
}
```

状态转移（全部由 coordinator goroutine 串行执行，禁止并发改）：

```text
收到 resp(T, v, n, resources):
  未订阅 T            → 计数忽略
  wire 校验失败        → NACK: version=ackVersion, nonce=n, error_detail
  Apply(T, v, res)=err → NACK 同上；ackVersion 不动；active 配置不动
  Apply=nil           → ackVersion=v; latestNonce=n; firstACKDone=true
                        → ACK: version=v, nonce=n

订阅变更 SetResourceNames(T, names):
  → spec.names=names; 发 Request{version=ackVersion, nonce="", names}
    （新流/订阅变更不复用 nonce）

流断开:
  → latestNonce=""（全部类型）; 保留 ackVersion
  → backoff(指数 + jitter) 后重连，重发订阅
  → 绝不向 Applier 发“空集合”来清配置 —— last-known-good 由 Applier 持有
```

三条铁律写进注释和测试：

1. **应用成功才 ACK**；
2. **NACK 时 version 永远是上次 ACK 值**；
3. **重连丢 nonce 留 version**。

---

## 5. goroutine 模型

```text
Run(ctx)                       ← 外层循环：拨号 → runStream → 退避重连
  └─ runStream
       ├─ receiver goroutine    只做 Recv + 入有界 inbox(32)
       └─ loop（coordinator）    唯一允许 Send 的地方
            select { resp <- inbox | control <- setNames/Close | errCh | ctx.Done }
```

- **单 sender 单 receiver**：gRPC 流的硬约束，`-race` 下违反立刻炸。
- inbox 满 = 配置流出现积压 → **主动断流重连**（配置不允许丢一条响应后假装
  同步），计数 `xds.inbox_overflow_total`。
- receiver 里不做 decode/apply；慢 apply 不阻塞心跳。
- shutdown：`ctx` 取消 → 两个 goroutine 都要可退出（测试断言无泄漏）。
- 重连退避：`base=1s`，×2 封顶 30s，`±20%` jitter——否则所有副本同一时刻重连。

---

## 6. Config 与 client 形状

```go
type Config struct {
    Node        *corev3.Node      // id/cluster/metadata
    Address     string            // aigw-control-plane:18010
    Creds       credentials.TransportCredentials // nil=insecure（仅测试）；生产从本地 bootstrap 加载
    Subs        []Subscription
    Applier     Applier
    Factory     MessageFactory
    Required    []xds.TypeURL     // Ready() 的判定集
    InitialFetchTimeout time.Duration // 0→15s：超时未首 ACK 则 Ready()=false 但继续重试
    InboxSize   int               // 0→32
    BackoffBase, BackoffMax time.Duration
}

func New(cfg Config, registry *stats.Registry) *Client
func (c *Client) Run(ctx context.Context) error
func (c *Client) SetResourceNames(t xds.TypeURL, names []string) // SDS/RDS 动态订阅，内部走 control channel
func (c *Client) Ready() bool        // 所有 Required 类型 firstACKDone && 无 warming
func (c *Client) StateSnapshot() []SubStateSnapshot // admin 用：type/version/nonce/warming/lastNACK
func (c *Client) Close()
```

指标（`pkg/stats` 无 label，用 scope 前缀模拟）：

```text
xds.connected (gauge)         xds.reconnect_total
xds.<t>.ack_total             xds.<t>.nack_total
xds.<t>.warming (gauge)       xds.inbox_overflow_total
```

`version` 是 opaque 字符串不能进 gauge——`last_ack_version` 只出现在
`StateSnapshot()`（admin 输出），不进指标。

---

## 7. fake ADS server（`pkg/xds/ads/fake`）

本子弹的关键交付物，后续所有阶段（coordinator、SDS、AI 资源）都靠它测试：

```go
func New(t testing.TB) *Server                    // bufconn + grpc.Server，自动清理
func (s *Server) ClientConn(ctx context.Context) (*grpc.ClientConn, error)

// 脚本化控制
func (s *Server) Push(typeURL, version string, msgs ...proto.Message)   // Any 包装 + nonce 自增 "n1","n2"...
func (s *Server) PushRaw(typeURL, version string, anys ...*anypb.Any)   // 构造 type_url 不匹配等非法场景
func (s *Server) KillStream()                     // 服务端主动断流（模拟控制面重启）
func (s *Server) SetPushDelay(d time.Duration)    // 控制时序/warming 场景

// 观测
func (s *Server) Node() *corev3.Node
func (s *Server) Requests() []RequestRecord       // 全部 DiscoveryRequest（type/version/nonce/names/err）
func (s *Server) Acks() []AckRecord               // {Type, Version, Nonce, NACK bool, Error}
func (s *Server) WaitACK(t testing.TB, typeURL, version string)   // 阻塞等对应 ACK（带超时）
func (s *Server) WaitRequestCount(t testing.TB, n int)
```

实现要点：

- `StreamAggregatedResources` 每条流两个 goroutine：一个读请求并记录，一个
  从 push channel 写响应；**支持重连后的新流**（旧流关闭后，后续 Push 落到
  当前活跃流）。
- nonce 用进程内原子计数，确定性输出。
- 用 bufconn（`google.golang.org/grpc/test/bufconn`），不起真端口，测试可并行。

**再加一个 interop 测试**（强烈建议）：同一套 client 场景对着 go-control-plane
的 `SnapshotCache + sotw server`（真实服务端实现）跑一遍。设计文档 §9 说
参考控制面就用这套，提前对表能消灭“只对自写 fake 成立”的假绿。

---

## 8. 测试矩阵（每条对应 M1 验收句）

| # | 测试 | 断言 | 对应验收 |
|---|---|---|---|
| 1 | `TestInitialSubscriptionShape` | 每类型一条 Request：带 node、version/nonce 为空、RDS 有 names、CDS 空（wildcard） | 协议正确性 |
| 2 | `TestACKEchoesVersionAndNonce` | `Requests()` 里 ACK 的 version+nonce 与 Push 完全一致 | ACK 语义 |
| 3 | `TestNACKKeepsLastACKVersion` | 坏 Any → ACK 记录 version=旧值、nonce=坏响应、error_detail 非空 | “非法 Any 产生 NACK，不破坏 active 配置” |
| 4 | `TestApplyErrorIsNACKNotCrash` | Applier 返回 error → NACK；之后推好配置仍能 ACK | 同上 |
| 5 | `TestDuplicateResourceNamesNACK` | 同名两条 → NACK | “重复资源名产生 NACK” |
| 6 | `TestReconnectKeepsVersionDropsNonce` | KillStream 后新流请求：version=上次 ACK、nonce 为空；**Applier 全程未收到空集合** | “断连重连不清空当前配置” |
| 7 | `TestBackoffAndJitter` | 重连间隔递增且有抖动；上限 30s | 重连 |
| 8 | `TestReadyGatedByRequiredTypes` | 只推 CDS 不推 RDS → `Ready()==false`；推齐 → true | warming/readiness 预演 |
| 9 | `TestInitialFetchTimeout` | 必需类型无响应 → 超时后 Ready()=false，client 仍在重试 | 同上 |
| 10 | `TestSetResourceNamesEmitsRequest` | 调用后 server 收到新 names 的 Request，version=当前 ACK | SDS/RDS 动态订阅预演 |
| 11 | `TestUnsubscribedTypeIgnored` | 未订阅 type_url 的响应：计数、不断流、不发 ACK | 健壮性 |
| 12 | `TestInboxOverflowReconnects` | Applier 阻塞超过 inbox 容量 → 断流重连而非丢响应 | 背压纪律 |
| 13 | `TestShutdownNoLeak` | Close 后两 goroutine 退出（`-race` + 等待组） | 生命周期 |
| 14 | `TestInteropWithGoControlPlane` | 场景 2/3/6 对 SnapshotCache server 重放 | 控制面对表 |

全部跑 `go test -race ./pkg/xds/...`；并入 `tools/gate` 的 `go test ./...`。

---

## 9. 实现顺序（每步独立可构建、可 review）

| 步 | 内容 | 规模 | 依赖 | 状态 |
|---|---|---|---|---|
| 1 | `go get` 两个 module；`ads` 包骨架 + 契约类型（无逻辑，只编译） | ~80 行 | — | ✅ 完成 |
| 2 | **fake server 先行**（测试驱动）：实现 + 自身冒烟测试 | ~200 行 | 1 | ✅ 完成 |
| 3 | client 主干：dial/subscribe/recv/ACK，场景 1–2 变绿 | ~200 行 | 2 | ✅ 完成 |
| 4 | NACK 路径 + wire 校验 + 错误脱敏，场景 3–5 | ~80 行 | 3 | ✅ 完成 |
| 5 | 重连 + backoff/jitter + nonce 重置，场景 6–7 | ~70 行 | 4 | ✅ 完成 |
| 6 | `SetResourceNames` + `Ready()` + initial fetch timeout + 状态快照，场景 8–10 | ~100 行 | 5 | ✅ 完成 |
| 7 | metrics + inbox 溢出重连 + shutdown 泄漏测试，场景 11–13 | ~80 行 | 6 | ✅ 完成 |
| 8 | interop 测试（go-control-plane SnapshotCache），场景 14 | ~150 行 | 7 | ✅ 完成 |

实施中沉淀的两个协议事实，供 coordinator 阶段参考：

1. **go-control-plane v0.15 的 SotW server 在新流上总会重投全量集合**：新流 =
   新 subscription 对象，`ReturnedResources()` 为空，即使 version 匹配也会把
   全量集合重发一次。因此 Applier 必须幂等（同内容重复 apply 无副作用），
   "重启后零重推"不是可依赖的语义。
2. **NACK 会被 go-control-plane 立即重推**：version 不匹配触发同步 re-push，
   坏配置会形成 NACK/re-push 风暴。数据面不因风暴断连（已验证），但控制面
   需要限速/告警；M0 决策里的"NACK 风暴保护"在参考控制面侧落地。

合计约 1000 行（含测试）。每步一个 commit；`tools/gate` 全程保持绿色。

---

## 10. 待拍板的决策

1. **自写薄 client vs 直接用 go-control-plane 的 `pkg/client`**。
   *推荐自写*：约 350 行，换来三个 `pkg/client` 给不了的东西——apply 成功才
   ACK（要挂我们的 coordinator）、自定义 TypeURL 的 MessageFactory、NACK
   错误面完全受控。interop 测试保证不与生态脱节。
2. **Any 解码归属**：client 用 `MessageFactory` 解出 typed message 并提取
   name（推荐，重复名检查成为可能）vs 原样把 `Any` 丢给 Applier。
3. **旧 `pkg/xds.Client/Watcher`**：本子弹不动（静态路径还在用），server
   接线子弹里删。若现在就删，需要同步改 `pkg/server` 的构建路径，范围扩大。
4. **TLS**：本子弹 `Creds` 注入 + insecure 仅测试可用；证书文件加载放在
   `pkg/istio/config.go`（本地 bootstrap，设计文档 §8.2），还是砍到 M2？
   *推荐现在只做注入，文件加载随 server 接线一起做。*
5. **`/ready` 接线**：本子弹只提供 `Ready()`；把它挂进
   `admin.Dependencies.Ready` 属于第三颗子弹（warming/last-known-good）。

---

## 附：SotW ADS 协议速查

```text
/envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources

DiscoveryRequest{
  node            节点身份（首次请求必带）
  type_url        一条请求只描述一个类型
  resource_names  空 = wildcard；RDS 填 route name；SDS 填 secret 名
  version_info    请求方向 = 我最后一次成功应用的版本（opaque 字符串）
  response_nonce  回显被 ACK/NACK 的响应的 nonce
  error_detail    仅 NACK 时填，脱敏
}

DiscoveryResponse{ type_url, version_info, nonce, resources[](*Any 全量集合) }

SotW：resources 是该节点该类型的权威全量集合，缺席即删除，没有增量。
warming 不是协议字段，是客户端自己的跨类型依赖状态。

三条铁律：应用成功才 ACK；NACK 时 version 保持上次 ACK 值；重连丢 nonce 留 version。
```
