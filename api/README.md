# api/aigw/v1

AI Gateway 的协议定义。三份文件分工：

| 文件 | 内容 |
|---|---|
| `resource.proto` | 纯 Delta ADS 唯一聚合资源载体 `govoy.aigw.v1.Resource`（封装 14 类细粒度资源 `oneof`） |
| `config.proto` | AI 策略、VirtualKey、RouteGroup、定价目录等配置载荷定义 |
| `report.proto` | `UsageReport` / `BillingEvent` 批量上报消息与 Ingest gRPC Service |

控制面与数据面交互契约见 [`docs/CONTROL_PLANE_INTERACTION.md`](../docs/CONTROL_PLANE_INTERACTION.md)。

## 生成物入库

`.pb.go` **提交进仓库**，不在 CI 里临时生成。原因：

- 消费方 `go build` 不需要安装 buf/protoc；
- 协议变更在 code review 里可见；
- 只有生成物入库，"重新生成后零 diff" 才有意义。

修改 proto 时，proto 与生成物必须在**同一个提交**里。

## 工具链

| 工具 | 版本 | 安装 |
|---|---|---|
| buf | 1.76.0 | `go install github.com/bufbuild/buf/cmd/buf@v1.76.0` |
| protoc-gen-go | v1.36.6 | `go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6` |
| protoc-gen-go-grpc | 1.5.1 | `go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1` |

`buf.gen.yaml` 使用 `local:` 插件，因此上面三个二进制必须在 `PATH` 里
（默认是 `$(go env GOPATH)/bin`）。不需要单独安装 `protoc`。

## 常用命令

改完 proto 后只需要记住一条命令：

```bash
go generate ./api/...
```

它会从模块根目录执行 `buf generate`（入口在 `tools/gen`），与当前所在
目录无关，重复执行零 diff。

其余是显式校验，按需或交给 CI：

```bash
buf lint                              # proto 风格
buf breaking --against '.git#branch=main'  # 破坏性变更
go build ./...                        # 生成代码可编译
go test ./...                         # 契约/回归测试
```

`buf generate` 仍然可以直接用，但它依赖调用时的工作目录，所以日常只走
`go generate ./api/...`。

## 目录与 package 的对应关系

proto package 是 `govoy.aigw.v1`，但文件放在 `api/aigw/v1/`，目录与
package 不严格对应。这是有意为之：生成路径由 `go_package` 决定
（`go-voy/api/aigw/v1`），不想让 Go import 路径跟着 proto 目录走。
`buf.yaml` 因此关闭了 `PACKAGE_DIRECTORY_MATCH`。

其余 lint 例外（枚举前缀、service 后缀、批量消息复用）也都在
`buf.yaml` 里逐条写了理由，不要静默放宽。
