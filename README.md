# go-voy

一个参照 [Envoy](https://www.envoyproxy.io/) 组件划分实现的 Go L4/L7 代理骨架。当前阶段支持静态配置、HTTP/1.1、TCP 代理、路由、负载均衡、健康检查、访问日志和 Admin 管理面。

## 快速开始

```bash
# 终端 1：示例上游
go run ./examples/backend

# 终端 2：代理
go run ./cmd/govoy -c configs/bootstrap.yaml

# 终端 3：验证
curl http://127.0.0.1:10080/hello
curl http://127.0.0.1:9901/clusters
curl http://127.0.0.1:9901/stats
```

TCP 代理示例：

```bash
go run ./cmd/govoy -c configs/tcp-proxy.yaml
curl http://127.0.0.1:10081/hello
```

## 构建与测试

```bash
go build ./...
go test ./...
```

## 文档

组件职责、对接关系、实现细节和演进路线见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。

## 目录

```text
cmd/govoy                进程入口
configs/                 示例配置
examples/backend         示例上游
pkg/config               配置 DTO / 加载 / 校验
pkg/server               组件组装与生命周期
pkg/listener             Listener / FilterChain 管理
pkg/network              连接与网络过滤器链
pkg/http                 HTTP Filter 接口与执行
pkg/hcm                  HTTP Connection Manager
pkg/router               路由与转发
pkg/upstream             集群 / Host / LB / 健康检查 / 连接池
pkg/accesslog            访问日志
pkg/stats                指标
pkg/admin                管理面
pkg/xds                  xDS 接口占位
```
