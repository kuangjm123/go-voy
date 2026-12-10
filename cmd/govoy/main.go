// Command govoy runs the go-voy data plane.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/server"
)

func main() {
	// 读取启动时的-c参数，给configPath赋值，默认用bootstrap.yaml
	configPath := flag.String("c", "configs/bootstrap.yaml", "path to bootstrap YAML") //登记参数
	flag.Parse()                                                                       // 真正给configPath赋值
	//为什么要分两行：可以登记多个参数后，统一parse

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	srv, err := server.New(cfg) // 注册server
	if err != nil {
		log.Fatalf("build server: %v", err)
	}
	if err := srv.Start(); err != nil { //启动admin服务器
		log.Fatalf("start server: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM) //把ctr+c和sigterm信号绑定到了这个context上
	defer stop()                                                                           // 注销信号监听、释放资源
	<-ctx.Done()                                                                           // 当信号没触发时，这里被阻塞；被触发，执行后面的操作

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
	}
}
