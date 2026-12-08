package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/kannon007/AirMQ/core"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18830", "TCP listen address")
	procs := flag.Int("procs", 0, "GOMAXPROCS limit (0 = default)")
	storeType := flag.String("store", "memory", "storage engine: memory or file")
	dataDir := flag.String("data-dir", "", "data directory when -store=file")
	syncWrites := flag.Bool("sync-writes", false, "enable synchronous fsync writes for file store")
	flag.Parse()

	if *procs > 0 {
		runtime.GOMAXPROCS(*procs)
	}

	opts := []core.Option{
		core.WithTCP("tcp://" + *addr),
		core.WithMulticore(true),
		core.WithReusePort(true),
		core.WithStaticAuth(core.StaticAuthConfig{
			AllowAnonymous: true,
			DefaultAllow:   true,
		}),
	}
	if *storeType == "file" && *dataDir != "" {
		opts = append(opts, core.WithFileStore(*dataDir), core.WithSyncWrites(*syncWrites))
	} else {
		opts = append(opts, core.WithMemoryStore())
	}

	b, err := core.NewBroker(opts...)
	if err != nil {
		log.Fatalf("airmq init failed: %v", err)
	}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
		os.Exit(0)
	}()

	if err := b.Start(); err != nil {
		log.Fatalf("airmq start failed: %v", err)
	}
}
