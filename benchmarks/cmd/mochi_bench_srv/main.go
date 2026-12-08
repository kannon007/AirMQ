package main

import (
	"flag"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18831", "TCP listen address")
	procs := flag.Int("procs", 0, "GOMAXPROCS limit (0 = default)")
	flag.Parse()

	if *procs > 0 {
		runtime.GOMAXPROCS(*procs)
	}

	caps := mqtt.NewDefaultServerCapabilities()
	caps.MaximumClientWritesPending = 16 * 1024

	srv := mqtt.New(&mqtt.Options{
		ClientNetReadBufferSize:  16 * 1024,
		ClientNetWriteBufferSize: 16 * 1024,
		SysTopicResendInterval:   0,
		Capabilities:             caps,
		Logger:                   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.AddHook(new(auth.AllowHook), nil); err != nil {
		log.Fatalf("mochi add allow hook failed: %v", err)
	}

	tcp := listeners.NewTCP(listeners.Config{
		ID:      "bench-tcp",
		Address: *addr,
	})
	if err := srv.AddListener(tcp); err != nil {
		log.Fatalf("mochi add tcp listener failed: %v", err)
	}

	if err := srv.Serve(); err != nil {
		log.Fatalf("mochi serve failed: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	_ = srv.Close()
}
