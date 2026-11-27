// Package core provides the embeddable, pure-Go (CGO_ENABLED=0) AirMQ MQTT broker facade.
//
// It wraps the underlying protocol, routing, persistence, clustering, rate-limiting,
// hook, and streaming pipeline packages behind an idiomatic Go API centered around
// [Broker] and functional [Option] builders.
//
// A Broker can run standalone inside any Go service with in-process [Broker.Publish]
// and [Broker.Subscribe] messaging, composable [Pipe] / [Processor] middleware,
// Prometheus telemetry, and dynamic data-bridge / rule management:
//
//	b, err := core.NewBroker(
//		core.WithTCP(":1883"),
//		core.WithMemoryStore(),
//	)
//	if err != nil {
//		log.Fatal(err)
//	}
//	go func() { _ = b.Start() }()
//	defer b.Stop(context.Background())
package core
