# AirMQ Examples

Self-contained examples demonstrating how to embed `github.com/kannon007/AirMQ/core` in pure Go (`CGO_ENABLED=0`).

## Available Examples

| Directory | Description | Run Command |
| :--- | :--- | :--- |
| `01_custom_auth` | Custom `OnConnect` credential check and `OnAuthorize` topic ACL enforcement (SUBSCRIBE & PUBLISH) over MQTT TCP wire frames | `go run ./examples/01_custom_auth` |
| `02_kafka_forwarding` | Streaming pipeline forwarding to a local mock Kafka wire TCP listener (`Mode A`) and custom in-process `Subscribe` forwarding (`Mode B`) | `go run ./examples/02_kafka_forwarding` |
| `03_data_validation` | Entry-point `OnPublish` payload schema & range validation hook (`DataValidatorHook`) | `go run ./examples/03_data_validation` |
| `04_pipeline_middleware` | Composable self-contained `Pipe` (`AuthProcessor`, `ValidateProcessor`, `TransformProcessor`, `ForwardProcessor`, custom `Processor`) | `go run ./examples/04_pipeline_middleware` |
| `05_iot_scenarios_bench` | **In-memory `Pipe.Execute` microbenchmark** across Smart Metering, Industrial Gateway, and V2X Telematics pipelines (does not measure full TCP/MQTT wire I/O) | `go run ./examples/05_iot_scenarios_bench` |

## Build All Examples

```bash
CGO_ENABLED=0 go build ./examples/...
```
