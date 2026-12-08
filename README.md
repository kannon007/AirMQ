# AirMQ

[![CI](https://github.com/kannon007/AirMQ/actions/workflows/ci.yml/badge.svg)](https://github.com/kannon007/AirMQ/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/kannon007/AirMQ/core.svg)](https://pkg.go.dev/github.com/kannon007/AirMQ/core)
[![Go Version](https://img.shields.io/badge/Go-1.26+%20|%20CGO__ENABLED=0-00ADD8.svg)](go.mod)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

AirMQ 是一个纯 Go（`CGO_ENABLED=0`）实现的 MQTT 3.1.1 / 5.0 消息代理服务器。它既可以编译为无外部依赖的单二进制独立运行，也可以通过 `github.com/kannon007/AirMQ/core` 直接嵌入现有 Go 服务中。

---

## 功能特性

- **MQTT 3.1.1 & 5.0 协议**：支持 QoS 0/1/2（含飞行窗口定时重传与重启恢复）、LWT 遗嘱与 `WillDelayInterval`、保留消息、共享订阅（`$share/{group}/{topic}`）、Topic Alias、消息与会话过期、`ReceiveMaximum` 流控、增强认证（`AUTH`）、`ResponseTopic`/`CorrelationData`、`NoLocal`、`RetainAsPublished`、`RetainHandling`、`SubscriptionIdentifier` 及服务端自动分配 ClientID。
- **多传输接入**：TCP（基于 `gnet/v2` epoll/IOCP）、TLS 1.2/1.3 与 mTLS（支持证书热加载）、WebSocket / WSS、MQTT over QUIC（UDP）。
- **零依赖持久化存储**：内置 `file`（默认，自研纯 Go 二进制 `FileStore`，CRC32 帧 `state.wal`/`state.snap` + 分段离线队列 `off_*.seg`）与 `memory` 两种后端，支持 `-sync-writes` 同步刷盘与 `-max-offline` 离线队列上限控制；全库仅 4 个直接外部依赖，静态编译后单二进制约 **10.2 MB**。
- **认证、ACL 与限流保护**：
  - 内置 `StaticAuthHook`：支持 `bcrypt` / SHA-256 / 常量时间密码校验，以及支持 `+`、`#`、`%c`（ClientID）、`%u`（Username）的有序主题 ACL 规则与热更新；
  - mTLS 客户端证书 CN / SANs 提取并透传至认证钩子；
  - HTTP Auth / ACL Webhook（`-auth-url` / `-acl-url`），带本地有界 TTL 缓存；
  - 全局与按源 IP 建连限流、单客户端发布限流、最大连接数、单会话最大订阅数、最大主题层级与最大报文大小限制。
- **P2P 集群**：支持静态配置或种子节点自动发现、HMAC-SHA256 握手鉴权、节点间 TLS/mTLS 加密、路由与保留消息同步、跨节点同 `ClientID` 踢线接管，以及跨节点 `$share` 协同单次投递。
- **数据桥接与转发规则（`pkg/pipeline`）**：内置纯 Go Wire 协议的 Kafka、Redpanda、NATS 驱动（支持 TLS、认证及按桥接独立的 `.seg` 磁盘落盘削峰与断路器恢复），支持按主题通配符配置转发规则。
- **运维与可观测性**：无 Web 前端依赖；内置 Prometheus `/metrics`、`/healthz`（存活）与 `/readyz`（就绪）HTTP 端点、`log/slog` 结构化日志（`text` / `json`），以及 `core.Broker` 程序化查询与管理接口。

---

## 快速开始

### 1. 编译与运行

```bash
# Linux / macOS
make build
./bin/airmq -addr "tcp://0.0.0.0:1883" -store file -data-dir ./data

# 或直接使用 go build
CGO_ENABLED=0 go build -o airmq ./cmd/broker
./airmq -version
```

```powershell
# Windows PowerShell
$env:CGO_ENABLED="0"; go build -o airmq.exe ./cmd/broker
.\airmq.exe -addr "tcp://0.0.0.0:1883" -store file -data-dir .\data
```

### 2. Docker 运行

```bash
make docker
docker run --rm -p 1883:1883 -p 8080:8080 airmq:dev \
  -addr "tcp://0.0.0.0:1883" -metrics-addr ":8080" -store memory
```

### 3. 常见启动场景

**TLS / mTLS（8883）、WSS（8443）与 QUIC（UDP 14567）**：

```bash
./bin/airmq \
  -addr "tcp://0.0.0.0:1883" \
  -tls-addr ":8883" -tls-cert ./certs/server.crt -tls-key ./certs/server.key \
  -tls-ca ./certs/ca.crt -tls-verify-client \
  -ws-addr ":8443" -ws-path "/mqtt" -ws-cert ./certs/ws.crt -ws-key ./certs/ws.key \
  -quic-enable -quic-addr ":14567" -quic-cert ./certs/quic.crt -quic-key ./certs/quic.key
```

**多节点集群（种子发现 + HMAC + 集群 TLS）**：

```bash
# Node 1（种子节点）
./bin/airmq -addr "tcp://0.0.0.0:1883" -data-dir ./data/node1 \
  -cluster-node node-1 -cluster-listen 127.0.0.1:19991 \
  -cluster-secret "replace-with-strong-secret" \
  -cluster-tls-cert ./certs/node1.crt -cluster-tls-key ./certs/node1.key -cluster-tls-ca ./certs/cluster-ca.crt

# Node 2（指向 Node 1 自动组网）
./bin/airmq -addr "tcp://0.0.0.0:1884" -data-dir ./data/node2 \
  -cluster-node node-2 -cluster-listen 127.0.0.1:19992 \
  -cluster-seeds 127.0.0.1:19991 \
  -cluster-secret "replace-with-strong-secret" \
  -cluster-tls-cert ./certs/node2.crt -cluster-tls-key ./certs/node2.key -cluster-tls-ca ./certs/cluster-ca.crt
```

**Kafka 数据桥接与 Prometheus / 健康探针**：

```bash
./bin/airmq \
  -addr "tcp://0.0.0.0:1883" \
  -metrics-addr ":8080" \
  -pipeline-enable -pipeline-sink kafka \
  -pipeline-kafka-brokers "127.0.0.1:9092" \
  -pipeline-topic "iot_telemetry" \
  -pipeline-spool-dir ./data/pipeline_spool
```

开启 `-metrics-addr`（或复用 `-ws-addr`）后提供以下 HTTP 端点：
- `GET /metrics`：Prometheus 指标
- `GET /healthz`：存活探针（`200 OK`）
- `GET /readyz`：就绪探针（正常运行 `200 OK`，停机排空期间 `503 Service Unavailable`）

---

## 作为 Go 库嵌入

```bash
go get github.com/kannon007/AirMQ
```

```go
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/kannon007/AirMQ/core"
)

func main() {
	broker, err := core.NewBroker(
		core.WithTCP(":1883"),
		core.WithMemoryStore(), // 持久化可替换为 core.WithFileStore("./data")
		core.WithMulticore(true),
		core.WithMaxConnections(10000),
		core.WithStaticAuth(core.StaticAuthConfig{
			AllowAnonymous: true,
			DefaultAllow:   true,
		}),
	)
	if err != nil {
		log.Fatalf("init broker: %v", err)
	}

	unsub, err := broker.Subscribe("sensors/#", 0, func(topic string, payload []byte) {
		log.Printf("recv topic=%s payload=%s", topic, string(payload))
	})
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	defer unsub()

	go func() {
		if err := broker.Start(); err != nil {
			log.Fatalf("broker exited: %v", err)
		}
	}()

	readyCtx, readyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readyCancel()
	if err := broker.WaitReady(readyCtx); err != nil {
		log.Fatalf("broker ready timeout: %v", err)
	}

	_ = broker.Publish("sensors/temp", []byte(`{"v":23.5}`), 0, false)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = broker.Stop(shutCtx)
}
```

除进程内 `Publish` / `Subscribe` 外，`core.Broker` 还提供中间件管道（`core.WithPipeline`）以及运行期查询与管理方法（`GetOverview`、`GetClients`、`KickClient`、`GetSubscriptions`、`GetBridges`、`UpdateBridge`、`GetRules`、`UpdateRule` 等），完整示例见 [examples/README.md](examples/README.md)。

---

## 配置说明

配置加载优先级：**默认值 < JSON 配置文件（`-config` / `AIRMQ_CONFIG`） < `AIRMQ_*` 环境变量 < 显式 CLI 参数**。

### JSON 配置文件示例（`airmq.json`）

```json
{
  "addr": "tcp://0.0.0.0:1883",
  "store": "file",
  "data_dir": "./data",
  "sync_writes": false,
  "max_offline": 10000,
  "metrics_addr": ":8080",
  "log_level": "info",
  "log_format": "json",
  "ip_rate": 50,
  "ip_burst": 100,
  "max_conns": 50000,
  "max_subs": 64,
  "max_topic_levels": 16,
  "max_packet_size": 4194304,
  "write_timeout": "5s",
  "shutdown_timeout": "10s",
  "static_auth": {
    "allow_anonymous": false,
    "default_allow": false,
    "users": [
      { "username": "sensor", "password": "replace-with-password-or-bcrypt-hash" }
    ],
    "rules": [
      { "username": "sensor", "action": "all", "topic": "devices/%c/#", "allow": true }
    ]
  }
}
```

```bash
AIRMQ_LOG_LEVEL=debug ./bin/airmq -config ./airmq.json
```

### CLI 参数与环境变量速查

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `-version` | - | `false` | 打印版本、Commit 与构建时间并退出 |
| `-config` | `AIRMQ_CONFIG` | `""` | JSON 配置文件路径 |
| `-addr` | `AIRMQ_ADDR` | `tcp://0.0.0.0:1883` | MQTT TCP 监听地址 |
| `-multicore` / `-reuseport` | `AIRMQ_MULTICORE` / `AIRMQ_REUSEPORT` | `true` / `false` | 多核 Reactor / `SO_REUSEPORT`（Linux） |
| `-store` | `AIRMQ_STORE` | `file` | 存储引擎：`file` / `memory` |
| `-data-dir` | `AIRMQ_DATA_DIR` | `./data` | `file` 存储引擎持久化数据目录 |
| `-sync-writes` / `-max-offline` | `AIRMQ_SYNC_WRITES` / `AIRMQ_MAX_OFFLINE` | `false` / `10000` | 同步 fsync 刷盘 / 单客户端离线消息上限（0 不限） |
| `-auth-url` / `-acl-url` | `AIRMQ_AUTH_URL` / `AIRMQ_ACL_URL` | `""` | HTTP 连接认证 / 主题 ACL Webhook |
| `-tls-addr` / `-tls-cert` / `-tls-key` | `AIRMQ_TLS_*` | `""` | MQTT over TLS 监听与证书 |
| `-tls-ca` / `-tls-verify-client` | `AIRMQ_TLS_CA` / `AIRMQ_TLS_VERIFY_CLIENT` | `""` / `false` | mTLS 客户端 CA 与强校验 |
| `-ws-addr` / `-ws-path` / `-ws-cert` / `-ws-key` | `AIRMQ_WS_*` | `""` / `/mqtt` | WebSocket / WSS 配置 |
| `-quic-enable` / `-quic-addr` / `-quic-cert` / `-quic-key` | `AIRMQ_QUIC_*` | `false` / `:14567` | MQTT over QUIC（UDP）配置 |
| `-cluster-node` / `-cluster-listen` | `AIRMQ_CLUSTER_NODE` / `AIRMQ_CLUSTER_LISTEN` | `""` | 集群节点 ID 与 RPC 监听地址 |
| `-cluster-peers` / `-cluster-seeds` / `-cluster-secret` | `AIRMQ_CLUSTER_*` | `""` | 静态节点、种子节点与 HMAC 密钥 |
| `-cluster-tls-cert` / `-cluster-tls-key` / `-cluster-tls-ca` | `AIRMQ_CLUSTER_TLS_*` | `""` | 集群节点间 TLS/mTLS 证书 |
| `-metrics-addr` | `AIRMQ_METRICS_ADDR` | `""` | `/metrics`、`/healthz`、`/readyz` 监听地址 |
| `-rate-limit-conn` / `-rate-limit-conn-burst` | `AIRMQ_RATE_LIMIT_CONN*` | `0` / `100` | 全局建连限流与突发容量 |
| `-ip-rate` / `-ip-burst` | `AIRMQ_IP_RATE` / `AIRMQ_IP_BURST` | `0` / `100` | 单 IP 建连限流与突发容量 |
| `-rate-limit-pub` / `-rate-limit-pub-burst` | `AIRMQ_RATE_LIMIT_PUB*` | `0` / `500` | 单客户端发布限流与突发容量 |
| `-max-conns` / `-max-subs` / `-max-topic-levels` | `AIRMQ_MAX_*` | `0` | 最大连接数、单会话最大订阅数、最大主题层级 |
| `-max-packet-size` | `AIRMQ_MAX_PACKET_SIZE` | `0` (4 MiB) | 认证后入站报文最大字节数 |
| `-write-timeout` / `-shutdown-timeout` | `AIRMQ_WRITE_TIMEOUT` / `AIRMQ_SHUTDOWN_TIMEOUT` | `5s` / `5s` | TLS/WS 写超时与优雅退出超时 |
| `-log-level` / `-log-format` | `AIRMQ_LOG_LEVEL` / `AIRMQ_LOG_FORMAT` | `info` / `text` | `log/slog` 级别与输出格式 |
| `-pipeline-*` | `AIRMQ_PIPELINE_*` | `false` | 数据桥接开关、Sink 类型与本地落盘参数 |

---

## 目录结构

```text
.
├── cmd/broker/          # 独立服务端入口（CLI、JSON/Env 配置、slog）
├── core/                # 嵌入式 Broker SDK（NewBroker、Publish/Subscribe、Pipe、管理查询 API）
├── pkg/
│   ├── protocol/        # MQTT 3.1.1 / 5.0 报文编解码与属性校验
│   ├── server/          # TCP (gnet)、TLS/mTLS、WebSocket/WSS、QUIC 与会话状态机
│   ├── session/         # 分片会话管理、飞行窗口、PacketID 位图分配器
│   ├── trie/            # 64 分片精确表 + 无锁 COW 通配符树与共享订阅轮询
│   ├── store/           # 零依赖 Memory / 二进制 FileStore 存储实现
│   ├── cluster/         # P2P 集群发现、RPC、路由/保留消息同步与跨节点踢线
│   ├── pipeline/        # 纯 Go Kafka/Redpanda/NATS Wire 驱动、规则引擎与磁盘削峰
│   ├── hook/            # 生命周期钩子与内置 StaticAuthHook
│   ├── plugin/auth_http/# HTTP Auth/ACL Webhook 插件
│   ├── limiter/         # 全局、单 IP 与单客户端令牌桶限流
│   └── metrics/         # Prometheus 指标与 /healthz /readyz 探针
├── examples/            # 嵌入、认证、校验与桥接示例
├── tools/               # 压测工具（bench）与回归套件（testsuite）
├── scripts/             # 自动化测试、集群验证与系统调优脚本
└── docs/                # 算法、校验设计与演进文档
```

---

## 选型定位与同机实测对比

### 1. 什么时候选 AirMQ，什么时候选其他方案

- **适合 AirMQ**：需要将 MQTT 3.1.1/5.0 Broker 直接嵌入 Go 业务服务（零额外运维进程、进程内直接收发消息），或在离线工业边缘环境部署一个 `CGO_ENABLED=0` 单二进制（约 10.2 MB，仅 4 个直接依赖），同时需要 QUIC、纯 Go Kafka/NATS 桥接与轻量 P2P 集群。
- **更适合 Mosquitto**：单机超低内存嵌入式 C 代理（如 64 MB 内存路由器），不需要 Go 嵌入、集群或 Kafka 桥接。
- **更适合 EMQX / NanoMQ**：需要成熟企业级 Web 控制台、数十种数据库/云服务开箱连接器、SQL 规则引擎或百万级连接商业支持。

### 2. 依赖与体积

| 指标 | 精简前（内嵌 Pebble + Badger） | 当前版本（内置零依赖 `FileStore`） |
| :--- | :---: | :---: |
| `go.mod` 模块总数 | 46 | **12（4 个直接依赖）** |
| `cmd/broker` 静态二进制（`-s -w`） | ~31 MB | **10.18 MB** |
| 嵌入示例二进制（`examples/01..04`） | ~29.4 MB | **9.48 ~ 9.52 MB** |

### 3. 同机实测对比（AirMQ vs Mochi-MQTT v2）

测试环境：Windows 11 x64，Intel Core i5-12450H（12 逻辑核），Go 1.26.0，`CGO_ENABLED=0`，Broker 固定 `GOMAXPROCS=6`，压测客户端固定 `GOMAXPROCS=6`，压测代码独立放在 [`benchmarks/`](benchmarks/) 子模块中。

**公平配置与测量口径**：
- **双端对齐配置**：AirMQ 开启 `core.WithStaticAuth(AllowAnonymous: true, DefaultAllow: true)` 与 16 KB `gnet` 读写缓冲；Mochi-MQTT v2 开启 `auth.AllowHook`、`ClientNetReadBufferSize/WriteBufferSize = 16 KB`、`MaximumClientWritesPending = 16384`、`SysTopicResendInterval = 0` 与静默日志。
- **消除压测端偏差与协调遗漏（Coordinated Omission）**：所有压测帧在计时循环外预编码并统一经 `bufio.Writer` 发送；通配符扇出拆分为“无节流峰值吞吐”与“定速稳态延迟（500 pub/s = 50,000 deliv/s，按计划发送时间 `t0 + i*interval` 打戳）”；QoS 1 在获取飞行窗口信号量 `sem` **之前**打戳，真实计入排队延迟。

| 测试项（128B 负载，内存模式） | AirMQ | Mochi-MQTT v2 (`v2.7.9`) | 说明 |
| :--- | :---: | :---: | :--- |
| 静态二进制体积（仅 TCP 压测服务） | 9.71 MB | 7.34 MB | AirMQ 同时包含 QUIC / TLS / WS / 集群能力 |
| 2,000 空闲订阅连接增量 RSS | **162.0 MB（82.95 KB/conn）** | 354.9 MB（181.71 KB/conn） | 双方统一 16 KB 缓冲；AirMQ 空闲会话懒分配位图与飞行队列，省内存 **2.2x** |
| QoS 0 点对点（50 对，Batch=1） | 165,933 msg/s | **167,628 msg/s** | 单帧即时刷出，双方基本持平 |
| QoS 0 点对点（50 对，Batch=32） | **1,572,372 msg/s** | 781,547 msg/s | 双缓冲合并写 + 64 分片精确表，约 **2.0x** |
| QoS 0 通配符扇出峰值（1→100，`bench/fanmax/+`） | **2,505,026 deliv/s** | 627,539 deliv/s | 无锁 COW 通配符树 + 共享编码广播，约 **4.0x** |
| 扇出稳态延迟（500 pub/s，CO-free P50 / P99 / P999） | 0.74 / **2.19 / 3.64 ms** | **0.70** / 9.00 / 19.00 ms | 50,000 deliv/s 稳态下 P99 低 **4.1x**、P999 低 **5.2x** |
| QoS 1 可靠往返（20 对，Inflight=64，CO 校正） | **107,638 msg/s**（P50 **7.53ms** / P99 **46.05ms**） | 75,355 msg/s（P50 20.15ms / P99 87.35ms） | 吞吐高 **1.43x**，CO 校正 P50 低 **2.7x** |

**AirMQ 持久化 `FileStore` QoS 1 实测**（`-store=file`，`CleanSession=false`，20 对 × 500 条，Inflight=64，128B，CO 校正）：

| 存储模式 | 吞吐（msg/s） | CO P50 / P99（ms） | 说明 |
| :--- | :---: | :---: | :--- |
| `FileStore`（`sync_writes=false`） | **90,718** | 9.18 / 32.78 | 持久会话与订阅状态写入 `state.wal`，在线 QoS 1 走内存飞行窗口 |
| `FileStore`（`sync_writes=true`） | **93,469** | 9.23 / 45.58 | 建连/订阅/退订及离线或保留消息落盘逐帧 `fsync` |

核心微基准（`go test -run=^$ -bench=. -benchmem ./pkg/trie ./pkg/store`，同机）：
- 精确主题匹配（`MatchBytes` / `Match`）：**20.5 ~ 24.7 ns/op**，**0 B/op，0 allocs/op**
- 通配符匹配（`MatchInto`）：**82.8 ~ 122.6 ns/op**，**0 B/op，0 allocs/op**
- `FileStore` 离线消息写入并弹出往返（含 CRC32 帧）：**20.9 µs/op**

**复现方式**：
```bash
# 在 Linux Docker 环境中一键复现 AirMQ vs Mochi-MQTT v2 vs Mosquitto 2.x（epoll 模式）
docker build -f benchmarks/Dockerfile -t airmq-bench .
docker run --rm airmq-bench
```

---

## 测试与压测

```bash
# 静态检查、全量单测与竞态检测
make vet
make test
make test-race

# 运行完整回归脚本（Linux / macOS）
./scripts/run_all_tests.sh
```

```powershell
# Windows 回归脚本（可加 -SkipBench 跳过压测）
.\scripts\run_all_tests.ps1 -SkipBench
```

压测工具与调优说明见 [scripts/README.md](scripts/README.md)，进程内处理器管道微基准可执行 `go run ./examples/05_iot_scenarios_bench`。

---

## 相关文档

- [核心算法与数据结构说明](docs/algorithms_and_data_structures.md)
- [消息校验架构设计](docs/schema_validation_design.md)
- [架构设计与依赖边界说明](docs/architecture_audit_and_roadmap.md)
- [示例程序说明](examples/README.md)
- [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md) · [变更日志](CHANGELOG.md)

## License

本项目采用 [Apache License 2.0](LICENSE) 开源协议。
