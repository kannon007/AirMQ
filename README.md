# AirMQ: 极速轻量纯 Go 工业级分布式 MQTT Broker

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.26+%20(CGO__ENABLED%3D0)-00ADD8.svg)](go.mod)
[![CI](https://github.com/kannon007/AirMQ/actions/workflows/ci.yml/badge.svg)](https://github.com/kannon007/AirMQ/actions/workflows/ci.yml)
[![Pipe.Execute Microbench](https://img.shields.io/badge/Pipe.Execute%20Microbench-6.27M%2Fs-success.svg)](examples/05_iot_scenarios_bench)
[![AI Skill: mqtt-core](https://img.shields.io/badge/AI%20Skill-mqtt--core-orange.svg)](.agents/skills/mqtt-core/SKILL.md)

**AirMQ** 是基于社区成熟 Reactor 网络引擎（`gnet/v2`，支持 Linux epoll / Windows IOCP）研发的高性能纯 Go（`CGO_ENABLED=0`）无头工业级分布式 MQTT 消息代理服务器与可嵌入式内核库（`github.com/kannon007/AirMQ/core`）。完整支持 **MQTT 3.1.1** 与 **MQTT 5.0** 协议标准，内置纯 Go Kafka / Redpanda / NATS 二进制 Wire 协议流式数据桥接与多桥接转发规则引擎、内置 `StaticAuthHook`、HTTP Auth/ACL 插件以及多存储引擎热插拔（Memory / Pebble / BadgerDB）。

---

## 🚀 核心架构与技术创新

* **极致主题路由匹配（ART + Lock-Free COW）**：自适应基数树 + Token Interning 字典压缩 + 读写无锁 Fast-Path，实测精确匹配达 **~8,210 万次匹配/秒 (`12.18ns/op`, 0 堆分配)**。
* **硬件级 O(1) 报文分配（65536 位图 + CPU TZCNT 指令）**：8KB 固化连续内存，利用现代 CPU 硬件单指令 `bits.TrailingZeros64` 瞬间找出空闲 PacketID，杜绝动态 Map 分配与哈希冲突。
* **缓存行对齐无伪共享环形队列（Cache-Line Padded Sharded RingBuffer）**：每个队列分片显式物理填充至 **128 字节**（覆盖双 64B Cache Line / 硬件预取边界），100% 消除跨核 CPU 伪共享颠簸（False Sharing），配合 $2^n$ 掩码运算（`hash & mask`）高效分片。
* **零拷贝扇出与对象池复用（`sync.Pool` + 共享编码切片）**：QoS 0 消息按协议版本（MQTT 3.1.1 / 5.0）单次编码共享下发给所有订阅者；`recordPool`、`bufferPool`、`messagePool`、`contextPool` 与 `quicBufferPool` 全链路复用缓冲切片，大幅降低 GC 压力。
* **Zero-Alloc 裸流线缆旁路推流**：针对高吞吐 QoS 0 遥测消息，直接通过网络字节流裸分发，跳过结构体构建与二次序列化，高并发压测支持 **0.0000% 消息丢失**。
* **纯 Go 多引擎持久化与会话/订阅恢复**：
  * **Pebble (推荐默认)**：CockroachDB 自研纯 Go LSM-Tree，免 CGO，支持离线消息、保留消息（Retained）、持久化会话（Session）及订阅关系（Subscriptions）跨重启完整恢复，支持 `-sync-writes` 与 `-max-offline` 队列上限控制。
  * **BadgerDB**：基于 WiscKey 键值分离 LSM-Tree，后台自动定时执行 ValueLog GC，同样支持 `-sync-writes` 与 `-max-offline`。
  * **Memory**：极速纯内存存储，适合边缘设备或无持久化要求的超低延迟网关。
* **MQTT 3.1.1 & 5.0 完整支持**：QoS 0/1/2 严格 4 步握手 (Exactly-Once)、LWT 遗嘱消息与遗嘱延迟 (`WillDelayInterval`)、主题别名 (`TopicAlias`)、消息过期 (`MessageExpiryInterval`)、订阅标识符 (`SubscriptionIdentifier`)、共享订阅 (`$share/{group}/{topic}`)、增强型认证 (`AUTH`)、请求-响应 (`ResponseTopic` / `CorrelationData`)、NoLocal、RetainHandling、服务端自动分配 ClientID、26+ 种强类型属性与完整 Reason Codes。
* **安全认证与多维度防线**：
  * **内置 `StaticAuthHook` (`core.WithStaticAuth`)**：支持 bcrypt / SHA-256 / 常量时间密码比对与可原子热更新的有序主题 ACL 规则（支持 `+`、`#`、`%c`、`%u`）；
  * **mTLS 证书身份提取 (CN + SANs)**：在 TLS 双向认证握手后自动提取客户端叶证书 `CommonName` 与 `DNSNames`/`URIs` SANs 写入 `ClientContext`；
  * **HTTP Auth/ACL Webhook (`auth_http`)**：支持 `-auth-url` 与 `-acl-url` 分离配置与本地有界 TTL 缓存；
  * **全链路过载保护**：全局与按源 IP 连接速率限流（`-ip-rate`/`-ip-burst`）、发布速率限流、最大连接数（`-max-conns`）、最大订阅数（`-max-subs`）、最大主题层级（`-max-topic-levels`）及最大报文长度（`-max-packet-size`）。
* **下一代 MQTT over QUIC (UDP 传输支持)**：支持 RFC 9000 QUIC 传输层协议；具备 **0-RTT 极速握手**、**多路复用无队头阻塞**、以及在 4G/5G/Wi-Fi 网络漫游时 **连接无感迁移 (Connection Migration)**。
* **分布式网状集群 (P2P Cluster Mesh)**：私有高效二进制 RPC，支持 `-cluster-secret` HMAC-SHA256 握手鉴权与 `-cluster-tls-*` 集群节点 TLS/mTLS 加密通信，按需动态广播路由订阅变更、保留消息同步与跨节点客户端踢除（Session Takeover）。
* **可观测性与云原生探针**：`/metrics` Prometheus 指标、`/healthz` 存活探针、`/readyz` 就绪探针，以及基于 stdlib `log/slog` 的结构化日志（`-log-level`、`debug`/`info`/`warn`/`error` 与 `-log-format`、`text`/`json`）。

> 💡 **底层深度解析**：关于内存布局、缓存行对齐、位图与基数树的具体实现原理，详见 [《AirMQ 核心算法与数据结构深度解析》](docs/algorithms_and_data_structures.md)。

---

## 📦 架构分层与核心依赖库 (`github.com/kannon007/AirMQ/core`)

本项目采用纯净的纯 Go 分层解耦架构，支持将 Broker 内核直接作为 Go 依赖嵌入至外部微服务中，或编译为无头单二进制独立服务运行：

```mermaid
flowchart TD
    subgraph Core ["github.com/kannon007/AirMQ/core (独立无头 MQTT Broker 内核 SDK)"]
        BrokerEngine["core.NewBroker(opts...) & Telemetry APIs"]
        InProcessPubSub["进程内通信: Publish() / Subscribe('#', callback)"]
        PipeEngine["自洽处理器管道: Pipe / Match / Process"]
    end

    subgraph Runtime ["pkg/ 核心引擎与网络层"]
        Transport["多协议监听器: TCP / TLS / WS & WSS / QUIC"]
        RouterSession["ART+COW 路由 / 会话与飞行窗口 / 存储 (Memory, Pebble, Badger)"]
        Integration["数据集成: 纯 Go Kafka/Redpanda/NATS Wire Sinks + RuleEngine + Spooler"]
        ClusterMetrics["P2P Cluster Mesh (PEX/SWIM/HMAC/TLS) + Prometheus /metrics /healthz /readyz + Limiter"]
    end

    Core --> Runtime
```

* **`core` (`import "github.com/kannon007/AirMQ/core"`)**：核心 MQTT Broker 引擎与嵌入式 SDK。外部 Go 服务无需启动任何独立控制台，即可直接实例化启动 Broker，通过 `broker.Subscribe("#", 0, handler)` / `broker.Publish(...)` 进行进程内通信，并调用 `broker.GetOverview()`、`GetClients()`、`GetRules()`、`GetBridges()` 等方法获取实时遥测与治理状态；
* **`pkg/*`**：纯 Go (`CGO_ENABLED=0`) 模块化基础设施，涵盖协议编解码 (`pkg/protocol`)、路由树 (`pkg/trie`)、会话管理 (`pkg/session`)、持久化存储 (`pkg/store`)、传输与服务端 (`pkg/server`)、流式管道与规则引擎 (`pkg/pipeline`)、集群网格 (`pkg/cluster`)、Prometheus 指标与探针 (`pkg/metrics`)、令牌桶限流 (`pkg/limiter`) 与认证钩子 (`pkg/hook`, `pkg/plugin/auth_http`)；
* **`cmd/broker`**：纯 Go 静态编译的单二进制独立服务端入口。

### 嵌入式开发示例 (直接引入 `github.com/kannon007/AirMQ/core`)

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/kannon007/AirMQ/core"
)

func main() {
	// 1. 初始化纯净的纯 Go Broker（内置 StaticAuthHook 与防过载保护）
	broker, err := core.NewBroker(
		core.WithTCP(":1883"),
		core.WithMemoryStore(), // 或 core.WithPebbleStore("./data") / core.WithBadgerStore("./badger_data")
		core.WithMulticore(true),
		core.WithMaxConnections(10000),
		core.WithStaticAuth(core.StaticAuthConfig{
			AllowAnonymous: true,
			DefaultAllow:   true,
		}),
	)
	if err != nil {
		log.Fatalf("初始化 Broker 失败: %v", err)
	}

	// 2. 业务服务直接订阅全量 MQTT 消息 (支持 # / + 通配符)
	unsub, err := broker.Subscribe("#", 0, func(topic string, payload []byte) {
		log.Printf("[业务服务收到消息] 主题: %s, 数据: %s", topic, string(payload))
	})
	if err != nil {
		log.Fatalf("订阅失败: %v", err)
	}
	defer unsub()

	// 3. 在后台启动网络监听
	go func() {
		if err := broker.Start(); err != nil {
			log.Fatalf("Broker 运行异常: %v", err)
		}
	}()

	// 4. 业务服务可直接向 Broker 进程内极速发布消息
	_ = broker.Publish("control/commands", []byte(`{"action":"sync"}`), 0, false)

	time.Sleep(10 * time.Second)
	_ = broker.Stop(context.Background())
}
```

---

## 🛠️ 快速上手

### 1. 编译构建与容器交付

```bash
# Windows PowerShell
$env:CGO_ENABLED="0"; go build -o broker.exe ./cmd/broker

# Linux / macOS
CGO_ENABLED=0 go build -o broker ./cmd/broker

# 使用 Makefile 构建 / 验证 / 打包 Docker 镜像
make build
make test
make docker
```

`Dockerfile` 采用多阶段静态构建（`CGO_ENABLED=0` + `gcr.io/distroless/static:nonroot`），支持通过 `--build-arg VERSION=...` 注入版本信息；`-version` 标志可输出当前构建的 `Version`、`Commit` 与 `BuildDate`：

```bash
./broker -version
```

### 2. 配置方式（CLI 参数、JSON 配置文件与 `AIRMQ_*` 环境变量）

配置优先级为：**默认值 < JSON 配置文件 (`-config` / `AIRMQ_CONFIG`) < `AIRMQ_*` 环境变量 < 显式 CLI 参数**。

JSON 配置文件示例（`airmq.json`）：

```json
{
  "addr": "tcp://0.0.0.0:1883",
  "store": "pebble",
  "pebble_dir": "./pebble_data",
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
      { "username": "sensor", "password": "secret" }
    ],
    "rules": [
      { "username": "sensor", "action": "all", "topic": "devices/%c/#", "allow": true }
    ]
  }
}
```

```powershell
# 通过 JSON 配置文件启动，并用环境变量覆盖日志级别
$env:AIRMQ_LOG_LEVEL="debug"
.\broker.exe -config .\airmq.json
```

### 3. 全量 CLI 参数与对应环境变量 (`AIRMQ_*`)

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `-version` | - | `false` | 输出版本、Commit 与构建时间并退出 |
| `-config` | `AIRMQ_CONFIG` | `""` | JSON 配置文件路径 |
| `-addr` | `AIRMQ_ADDR` | `tcp://0.0.0.0:1883` | MQTT TCP 监听地址 |
| `-multicore` | `AIRMQ_MULTICORE` | `true` | 启用 gnet 多核 Reactor 事件循环 |
| `-reuseport` | `AIRMQ_REUSEPORT` | `false` | 启用 `SO_REUSEPORT` (Linux) |
| `-store` | `AIRMQ_STORE` | `pebble` | 存储引擎：`memory` / `pebble` / `badger` |
| `-pebble-dir` | `AIRMQ_PEBBLE_DIR` | `./pebble_data` | Pebble 数据目录 |
| `-badger-dir` | `AIRMQ_BADGER_DIR` | `./badger_data` | BadgerDB 数据目录 |
| `-sync-writes` | `AIRMQ_SYNC_WRITES` | `false` | 开启 Pebble/Badger 同步 fsync 刷盘 |
| `-max-offline` | `AIRMQ_MAX_OFFLINE` | `10000` | 单客户端离线消息队列上限（0 表示不限） |
| `-auth-url` | `AIRMQ_AUTH_URL` | `""` | HTTP 连接认证 Webhook URL |
| `-acl-url` | `AIRMQ_ACL_URL` | `""` | HTTP 主题 ACL 鉴权 Webhook URL |
| `-tls-addr` / `-tls-cert` / `-tls-key` | `AIRMQ_TLS_*` | `""` | MQTT over TLS 监听与服务端证书/私钥 |
| `-tls-ca` / `-tls-verify-client` | `AIRMQ_TLS_CA` / `AIRMQ_TLS_VERIFY_CLIENT` | `""` / `false` | mTLS 客户端 CA 与强校验开关（自动提取 CN + SANs） |
| `-ws-addr` / `-ws-path` | `AIRMQ_WS_ADDR` / `AIRMQ_WS_PATH` | `""` / `/mqtt` | WebSocket 监听地址与路径 |
| `-ws-cert` / `-ws-key` | `AIRMQ_WS_CERT` / `AIRMQ_WS_KEY` | `""` | WSS (WebSocket over TLS) 证书与私钥 |
| `-quic-enable` / `-quic-addr` / `-quic-cert` / `-quic-key` | `AIRMQ_QUIC_*` | `false` / `:14567` | MQTT over QUIC (UDP) 监听配置 |
| `-cluster-node` / `-cluster-listen` | `AIRMQ_CLUSTER_NODE` / `AIRMQ_CLUSTER_LISTEN` | `""` | 集群节点 ID 与 RPC 监听地址 |
| `-cluster-peers` / `-cluster-seeds` / `-cluster-secret` | `AIRMQ_CLUSTER_*` | `""` | 静态节点、动态 PEX 种子与 HMAC-SHA256 密钥 |
| `-cluster-tls-cert` / `-cluster-tls-key` / `-cluster-tls-ca` | `AIRMQ_CLUSTER_TLS_*` | `""` | 集群节点间 TLS/mTLS 加密证书配置 |
| `-metrics-addr` | `AIRMQ_METRICS_ADDR` | `""` | Prometheus `/metrics` 与 `/healthz` `/readyz` HTTP 地址 |
| `-rate-limit-conn` / `-rate-limit-conn-burst` | `AIRMQ_RATE_LIMIT_CONN*` | `0` / `100` | 全局每秒建连限制与突发容量 |
| `-ip-rate` / `-ip-burst` | `AIRMQ_IP_RATE` / `AIRMQ_IP_BURST` | `0` / `100` | 单源 IP 每秒建连限制与突发容量 |
| `-rate-limit-pub` / `-rate-limit-pub-burst` | `AIRMQ_RATE_LIMIT_PUB*` | `0` / `500` | 单客户端每秒发布消息限流与突发容量 |
| `-max-conns` / `-max-subs` / `-max-topic-levels` | `AIRMQ_MAX_*` | `0` | 最大并发连接数、单会话最大订阅数、最大主题层级 |
| `-max-packet-size` | `AIRMQ_MAX_PACKET_SIZE` | `0` (4MB) | 认证后入站 MQTT 报文最大字节数 |
| `-write-timeout` / `-shutdown-timeout` | `AIRMQ_WRITE_TIMEOUT` / `AIRMQ_SHUTDOWN_TIMEOUT` | `5s` / `5s` | TLS/WS 写超时与优雅退出超时 |
| `-log-level` / `-log-format` | `AIRMQ_LOG_LEVEL` / `AIRMQ_LOG_FORMAT` | `info` / `text` | `log/slog` 级别 (`debug`/`info`/`warn`/`error`) 与格式 (`text`/`json`) |
| `-pipeline-*` | `AIRMQ_PIPELINE_*` | `false` | 流式管道开关、Sink (`kafka`/`redpanda`/`nats`/`stdout`/`mock`) 与削峰参数 |

### 4. 启动模式示例

#### 模式 A：生产推荐 —— Pebble LSM-Tree 持久化存储
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" -store=pebble -pebble-dir="./pebble_data" -multicore=true
```

#### 模式 B：TLS 1.2/1.3 与 mTLS 双向认证 (8883)
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -tls-addr=":8883" `
             -tls-cert="./certs/server.crt" `
             -tls-key="./certs/server.key" `
             -tls-ca="./certs/ca.crt" `
             -tls-verify-client=true
```

#### 模式 C：MQTT over WebSocket / WSS (8083)
```powershell
# 明文 WS
.\broker.exe -addr "tcp://0.0.0.0:1883" -ws-addr=":8083" -ws-path="/mqtt"

# 加密 WSS
.\broker.exe -addr "tcp://0.0.0.0:1883" -ws-addr=":8443" -ws-path="/mqtt" -ws-cert="./certs/ws.crt" -ws-key="./certs/ws.key"
```

#### 模式 D：去中心化集群自发现与集群 TLS (PEX + HMAC + TLS)
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -pebble-dir "./data/node1" `
             -cluster-node="node-1" `
             -cluster-listen="127.0.0.1:19991" `
             -cluster-secret="your-shared-cluster-secret" `
             -cluster-tls-cert="./certs/node1.crt" `
             -cluster-tls-key="./certs/node1.key" `
             -cluster-tls-ca="./certs/cluster-ca.crt"
```

#### 模式 E：Prometheus 指标、健康/就绪探针与 DoS 防护
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -metrics-addr=":8080" `
             -ip-rate=50 -ip-burst=100 `
             -max-conns=50000 -max-subs=64 -max-topic-levels=16
```
* **Prometheus 指标**：`GET http://localhost:8080/metrics`（或 WebSocket 端口 `/metrics`）
* **存活探针 (Liveness)**：`GET http://localhost:8080/healthz` -> `200 OK`
* **就绪探针 (Readiness)**：`GET http://localhost:8080/readyz` -> 服务就绪时返回 `200 OK`，关闭排空期间返回 `503 Service Unavailable`

### 5. 统一自洽管道与处理器 (`Pipe` In-Memory Microbenchmark)

运行进程内 `Pipe.Execute` 微基准套件：`go run ./examples/05_iot_scenarios_bench`

> 注：下表数据衡量的是 **纯内存 `Pipe.Execute` 处理器管道微基准吞吐量**（不含 TCP/MQTT 线缆收发序列化与磁盘 I/O）。

| 真实业务场景 | 业务规则 | `Pipe.Execute` 内存微基准吞吐 | 管道执行耗时 | 拦截丢弃率 |
| :--- | :--- | :--- | :--- | :--- |
| **场景 1: 智能表计** (简单) | ClientID 格式认证 + 0 字节空包/心跳过滤 | **6,274,312 msg/s** (微基准) | P50 < 100ns, P99 < 5µs | 过滤 5% 脏包/扫描 |
| **场景 2: 工业制造** (一般) | 网关鉴权 + JSON 格式校验 + 微秒时间戳增强 + Kafka 回调 | **2,009,619 msg/s** (微基准) | P50 < 500ns, P99 < 15µs | 拦截 10% 损坏 JSON |
| **场景 3: 车联网 V2X** (复杂) | VIN 码鉴权 + CAN 二进制 TLV 魔数校验 + 碰撞告警紧急分流 + GPS 隐私脱敏 | **2,810,014 msg/s** (微基准) | P50 < 500ns, P99 < 18µs | 智能自洽跳过 90% 无关流 |

### 6. AI-Native Skill 与使用文档融合体系

* 🤖 **[MQTT Core 开发者与 AI 协同实战指南 (SKILL.md)](.agents/skills/mqtt-core/SKILL.md)**
* 📖 **[API 完整规范与配置速查 (api_reference.md)](.agents/skills/mqtt-core/references/api_reference.md)**
* 💡 **[物联网高频业务处理器设计范式 (processor_patterns.md)](.agents/skills/mqtt-core/references/processor_patterns.md)**

---

## 🧪 自动化测试与大版本全量回归

```powershell
# Windows 环境运行全量回归
.\scripts\run_all_tests.ps1

# 快速自测模式 (跳过压测)
.\scripts\run_all_tests.ps1 -SkipBench
```

```bash
# Linux / macOS / CI 环境运行全量回归
./scripts/run_all_tests.sh
```

---

## 📚 详细设计与演进路线

* [AirMQ 核心算法与数据结构深度解析 (Algorithms & Data Structures)](docs/algorithms_and_data_structures.md)
* [MQTT 消息数据与格式校验架构设计文档 (Schema Validation Design)](docs/schema_validation_design.md)
* [MQTT Core 开发者与 AI 协同实战指南 (AI-Native Skill)](.agents/skills/mqtt-core/SKILL.md)
* [系统审查报告与演进路线图 (Architecture Audit & Roadmap)](docs/architecture_audit_and_roadmap.md)
* [示例程序说明 (Examples)](examples/README.md)
* [百万连接与高吞吐压测调优指南](scripts/README.md)
