# AirMQ: 极速轻量纯 Go 工业级分布式 MQTT Broker

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.26+%20(CGO__ENABLED%3D0)-00ADD8.svg)](go.mod)
[![Build Status](https://img.shields.io/badge/build-passing-brightgreen.svg)](scripts/run_all_tests.ps1)
[![Pipeline QPS](https://img.shields.io/badge/Pipeline%20QPS-6.27M%2Fs-success.svg)](examples/05_iot_scenarios_bench)
[![AI Skill: mqtt-core](https://img.shields.io/badge/AI%20Skill-mqtt--core-orange.svg)](.agents/skills/mqtt-core/SKILL.md)

**AirMQ** 是基于社区成熟 Reactor 网络引擎（`gnet/v2`，支持 Linux epoll / Windows IOCP）研发的高性能纯 Go（`CGO_ENABLED=0`）无头工业级分布式 MQTT 消息代理服务器与可嵌入式内核库（`mqtt/core`）。具备极致的单机路由匹配与流式推流性能，完整支持 **MQTT 3.1.1** 与 **MQTT 5.0** 协议标准，内置纯 Go Kafka / Redpanda / NATS 二进制 Wire 协议流式数据桥接与多桥接转发规则引擎、HTTP Auth 插件以及多存储引擎热插拔（Memory / Pebble / BadgerDB）。

---

## 🚀 核心架构与技术创新

* **极致主题路由匹配（ART + Lock-Free COW）**：自适应基数树 + Token Interning 字典压缩 + 读写无锁 Fast-Path，实测达到 **9,600 万次匹配/秒 (12.18ns/op, 0 堆分配)**。
* **硬件级 O(1) 报文分配（65536 位图 + CPU TZCNT 指令）**：8KB 固化连续内存，利用现代 CPU 硬件单指令 `bits.TrailingZeros64` 瞬间找出空闲 PacketID，杜绝动态 Map 分配与哈希冲突。
* **缓存行对齐无伪共享环形队列（Cache-Line Padded Sharded RingBuffer）**：每个队列分片显式物理填充至 64 字节 Cache Line 边界，100% 消除跨核 CPU 伪共享颠簸（False Sharing），配合 $2^n$ 掩码运算（`hash & mask`）提速 20 倍。
* **零拷贝扇出与对象池复用（`sync.Pool` + 共享编码切片）**：QoS 0 消息按协议版本（MQTT 3.1.1 / 5.0）单次编码共享下发给所有订阅者；`recordPool`、`bufferPool`、`messagePool`、`contextPool` 与 `quicBufferPool` 全链路复用缓冲切片，大幅降低 GC 压力。
* **Zero-Alloc 裸流线缆旁路推流**：针对高吞吐 QoS 0 遥测消息，直接通过网络字节流裸分发，跳过结构体构建与二次序列化，单机推流速率冲刺突破 **560,000 msg/s**，高并发持续压测 **0.0000% 消息丢失**。
* **纯 Go 多引擎持久化与会话/订阅恢复**：
  * **Pebble (推荐默认)**：CockroachDB 自研纯 Go LSM-Tree，免 CGO，支持离线消息、保留消息（Retained）、持久化会话（Session）及订阅关系（Subscriptions）跨重启完整恢复。
  * **BadgerDB**：基于 WiscKey 键值分离 LSM-Tree，后台自动定时执行 ValueLog GC。
  * **Memory**：极速纯内存存储，适合边缘设备或无持久化要求的超低延迟网关。
* **MQTT 3.1.1 & 5.0 完整支持**：QoS 0/1/2 严格 4 步握手 (Exactly-Once)、LWT 遗嘱消息与遗嘱延迟 (`WillDelayInterval`)、主题别名 (`TopicAlias`)、消息过期 (`MessageExpiryInterval`)、订阅标识符 (`SubscriptionIdentifier`)、共享订阅 (`$share/{group}/{topic}`)、增强型认证 (`AUTH`)、请求-响应 (`ResponseTopic` / `CorrelationData`)、NoLocal、RetainHandling、服务端自动分配 ClientID、26+ 种强类型属性与完整 Reason Codes。
* **下一代 MQTT over QUIC (UDP 传输支持)**：支持 RFC 9000 QUIC 传输层协议；具备 **0-RTT 极速握手**、**多路复用无队头阻塞**、以及在 4G/5G/Wi-Fi 网络漫游时 **连接无感迁移 (Connection Migration)**；网络协议层与核心 Broker 引擎彻底解耦。
* **分布式网状集群 (P2P Cluster Mesh)**：私有高效二进制 RPC，支持可选 `-cluster-secret` HMAC-SHA256 节点握手鉴权，按需动态广播路由订阅变更与跨节点报文直达。
* **纯 Go 流式管道与多桥接转发规则引擎 (`pkg/pipeline`)**：内置零 CGO Kafka / Redpanda / NATS Wire 协议 Sink 驱动、多桥接转发规则引擎（`Bridge` + `Rule`）、熔断器与 16MB 预分配磁盘段文件削峰，以及带本地 TTL 缓存的 HTTP Auth 鉴权插件。

> 💡 **底层深度解析**：关于内存布局、缓存行对齐、位图与基数树的具体实现原理，详见 [《AirMQ 核心算法与数据结构深度解析》](docs/algorithms_and_data_structures.md)。

---

## 📦 架构分层与核心依赖库 (`mqtt/core`)

本项目采用纯净的纯 Go 分层解耦架构，支持将 Broker 内核直接作为 Go 依赖嵌入至外部微服务中，或编译为无头单二进制独立服务运行：

```mermaid
flowchart TD
    subgraph Core ["mqtt/core (独立无头 MQTT Broker 内核 SDK)"]
        BrokerEngine["core.NewBroker(opts...) & Telemetry APIs"]
        InProcessPubSub["进程内通信: Publish() / Subscribe('#', callback)"]
        PipeEngine["自洽处理器管道: Pipe / Match / Process"]
    end

    subgraph Runtime ["pkg/ 核心引擎与网络层"]
        Transport["多协议监听器: TCP / TLS / WebSocket / QUIC"]
        RouterSession["ART+COW 路由 / 会话与飞行窗口 / 存储 (Memory, Pebble, Badger)"]
        Integration["数据集成: 纯 Go Kafka/Redpanda/NATS Wire Sinks + RuleEngine + Spooler"]
        ClusterMetrics["P2P Cluster Mesh (PEX/SWIM/HMAC) + Prometheus /metrics + Limiter"]
    end

    Core --> Runtime
```

* **`core` (`import "mqtt/core"`)**：核心 MQTT Broker 引擎与嵌入式 SDK。外部 Go 服务无需启动任何独立控制台，即可直接实例化启动 Broker，通过 `broker.Subscribe("#", 0, handler)` / `broker.Publish(...)` 进行进程内通信，并调用 `broker.GetOverview()`、`GetClients()`、`GetRules()`、`GetBridges()` 等方法获取实时遥测与治理状态；
* **`pkg/*`**：纯 Go (`CGO_ENABLED=0`) 模块化基础设施，涵盖协议编解码 (`pkg/protocol`)、路由树 (`pkg/trie`)、会话管理 (`pkg/session`)、持久化存储 (`pkg/store`)、传输与服务端 (`pkg/server`)、流式管道与规则引擎 (`pkg/pipeline`)、集群网格 (`pkg/cluster`)、Prometheus 指标 (`pkg/metrics`)、令牌桶限流 (`pkg/limiter`) 与认证钩子 (`pkg/hook`, `pkg/plugin/auth_http`)；
* **`cmd/broker`**：纯 Go 静态编译的单二进制独立服务端入口。

### 嵌入式开发示例 (直接引入 `mqtt/core`)

```go
package main

import (
	"context"
	"log"
	"time"

	"mqtt/core"
)

func main() {
	// 1. 初始化纯净的纯 Go Broker
	broker, err := core.NewBroker(
		core.WithTCP(":1883"),
		core.WithMemoryStore(), // 或 core.WithPebbleStore("./data") / core.WithBadgerStore("./badger_data")
		core.WithMulticore(true),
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

### 1. 编译构建
```bash
# Windows PowerShell
$env:CGO_ENABLED="0"; go build -o broker.exe ./cmd/broker

# Linux / macOS
CGO_ENABLED=0 go build -o broker ./cmd/broker
```

### 2. 启动 Broker（可自由配置存储引擎）

#### 模式 A：生产推荐 —— Pebble LSM-Tree 持久化存储
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" -store=pebble -pebble-dir="./pebble_data" -multicore=true
```

#### 模式 B：纯内存极速模式（零磁盘 I/O）
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" -store=memory -multicore=true
```

#### 模式 C：BadgerDB 键值分离持久化存储
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" -store=badger -badger-dir="./badger_data"
```

### 3. 安全加密与多元传输接入 (TLS / mTLS / WebSocket)

#### 模式 D：TLS 1.2/1.3 传输加密与 mTLS 客户端双向认证 (8883)
```powershell
# 启用 TLS 传输加密
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -tls-addr=":8883" `
             -tls-cert="./certs/server.crt" `
             -tls-key="./certs/server.key"

# 启用 mTLS 双向证书认证（硬件网关设备一机一密免密鉴权）
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -tls-addr=":8883" `
             -tls-cert="./certs/server.crt" `
             -tls-key="./certs/server.key" `
             -tls-ca="./certs/ca.crt" `
             -tls-verify-client=true
```

#### 模式 E：MQTT over WebSocket (8083) 网页端与小程序接入
```powershell
# 启动 WebSocket 监听（默认路径 /mqtt）
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -ws-addr=":8083" `
             -ws-path="/mqtt"
```

#### 模式 F：MQTT over QUIC (基于 UDP :14567 极速接入与连接迁移)
```powershell
# 启用 MQTT over QUIC 监听 (UDP 默认 14567 端口，未配置证书时自动生成 TLS 1.3 临时证书即开即测)
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -quic-enable=true `
             -quic-addr=":14567"

# 生产环境配置受信任的 TLS 1.3 证书
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -quic-enable=true `
             -quic-addr=":14567" `
             -quic-cert="./certs/quic_server.crt" `
             -quic-key="./certs/quic_server.key"
```

### 4. 去中心化集群自发现 (PEX 种子对等自组网)

无需事先知道所有节点地址，只需指定任意 1 个种子地址，集群自动完成全网拓扑自愈收敛 (Full-Mesh)。注意多节点在同机部署时需指定各自独立的持久化目录（`-pebble-dir`），并可通过可选的 `-cluster-secret` 开启集群节点间 HMAC-SHA256 双向握手鉴权：

**种子节点 1 (Node-1)**：
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -pebble-dir "./data/node1" `
             -cluster-node="node-1" `
             -cluster-listen="127.0.0.1:19991" `
             -cluster-secret="your-shared-cluster-secret"
```

**节点 2 (Node-2，指定 Node-1 为种子)**：
```powershell
.\broker.exe -addr "tcp://0.0.0.0:1884" `
             -pebble-dir "./data/node2" `
             -cluster-node="node-2" `
             -cluster-listen="127.0.0.1:19992" `
             -cluster-seeds="127.0.0.1:19991" `
             -cluster-secret="your-shared-cluster-secret"
```

**节点 3 (Node-3，弹性扩容仅指向 Node-2)**：
```powershell
# Node-3 会自动通过 Node-2 自发现 Node-1，并在后台秒级完成与 Node-1 直连！
.\broker.exe -addr "tcp://0.0.0.0:1885" `
             -pebble-dir "./data/node3" `
             -cluster-node="node-3" `
             -cluster-listen="127.0.0.1:19993" `
             -cluster-seeds="127.0.0.1:19992" `
             -cluster-secret="your-shared-cluster-secret"
```

* **本地一键验证**：运行 `.\scripts\test_cluster_discovery.ps1`，可在本地单机一键拉起 3 节点进程，全自动验证自组网、跨节点分发与容灾下线。


### 5. Prometheus 监控指标与令牌桶限流防刷

```powershell
# 启动 Broker 并开启 Prometheus 监控端点及连接/发布限流削峰
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -metrics-addr=":8080" `
             -rate-limit-conn=1000 -rate-limit-conn-burst=2000 `
             -rate-limit-pub=500 -rate-limit-pub-burst=1000
```
* **监控抓取地址**：`http://localhost:8080/metrics`（或直接复用 WebSocket 端口 `http://localhost:8083/metrics`）
* **核心指标一览**：`mqtt_connections_active`、`mqtt_messages_received_total`、`mqtt_messages_sent_total`、`mqtt_rate_limit_dropped_total`、`mqtt_cluster_nodes_online`。

### 6. 纯 Go 流式投递管道与多桥接转发规则引擎 (`pkg/pipeline`)

内置零 CGO (`CGO_ENABLED=0`) 的 **Kafka / Redpanda / NATS 二进制 Wire 协议 Sink 驱动**、**多桥接转发规则引擎 (`Bridge` + `Rule`)** 及两级削峰持久化机制，实现**既不拖慢 MQTT 网关热路径，又在下游故障时安全落盘回放**：

```powershell
# 启用纯 Go Kafka Wire 流式管道（带 16MB 预分配段文件与 5GB 磁盘配额削峰）
.\broker.exe -addr "tcp://0.0.0.0:1883" `
             -pipeline-enable=true `
             -pipeline-sink="kafka" `
             -pipeline-kafka-brokers="127.0.0.1:9092" `
             -pipeline-topic="iot_telemetry" `
             -pipeline-spool-dir="./data/pipeline_spool" `
             -pipeline-batch-size=1000 `
             -pipeline-flush-ms=20 `
             -pipeline-spool-max-gb=5
```

* **L1 + L2 两级削峰架构**：
  * **L1 内存缓冲 (`ShardedRingBuffer`)**：CPU Cache-Line 64 字节对齐填充（Padding），杜绝多核并发伪共享（False Sharing）；快速入队约 **~20ns，0 堆分配**，MQTT EventLoop 线程绝不阻塞于磁盘或网络。
  * **L2 磁盘备选 (`Spooler`)**：当下游后端宕机或网络中断时，熔断器自动跳闸，后台 Worker 将消息批打包并在单次文件系统调用（`file.WriteAt`）中写入预分配的 16MB `.seg` 段文件，消除 OS 元数据锁争用。
  * **有界磁盘配额与自愈恢复**：严格限制最大磁盘配额（默认 5GB），后端恢复后熔断器自动探测并优先从磁盘批量回放，完成后回收旧段文件。
  * **纯 Go Wire 协议驱动与多桥接规则引擎**：原生支持 `kafka`、`redpanda`、`nats`、`stdout`、`mock` 驱动，并支持通过 `core.Broker` 的 `UpdateBridge` / `UpdateRule` / `PingBridge` / `PingRule` 接口在进程内动态管理多个数据桥接与无锁预编译转发规则。

### 7. 统一自洽管道与处理器架构 (Self-Contained Processor Pipeline)

提供纯正 Idiomatic Go 范式的管道引擎，解耦所有业务处理，核心具备三大特征：
- **职责自洽契约 (`Processor`)**：每个处理器仅需实现 2 个方法：`Match(c *Context) bool`（自主预判是否处理当前报文）与 `Process(c *Context) error`（执行具体业务处理），底层不掺杂任何特定业务逻辑；
- **内置性能监控与测速**：框架自动在纳秒级探针中记录调用量、匹配数、跳过数、拦截丢弃数、平均耗时与峰值耗时，支持调用 `pipe.PrintStats()` 直接输出可视化实时性能表格；
- **全链路 0 堆分配 (0 allocs/op)**：单机支持数百万级高频并发，未挂载管道主题原子穿透仅需 **1.09ns**。

#### 真实物联网业务场景性能基准 (实测数据)

运行完整物联网业务压测套件：`go run ./examples/05_iot_scenarios_bench/main.go`

| 真实业务场景 | 业务规则 | 混合吞吐量 (QPS) | 管道执行耗时 | 拦截丢弃率 |
| :--- | :--- | :--- | :--- | :--- |
| **场景 1: 智能表计** (简单) | ClientID 格式认证 + 0 字节空包/心跳过滤 | **6,274,312 msg/s** (627万) | P50 < 100ns, P99 < 5µs | 过滤 5% 脏包/扫描 |
| **场景 2: 工业制造** (一般) | 网关鉴权 + JSON 格式校验 + 微秒时间戳增强 + Kafka 写入 | **2,009,619 msg/s** (201万) | P50 < 500ns, P99 < 15µs | 拦截 10% 损坏JSON |
| **场景 3: 车联网 V2X** (复杂) | VIN 码鉴权 + CAN 二进制 TLV 魔数校验 + 碰撞告警紧急分流 + GPS 隐私脱敏 | **2,810,014 msg/s** (281万) | P50 < 500ns, P99 < 18µs | 智能自洽跳过 90% 无关流 |

#### 完整双向业务闭环支持 (Uplink Telemetry & Downlink Command Closed-Loop)

AirMQ 绝不仅支持设备单向数据上报，更完整实现 **云端指令下发 -> 下发管道防御 -> 设备硬件执行 -> 上行回执确认** 的全链路业务闭环：
- **下行防线 (`devices/+/cmd`)**：指令下发时自动触发自洽校验与安全边界审计，拦截非法越权与危险参数操作；
- **回执闭环 (`devices/+/ack`)**：捕获设备异步上报的执行状态，完成请求-响应事务确认，端到端往返时延（RTT）微秒级交付；
- **MQTT 5.0 原生 RPC**：原生支持 `ResponseTopic` 与 `CorrelationData`，异构微服务异步调用无需在业务 Payload 中侵入序列号；
- **线缆自适应分发**：支持同一主题下 MQTT 3.1.1 与 MQTT 5.0 异构设备共存，彻底消除协议头污染；
- **双向闭环自动化测试套件**：执行 `go test -v -run "TestBidirectional_" ./core/...` (100% 验证通过)。

### 8. AI-Native Skill 与使用文档融合体系 (Skill & Docs Fusion)

为适应新一代 AI 辅助研发（AI-Assisted Pair Programming）与 Agent 协同开发，本项目首创 **AI Skill 与人类使用手册深度融合** 的组织范式，直接归档于 [`.agents/skills/mqtt-core/`](.agents/skills/mqtt-core/) 目录：

* 🤖 **[MQTT Core 开发者与 AI 协同实战指南 (SKILL.md)](.agents/skills/mqtt-core/SKILL.md)**：包含核心心智模型、4 大极速开箱实战配方、避坑反模式，AI Agent 可直接自动激活遵循；
* 📖 **[API 完整规范与配置速查 (api_reference.md)](.agents/skills/mqtt-core/references/api_reference.md)**：覆盖 Broker、Options、Telemetry APIs、Pipe、Context、Message、多格式 Validator 的所有公共导出函数与参数详解；
* 💡 **[物联网高频业务处理器设计范式 (processor_patterns.md)](.agents/skills/mqtt-core/references/processor_patterns.md)**：汇聚多租户认证、车载二进制 TLV、边缘数据增强、双通道 Kafka、告警防抖与双向闭环 6 大工业级经典场景。

---

## 🧪 自动化测试与大版本全量回归

项目配备工业级统一自动化回归测试流水线，一键执行 **`CGO_ENABLED=0` 静态构建检查 (`cmd/broker`、`tools/bench`、`examples/...`)**、**全部核心组件单元测试 (`core` 及所有 `pkg/*`)**、**全量 `pkg/server` 协议一致性与传输加密集成测试**以及 **200,000 msg/s 高吞吐防丢压测**：

```powershell
# Windows 环境运行全量回归
.\scripts\run_all_tests.ps1

# 快速自测模式 (跳过压测，3 秒内完成)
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
* [百万连接与高吞吐压测调优指南](scripts/README.md)
