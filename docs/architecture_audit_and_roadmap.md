# AirMQ 架构设计概览

本文档说明 AirMQ 当前版本的分层架构、存储引擎设计、热路径优化以及模块依赖边界。

---

## 1. 分层与依赖边界

AirMQ 按职责拆分为四个清晰层次，上层依赖下层，不反向耦合：

```text
cmd/broker (独立可执行程序)
    └── core/ (嵌入式 Go SDK 门面：Broker / Option / StaticAuth / Pipeline)
            └── pkg/server/ (MQTT 协议引擎与多传输层适配)
                    ├── pkg/protocol/  (零依赖 MQTT 3.1.1 / 5.0 编解码 + 原地 PacketID 修补)
                    ├── pkg/trie/      (64 分片精确表 + 无锁 COW 通配符树)
                    ├── pkg/session/   (会话管理、65536 位图 PacketID、飞行窗口)
                    ├── pkg/store/     (零依赖 MemoryStore & FileStore)
                    ├── pkg/hook/      (认证、ACL、消息生命周期钩子)
                    ├── pkg/pipeline/  (内存处理器路由 + 分段磁盘缓冲队列)
                    └── pkg/cluster/   (SWIM + PEX 去中心化集群同步)
```

### 传输层解耦
- `pkg/server/transport.go` 定义领域自己的 `TransportAction`（`ActionNone` / `ActionClose`）与 `TransportListener` 接口，不暴露任何底层网络库类型。
- `gnet/v2` 仅被限制在 `pkg/server/tcp_gnet.go` 和 `pkg/server/connection.go` 两个 TCP 适配文件中；`tls.go`、`websocket.go`、`listener_quic.go` 与核心协议引擎（`engine_connect.go`、`engine_publish.go`、`engine_sub.go`、`engine_offline.go`）完全不依赖 `gnet/v2`。
- 开发者可通过 `core.WithTransport(l server.TransportListener)` 注入自定义传输监听器。

### 极简依赖约束
- `go.mod` 仅保留 4 个直接外部依赖（`gnet/v2`、`gorilla/websocket`、`quic-go`、`x/crypto`），不引入重型 LSM 数据库、监控 SDK 或反射序列化库。
- `core/arch_deps_test.go` 在单元测试阶段自动检查 `core` 包依赖树，防止误引入重型第三方库。

---

## 2. 专用二进制存储引擎（`pkg/store`）

MQTT Broker 的持久化负载高度特定，不需要通用 LSM-Tree 的 Compaction 和重型缓存开销：

| 数据类型 | 访问特征 | `FileStore` 实现方式 |
| :--- | :--- | :--- |
| 保留消息（Retained） | 读多写少、按主题覆盖 | 内存索引 O(1) 读取 + CRC32 帧 `state.wal` 追加写 + 原子 `state.snap` 压缩 |
| 持久会话（Session） | 连接/订阅时低频写入、重启恢复 | 同上，纳入 `state.wal` / `state.snap` 统一原子恢复 |
| 离线消息队列（Offline） | 严格 FIFO 追加、重连批量弹出、按上限淘汰 | 分段二进制日志文件 `off_<segID>.seg` + 内存索引；客户端弹出后按文件级存活引用计数 O(1) 整段 `os.Remove`，无磁盘碎片与 GC 抖动 |

- 编解码位于 `pkg/store/codec.go`，采用纯二进制定长/长度前缀编码 + `uint32` 属性位掩码，不依赖 `encoding/json` 和反射。
- 异常断电时，尾部不完整帧通过 CRC32 校验自动截断跳过，已落盘记录无损恢复。
- 支持通过 `WithSyncWrites(true)` 开启逐帧 `fsync` 刷盘，以及通过 `WithMaxOfflinePerClient(n)` 控制单客户端离线队列上限。

---

## 3. 核心热路径优化

1. **64 分片连接表（`pkg/server/conn_table.go`）**：用 64 分片、128 字节缓存行填充对齐的 `connTable` 替代 `sync.Map`，消除高并发建连/断连/转发时的伪共享与类型断言开销。
2. **QoS 0 零浪费快速路径（`tcp_gnet.go` + `engine_publish.go`）**：未启用 Pipeline 和进程内订阅时，直接使用栈上 `[32]trie.Subscriber` 调 `router.MatchInto`；无订阅者时 **0 堆分配**；有 V3.1.1 订阅者时仅做一次延迟的整帧拷贝并共享给所有订阅者，跳过独立的 `topic`/`payload` 堆复制。
3. **QoS 1/2 单次编码 + 原地 PacketID 修补（`pkg/protocol/publish.go`）**：发送 QoS 1/2 消息前不再先编码测长再二次编码，而是用占位 `PacketID=1` 编码一次，校验 `MaxPacketSize` 并分配真实 `pid` 后，调用 `protocol.PatchPublishPacketID` 原地覆写 2 字节 PacketID 直接发送。
