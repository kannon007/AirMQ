# AirMQ 架构设计与依赖边界说明

本文档说明 AirMQ 当前版本的分层结构、传输层解耦、慢连接保护、存储引擎压缩以及集群会话迁移机制。

---

## 1. 分层与依赖边界

AirMQ 按职责分为四层，上层调用下层，不反向依赖：

```text
cmd/broker (独立可执行程序)
    └── core/ (嵌入式 Go SDK：Broker / Option / StaticAuth / Pipeline)
            └── pkg/server/ (MQTT 协议引擎与多传输层适配)
                    ├── pkg/protocol/  (零依赖 MQTT 3.1.1 / 5.0 编解码与原地 PacketID 修补)
                    ├── pkg/trie/      (64 分片精确表 + 无锁 COW 通配符树)
                    ├── pkg/session/   (会话管理、懒增长位图 PacketID、懒分配飞行窗口)
                    ├── pkg/store/     (零依赖 MemoryStore & FileStore)
                    ├── pkg/hook/      (认证、ACL、消息生命周期钩子)
                    ├── pkg/pipeline/  (内存处理器路由 + 分段磁盘缓冲队列)
                    └── pkg/cluster/   (SWIM + PEX 集群与会话迁移)
```

### 传输层解耦
- `pkg/server/transport.go` 定义领域自己的 `TransportAction`（`ActionNone` / `ActionClose`）和 `TransportListener` 接口，不对外暴露底层网络库类型。
- `gnet/v2` 的回调被隔离在 `pkg/server/tcp_gnet.go` 内部的 `gnetEventHandler` 和 `pkg/server/connection.go` 的 `gnetClientConn` 两个适配实现中；`Server` 对外 API 以及 `tls.go`、`websocket.go`、`listener_quic.go` 和核心协议引擎（`engine_connect.go`、`engine_publish.go`、`engine_sub.go`、`engine_offline.go`）均不依赖 `gnet/v2`。
- 调用方可通过 `core.WithTransport(l server.TransportListener)` 接入自定义传输层，也可以在嵌入模式下调用 `broker.WaitReady(ctx)` 等待监听器就绪。

### 有界非阻塞出站写缓冲（慢连接保护）
为了防止单个慢消费者拖垮事件循环或阻塞其他发布者，所有传输层均使用双缓冲合并写队列，默认单连接待发送上限为 **8 MiB**（`defaultMaxPendingWrites`）：
- **TCP（`gnetClientConn`）**：用双缓冲 `bufs[2]` 合并突发小包，保证每条连接同一时刻最多只有一个 `AsyncWrite` 在途，严格保序；当 `bufs[0] + bufs[1] + OutboundBuffered()` 超过上限时立即释放缓冲并关闭慢连接。
- **TLS / WebSocket / QUIC（`asyncWriter`）**：提供独立的非阻塞双缓冲出站队列和写协程，发布线程只做内存追加和唤醒，从不阻塞在慢连接的网络写上；缓冲溢出或写超时时立即断连。

### 极简依赖约束
- `go.mod` 仅保留 4 个直接外部依赖（`gnet/v2`、`gorilla/websocket`、`quic-go`、`x/crypto`），不引入重型 LSM 数据库、监控 SDK 或反射序列化库。
- `core/arch_deps_test.go` 在单元测试阶段自动检查 `core` 包依赖树，防止误引入重型第三方库。

---

## 2. 专用二进制存储引擎（`pkg/store`）

MQTT Broker 的持久化访问模式很明确，不需要通用 LSM-Tree 的多层合并和重型缓存开销。`FileStore` 针对三类数据分别处理：

| 数据类型 | 访问特征 | `FileStore` 实现方式 |
| :--- | :--- | :--- |
| 保留消息（Retained） | 读多写少、按主题覆盖 | 内存索引 O(1) 读取 + CRC32 帧 `state.wal` 追加写 + 后台异步 `state.snap` 压缩 |
| 持久会话（Session） | 连接/订阅时写入、重启恢复 | 同上，纳入 `state.wal` / `state.snap` 统一原子恢复 |
| 离线消息队列（Offline） | 严格 FIFO 追加、重连批量弹出、按上限淘汰 | 分段二进制日志文件 `off_<segID>.seg` + 内存偏移索引 + 32 句柄有界只读 FD 缓存 |

- **后台 WAL 压缩不阻塞热路径**：当 `state.wal` 超过 4 MiB 时，`FileStore` 在后台协程异步生成新快照 `state.snap` 并原子替换，失败时按指数退避重试（100ms ~ 30s），不阻塞前台读写。
- **离线分段回收与稀疏段整理**：已关闭的离线段在存活引用计数归零时直接 `os.Remove` 整段删除；当已关闭段超过 4 个且存活率低于 25% 时，自动将剩余存活记录搬迁到当前活跃段并删除稀疏旧段，防止磁盘空间长期滞留。
- **纯二进制编码与异常恢复**：`pkg/store/codec.go` 采用定长/长度前缀二进制编码 + `uint32` 属性位掩码，不依赖 JSON 或反射；异常断电时，尾部不完整帧通过 CRC32 校验自动截断跳过。
- **可调刷盘与容量上限**：支持 `WithSyncWrites(true)` 开启逐帧 `fsync`，以及 `WithMaxOfflinePerClient(n)` 控制单客户端离线队列条数上限。

---

## 3. 核心热路径优化

1. **物理分离的精确/通配符路由（`pkg/trie`）**：不含通配符的订阅走 64 分片缓存行对齐精确表（`atomic.Pointer[map]`），通配符与 `$share/` 走无锁 COW `TopicTree`。存在通配符订阅时，精确路由不受影响。
2. **64 分片连接表（`pkg/server/conn_table.go`）**：用 64 分片、128 字节填充对齐的 `connTable` 替代 `sync.Map`，减少高并发建连、断连与转发时的锁争用和类型断言开销。
3. **QoS 0 零浪费快速路径（`tcp_gnet.go` + `engine_publish.go`）**：两阶段帧头窥探（先看最多 5 字节头判断报文是否收齐，未收齐直接返回零分配）；未启用 Pipeline 和进程内订阅时，用栈上 `[32]trie.Subscriber` 调 `router.MatchInto`，无订阅者时 0 堆分配，有多个 V3.1.1 订阅者时只拷贝一次整帧共享发送。
4. **QoS 1/2 单次编码 + 原地 PacketID 修补（`pkg/protocol/publish.go`）**：用占位 `PacketID=1` 编码一次校验 `MaxPacketSize`，分配真实 `pid` 后直接调用 `protocol.PatchPublishPacketID` 原地覆写 2 字节 PacketID 发送。

---

## 4. 集群跨节点会话迁移与防误踢

在多节点部署下，同一个 `ClientID` 在不同节点重连时，AirMQ 通过两项机制保证会话状态一致：

1. **按时间戳排序的跨节点踢线（`EvictLocalClientAt`）**：踢线指令携带发起节点的时间戳，旧时间戳的迟到踢线消息不会误杀后来建立的新连接。
2. **`CleanStart=false` 跨节点会话迁移（`SessionHandoffPayload`）**：当持久会话客户端切到新节点重连时，新节点向原节点请求导出并原子删除旧会话快照与离线消息队列（`ExportAndDeleteSession`），导入本地后再恢复投递，避免多节点同时持有同一份离线队列导致重复或丢消息。
