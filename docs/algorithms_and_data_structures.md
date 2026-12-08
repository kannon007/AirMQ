# AirMQ 核心算法与数据结构说明

本文档说明 AirMQ 内部主要算法与数据结构的实现方式，均与当前源码一一对应。

---

## 目录

1. [无锁 Copy-On-Write 通配符主题树](#1-无锁-copy-on-write-通配符主题树)
2. [64 分片精确路由表与物理分区](#2-64-分片精确路由表与物理分区)
3. [懒增长位图 PacketID 分配器](#3-懒增长位图-packetid-分配器)
4. [缓存行对齐的分片环形队列：Sharded RingBuffer](#4-缓存行对齐的分片环形队列sharded-ringbuffer)
5. [对象池复用与 1-to-N 共享编码扇出](#5-对象池复用与-1-to-n-共享编码扇出)
6. [会话飞行窗口：懒分配 Map + 顺序切片滑动队列](#6-会话飞行窗口懒分配-map--顺序切片滑动队列)
7. [16 MB 预分配段文件磁盘缓冲：Segmented Spooler](#7-16-mb-预分配段文件磁盘缓冲segmented-spooler)
8. [时间差插值令牌桶与位掩码采样](#8-时间差插值令牌桶与位掩码采样)
9. [SWIM 三态健康检测与增量拓扑同步](#9-swim-三态健康检测与增量拓扑同步)
10. [上下行管道与多协议版本兼容下发](#10-上下行管道与多协议版本兼容下发)

---

## 1. 无锁 Copy-On-Write 通配符主题树

### 1.1 传统做法的问题
常见 MQTT Broker 的主题树通常用一把全局 `sync.RWMutex` 保护，匹配时还会用 `strings.Split(topic, "/")` 分配切片，再用 `map` 去重。只要有通配符订阅，高并发发布就会在锁竞争和临时内存分配上消耗大量 CPU。

### 1.2 不可变节点与原子换根
AirMQ 的通配符主题树（[`pkg/trie/trie.go`](../pkg/trie/trie.go)）采用不可变节点配合 `atomic.Pointer[cowNode]`：

```go
type cowNode struct {
    children   map[string]*cowNode // 精确子段映射（发布后只读）
    plusChild  *cowNode            // '+' 单层通配符子节点
    hashChild  *cowNode            // '#' 多层通配符子节点
    subs       []Subscriber        // 普通订阅者只读切片
    sharedSubs []*sharedGroup      // MQTT 5.0 共享订阅组（原子轮询游标）
}
```

- **读路径（Publish）无锁**：只做一次 `t.root.Load()` 拿到当前只读快照，再按 `/` 游标逐段扫描，不加任何锁。
- **写路径（Subscribe / Unsubscribe）路径复制**：在写锁保护下，只浅拷贝从根到目标叶节点这一条路径（通常 3~6 层），最后原子替换 `t.root.Store(newRoot)`，旧节点由 GC 回收。
- **零分配匹配**：调用方传入栈上切片（例如 `var scratch [32]trie.Subscriber`）调用 `MatchInto(topic, scratch[:0], isOnline)`，匹配与去重直接在栈缓冲里完成，通配符匹配可做到 **0 B/op、0 allocs/op**（i5-12450H 实测约 83~123 ns/op）。

---

## 2. 64 分片精确路由表与物理分区

在 [`pkg/trie/fastpath.go`](../pkg/trie/fastpath.go) 中，`Router` 把精确订阅和通配符订阅物理拆开存放：

- **精确订阅**：不含 `+`、`#` 和 `$share/` 的订阅存入 **64 分片、128 字节缓存行填充对齐** 的精确表，每个分片维护一个 `atomic.Pointer[map[string][]Subscriber]`。
- **通配符与共享订阅**：独立存放在上文的 COW `TopicTree` 中。

这样做的效果：
1. 即使存在通配符订阅（如 `$SYS/#`），精确主题匹配仍走 64 分片原子指针查表，不会整体退化。
2. 订阅或退订精确主题只拷贝对应的 1/64 分片，避免大 map 全量复制。
3. `MatchBytes(topic []byte)` 利用 Go 编译器对 `m[string(b)]` 的只读键优化，不产生 `[]byte -> string` 堆拷贝，实测约 **20~25 ns/op、0 B/op、0 allocs/op**。

---

## 3. 懒增长位图 PacketID 分配器

MQTT 规定 QoS 1 和 QoS 2 报文使用 16 位 `PacketID`（范围 `1..65535`，`0` 保留）。如果给每个连接都预先分配 8 KB 的固定位图，上万个空闲或纯 QoS 0 连接会白白占掉大量内存。

AirMQ 在 [`pkg/session/packet_id.go`](../pkg/session/packet_id.go) 中使用**按需增长的 `[]uint64` 位图 + CPU 尾零指令**：

```go
const (
    maxPacketIDWords  = 1024 // 1024 * 64 = 65,536 bits (IDs 0..65535)
    growPacketIDWords = 16   // 每次按 1,024 个 ID (128B) 步进扩容
)

type PacketIDAllocator struct {
    mu      sync.Mutex
    words   []uint64
    lastIdx int
}
```

- **空闲 / QoS 0 零内存**：`words` 初始为 `nil`，不发 QoS 1/2 消息的连接占用 **0 字节** 堆空间。
- **按需步进扩容**：首次分配或现有位图写满时，按 16 个 `uint64`（128 字节，覆盖 1,024 个 ID）向上扩容，上限 1,024 个 `uint64`（8 KB）。
- **O(1) 分配与释放**：遍历 `words` 跳过全满字（`^uint64(0)`），用 `bits.TrailingZeros64(^val)`（编译为 `TZCNT`/`BSF` 硬件指令）直接算出最低位空槽，并推进环形游标 `lastIdx`，避免刚释放的 ID 立刻复用。

---

## 4. 缓存行对齐的分片环形队列：Sharded RingBuffer

多核并发写入异步队列时，如果相邻分片的锁和游标落在同一个 64 字节 CPU 缓存行里，不同核心修改各自字段会频繁触发缓存行失效（伪共享）。

AirMQ 在 [`pkg/pipeline/ringbuffer.go`](../pkg/pipeline/ringbuffer.go) 中对每个分片做了 128 字节填充对齐：

```go
type shard struct {
    mu            sync.Mutex
    head          int
    tail          int
    count         int
    capacity      int
    highWatermark int
    buf           []*Record
    _             [56]byte // 64 位下 72B 字段 + 56B 填充 = 128B
}
```

分片数固定为 2 的幂，路由时直接用 FNV-1a 哈希与掩码做位与 `idx := keyHash & srb.mask`，替代取模运算 `%`。

---

## 5. 对象池复用与 1-to-N 共享编码扇出

### 5.1 `sync.Pool` 对象与缓冲复用
- **流水线记录与写缓冲池**（[`pkg/pipeline/record.go`](../pkg/pipeline/record.go)）：`recordPool` 复用 `Record` 结构体与 `Key`/`Value` 切片；`bufferPool` 复用 256 KB 批量写缓冲，归还时丢弃超过 1 MB 的异常大块，避免内存常驻膨胀。
- **管道消息与上下文池**（[`pkg/pipeline/message.go`](../pkg/pipeline/message.go)、[`pkg/pipeline/context.go`](../pkg/pipeline/context.go)）：通过 `AcquireMessage` / `ReleaseMessage` 复用管道上下文。
- **QUIC 读缓冲池**（[`pkg/server/listener_quic.go`](../pkg/server/listener_quic.go)）：`quicBufferPool` 复用 64 KB 读缓冲。

### 5.2 1-to-N 共享编码扇出
在 [`pkg/server/engine_publish.go`](../pkg/server/engine_publish.go) 中，单条 QoS 0 消息命中多个订阅者时，按协议版本（V3.1.1 / V5.0）和 Retain 标志最多只编码一次并缓存在局部变量 `qos0BytesV3[2]` / `qos0BytesV5[2]` 中，所有同版本订阅者直接发送同一份只读字节切片，不重复序列化。

对于 QoS 1/2 消息，先用占位 `PacketID=1` 编码一次检查 `MaxPacketSize`，分配真实 `pid` 后直接调用 `protocol.PatchPublishPacketID` 原地改写 2 字节 PacketID 发送，避免二次编码。

---

## 6. 会话飞行窗口：懒分配 Map + 顺序切片滑动队列

QoS 1/2 链路里，网络延迟可能导致 `PUBACK`/`PUBCOMP` 乱序到达。AirMQ 在 [`pkg/session/inflight.go`](../pkg/session/inflight.go) 中使用 **懒分配 `map[uint16]*InflightMessage` + `order []uint16` 顺序切片**：

```go
type InflightQueue struct {
    mu       sync.Mutex
    capacity int
    byID     map[uint16]*InflightMessage
    order    []uint16
}
```

- **空闲 / QoS 0 零堆分配**：`byID` 和 `order` 在首次 `Push` 时才初始化，避免为空闲连接预分配数组。
- **乱序确认不阻塞窗口**：`Ack(packetID)` / `AckMatching(packetID, expectedState)` 直接 `delete(iq.byID, packetID)`，立刻腾出窗口额度，O(1) 完成。
- **懒惰清理顺序切片**：每次确认后顺手跳过 `order` 头部已删除的 ID；当 `len(iq.order) > 2*len(iq.byID)+64` 时做一次原地压紧，既保留重连回放与超时重传所需的 FIFO 顺序，又控制内存不增长。

---

## 7. 16 MB 预分配段文件磁盘缓冲：Segmented Spooler

数据桥接在下游 Kafka/NATS 抖动时需要本地落盘削峰。[`pkg/pipeline/spooler.go`](../pkg/pipeline/spooler.go) 创建 `.seg` 段文件时先 `Truncate(16 * 1024 * 1024)` 预分配 16 MB 空间，再通过 `file.WriteAt(buf, offset)` 定长定位写入，减少文件系统频繁改文件大小带来的元数据锁开销；消费完的旧段文件自动删除，总占用不超过磁盘配额。

---

## 8. 时间差插值令牌桶与位掩码采样

- **令牌桶限流**（[`pkg/limiter/limiter.go`](../pkg/limiter/limiter.go)）：不起后台定时器，每次请求到来时直接按当前时间差 $\Delta t$ 计算补充令牌：
  $$\text{Tokens}_{\text{new}} = \min(\text{Burst}, \text{Tokens}_{\text{current}} + \Delta t \times \text{Rate})$$
- **处理器延迟位掩码采样**：在高频管道中，按 `if invocations & sampleMask == 0` 抽样调用 `time.Now()`，避免每条消息都查一次系统时钟。

---

## 9. SWIM 三态健康检测与增量拓扑同步

集群模块（[`pkg/cluster/mesh.go`](../pkg/cluster/mesh.go)）参考 SWIM 协议，用 `Alive -> Suspect -> Dead` 三态代替简单心跳：

```mermaid
stateDiagram-v2
    [*] --> Alive: 握手加入集群
    Alive --> Suspect: Ping 超时，进入怀疑期
    Suspect --> Alive: 收到间接探测或心跳恢复
    Suspect --> Dead: 怀疑超时，移出路由表
    Dead --> [*]
```

节点偶发抖动时先进入 `Suspect` 并通过邻居交叉探测，减少误踢节点和订阅震荡；订阅与节点变更只做增量同步。

---

## 10. 上下行管道与多协议版本兼容下发

在实际物联网场景里，设备既会上报遥测数据，也会接收云端下发的控制指令：

```mermaid
sequenceDiagram
    autonumber
    participant Cloud as 云端应用
    participant Broker as AirMQ Broker
    participant Pipe as 内存处理器管道
    participant Device as 边缘设备 (TCP/TLS)

    Cloud->>Broker: Publish("devices/01/cmd", payload)
    Broker->>Pipe: 匹配下行管道（鉴权 / 参数校验）
    Pipe-->>Broker: 放行
    Broker->>Device: 下发 PUBLISH (QoS 0/1)
    Device->>Broker: Publish("devices/01/ack", payload)
    Broker->>Pipe: 匹配上行管道（校验 / 统计）
    Pipe-->>Broker: 放行
    Broker->>Cloud: 交付回执
```

- **同主题多版本共存**：同一主题下同时有 MQTT 3.1.1 和 5.0 订阅者时，分别缓存 `qos0BytesV3` 与 `qos0BytesV5`，防止 5.0 的属性长度头污染 3.1.1 客户端。
- **MQTT 5.0 请求-响应透传**：原生支持 `ResponseTopic` 与 `CorrelationData`，业务方无需在 JSON 负载里硬编码请求 ID。

---

## 核心数据结构与实测表现汇总

| 技术点 | 所在模块 | 关键实现 | 实际效果 |
| :--- | :--- | :--- | :--- |
| **物理分区 + 64 分片精确表** | `pkg/trie` | 64 分片 `atomic.Pointer[map]` + 128B 填充 | 精确匹配 **20~25 ns/op**，读路径 0 锁、0 分配 |
| **无锁 COW 通配符树** | `pkg/trie` | 不可变 `cowNode` + `MatchInto` 栈缓冲 | 通配符匹配 **83~123 ns/op**，0 锁、0 分配 |
| **懒增长 PacketID 位图** | `pkg/session` | `[]uint64` 按 128B 步进增长 + `TrailingZeros64` | 空闲/QoS 0 占 **0 字节**，活跃会话 O(1) 分配 |
| **懒分配飞行窗口** | `pkg/session` | `map[uint16]*InflightMessage` + `[]uint16` 懒压紧 | 空闲/QoS 0 占 **0 字节**，乱序 ACK 立即释放窗口 |
| **缓存行对齐分片队列** | `pkg/pipeline` | `shard` + `[56]byte` 填充（128B） | 消除多核写入时的缓存行伪共享 |
| **共享编码与原地修补** | `pkg/server` / `pkg/protocol` | `qos0BytesV3/V5` + `PatchPublishPacketID` | QoS 0 扇出单次编码复用；QoS 1/2 免二次编码 |
| **预分配磁盘段缓冲** | `pkg/pipeline` | 16 MB `Truncate` 段文件 + `WriteAt` | 减少文件系统元数据锁，配额内自动滚动回收 |
| **插值令牌桶 & 掩码采样** | `pkg/limiter` | 时间差公式 + 位与抽样 | 无后台定时器开销，低成本统计处理器耗时 |
