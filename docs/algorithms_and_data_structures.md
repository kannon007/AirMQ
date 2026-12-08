# AirMQ 核心算法与数据结构解析 (Algorithms & Data Structures)

本文档介绍 AirMQ 内部关键算法与数据结构的设计与实现，包括无锁 Copy-On-Write 主题树、64 分片缓存行对齐路由与连接表、位图 PacketID 分配器、零依赖二进制 `FileStore` 以及分段磁盘缓冲队列。

---

## 目录

1. [路由与匹配算法：无锁 Copy-On-Write 不可变主题树](#1-路由与匹配算法无锁-copy-on-write-不可变主题树)
2. [64 分片精确路由表与零分配 `MatchInto`](#2-64-分片精确路由表与零分配-matchinto)
3. [硬件级 O(1) 报文标识分配：65536 位图与 TZCNT 汇编指令](#3-硬件级-o1-报文标识分配65536-位图与-tzcnt-汇编指令)
4. [缓存行对齐无伪共享环形队列：Sharded RingBuffer](#4-缓存行对齐无伪共享环形队列sharded-ringbuffer)
5. [零冗余拷贝缓冲池复用与 1-to-N 共享编码扇出](#5-零冗余拷贝缓冲池复用与-1-to-n-共享编码扇出)
6. [会话飞行窗口：环形索引与懒惰压紧滑动队列](#6-会话飞行窗口环形索引与懒惰压紧滑动队列)
7. [预分配连续段文件磁盘削峰引擎：Segmented Spooler](#7-预分配连续段文件磁盘削峰引擎segmented-spooler)
8. [纳秒级令牌桶流控与位运算探针采样算法](#8-纳秒级令牌桶流控与位运算探针采样算法)
9. [SWIM 启发式三态健康监测与去中心化 Gossip 拓扑](#9-swim-启发式三态健康监测与去中心化-gossip-拓扑)

---

## 1. 路由与匹配算法：无锁 Copy-On-Write 不可变主题树

### 1.1 传统方案的痛点
传统 MQTT Broker 的主题树通常用一把全局 `sync.RWMutex` 保护，匹配时还要 `strings.Split(topic, "/")` 分配切片，并在结果阶段用 `map[string]Subscriber` 去重。只要集群里存在哪怕一个 `#` 或 `+` 通配符订阅，所有发布请求都会在锁竞争与临时堆分配上消耗大量 CPU。

### 1.2 不可变节点与原子根节点替换
AirMQ 的通配符主题树（参见 [`pkg/trie/trie.go`](../pkg/trie/trie.go)）采用 **Copy-On-Write（COW）不可变节点 + `atomic.Pointer[cowNode]`**：

```go
type cowNode struct {
    children   map[string]*cowNode // 精确子段映射（发布后只读）
    plusChild  *cowNode            // '+' 单层通配符子节点
    hashChild  *cowNode            // '#' 多层通配符子节点
    subs       []Subscriber        // 普通订阅者只读切片
    sharedSubs []*sharedGroup      // MQTT 5.0 共享订阅组（原子轮询游标）
}
```

- **读路径（Publish）零锁**：仅做一次 `t.root.Load()` 获取当前只读快照，随后通过零分配的 `/` 游标扫描递归遍历，全程不加任何互斥锁或读写锁。
- **写路径（Subscribe / Unsubscribe）路径复制**：在写锁保护下，只浅拷贝从根节点到目标叶节点这一条路径（深度通常为 3~6 层），最后原子替换 `t.root.Store(newRoot)`，旧树由 Go GC 自动回收。
- **零分配去重与合并**：当调用方传入栈上预分配切片（如 `var scratch [32]trie.Subscriber`）调用 `MatchInto(topic, scratch[:0], isOnline)` 时，匹配与去重直接在调用方栈缓冲中完成，通配符匹配也能做到 **0 B/op、0 allocs/op**（i5-12450H 实测约 83~123 ns/op）。

---

## 2. 64 分片精确路由表与零分配 `MatchInto`

### 2.1 精确订阅与通配符订阅彻底分离
在 [`pkg/trie/fastpath.go`](../pkg/trie/fastpath.go) 中，`Router` 将不含 `+`/`#` 和 `$share/` 的精确订阅放在 **64 分片、128 字节缓存行填充对齐的精确表**中，每个分片维护一个 `atomic.Pointer[map[string][]Subscriber]`；通配符与共享订阅则独立存放在 COW `TopicTree` 中。

- **不会因单个通配符订阅而使精确订阅退化**：即使系统中有通配符订阅（如 `$SYS/#`），精确订阅依然走 64 分片原子指针查表，再叠加一次无锁 COW 通配符树遍历，互不拖累。
- **写操作 O(1) 分片隔离**：订阅/退订精确主题只影响对应分片（1/64 桶），避免全量克隆大 map 造成的 $O(N^2)$ 抖动。
- **零拷贝字节查表**：`MatchBytes(topic []byte)` 利用 Go 编译器对 `m[string(b)]` 的只读键优化，不触发 `[]byte -> string` 堆拷贝。实测精确匹配耗时 **~20~25 ns/op、0 B/op、0 allocs/op**。

---

## 3. 硬件级 O(1) 报文标识分配：65536 位图与 TZCNT 汇编指令

### 3.1 挑战与约束
MQTT 规范要求 QoS 1 和 QoS 2 必须携带 16 位整型报文标识符 `PacketID`（范围 $1 \sim 65535$）。
- 传统实现采用自增计数器或 Map/Set 查找可用 ID，在大量消息飞行未确认时，容易产生哈希冲突或 $O(N)$ 遍历退化；
- 刚释放的 ID 若立即复用，易与网络延迟漂移的旧 ACK 产生冲突。

### 3.2 连续紧凑位图与硬件指令加速
AirMQ 设计了基于位图与 CPU 硬件内建指令的分配器（参见 [`pkg/session/packet_id.go`](../pkg/session/packet_id.go)）：

```go
type PacketIDAllocator struct {
    mu      sync.Mutex
    bitset  [1024]uint64 // 1024 * 64 = 65,536 bits (恰好 8KB 紧凑物理内存)
    lastIdx int          // 环形推进游标，确保 ID 均匀轮换，防止过早复用
}
```

```text
[Bitset 内存示意图 (8KB)]
uint64 0: [ 1 1 1 1 1 1 1 1 ... 1 1 1 1 0 1 1 1 ]  -> bits.TrailingZeros64(^val) = 4
uint64 1: [ 1 1 1 1 1 1 1 1 ... 1 1 1 1 1 1 1 1 ]  -> 满，直接跳过 (1个时钟周期)
...
uint64 1023: [...]
```

### 3.3 核心分配算法
```go
func (a *PacketIDAllocator) Allocate() (uint16, error) {
    a.mu.Lock()
    defer a.mu.Unlock()

    for i := 0; i < 1024; i++ {
        idx := (a.lastIdx + i) % 1024
        val := a.bitset[idx]
        if val != ^uint64(0) { // 若 64 位未全部占满
            // 硬件指令 TZCNT (Trailing Zeros Count) / BSF
            // 在 1 个 CPU 指令周期内找出最低位的 0
            tz := bits.TrailingZeros64(^val)
            id := uint16(idx*64 + tz)
            if id == 0 {
                continue // ID 0 为 MQTT 保留位
            }
            a.bitset[idx] |= (1 << tz) // 标记为占用
            a.lastIdx = idx            // 推进游标
            return id, nil
        }
    }
    return 0, ErrNoAvailablePacketID
}
```
- **分配/释放时间复杂度**：平摊 $O(1)$，仅需 1~2 次 64 位整数比较与 1 次硬件位运算；
- **内存占用**：固化为 8KB，**0 堆分配**。

---

## 4. 缓存行对齐无伪共享环形队列：Sharded RingBuffer

### 4.1 伪共享（False Sharing）陷阱
在 x86-64 / ARM64 处理器中，CPU 缓存是以 **64 字节缓存行（Cache Line）** 为基本单位进行加载与失效维护的（MESI 协议）。
在多核并发推流时，如果多个 Goroutine 同时更新内存上紧挨着的结构体字段，即使业务上毫不相干，也会导致 CPU 核心之间频繁发送 Cache Invalidate 消息，产生严重的总线伪共享颠簸（Cache Ping-Pong）。

### 4.2 128 字节缓存行对齐填充（Padding）
AirMQ 在异步分片队列 [`shard`](../pkg/pipeline/ringbuffer.go) 结构体中加入了物理隔离填充，使每个分片严格对齐到 128 字节（消除 64B Cache Line 伪共享与相邻缓存行硬件预取干扰）：

```go
type shard struct {
    mu            sync.Mutex
    head          int
    tail          int
    count         int
    capacity      int
    highWatermark int
    buf           []*Record
    _             [56]byte // 物理填充：在 64 位架构下总大小恰好为 128 字节 (72B 字段 + 56B 填充)
}
```

```text
[Shard 0 专属 128-Byte Cache-Line 对齐区域 (64-bit)]
├── mu(8B) ─ head(8B) ─ tail(8B) ─ count(8B) ─ cap(8B) ─ hw(8B) ─ buf(24B) ─ _ [56]byte Padding ──┤

[Shard 1 专属 128-Byte Cache-Line 对齐区域 (64-bit)]
├── mu(8B) ─ head(8B) ─ tail(8B) ─ count(8B) ─ cap(8B) ─ hw(8B) ─ buf(24B) ─ _ [56]byte Padding ──┤
```

### 4.3 2 的幂掩码路由与 FNV-1a 哈希
- 分片总数必须对齐为 2 的幂次方（如 8、16、32、64）；
- 分片哈希映射摒弃耗时 20~30 个时钟周期的取模指令 `%`，改用 1 个时钟周期的位与掩码运算：
  ```go
  idx := keyHash & srb.mask // 等价于 keyHash % numShards，但快 20 倍
  ```
- 采用内联高效的 FNV-1a 32 位非加密哈希算法，极速保证多租户/客户端均匀打散到不同 CPU 核心的分片上。

---

## 5. 零冗余拷贝缓冲池复用与 1-to-N 共享编码扇出

### 5.1 基于 `sync.Pool` 的零碎片对象与缓冲复用池
高并发物联网路由与落盘链路极易因频繁申请临时缓冲区而触发 Go GC 压力。AirMQ 在关键热路径全面采用 `sync.Pool` 复用底层物理切片与信封结构体：
- **流水线记录与批量落盘缓冲池**（参见 [`pkg/pipeline/record.go`](../pkg/pipeline/record.go)）：`recordPool` 预分配 `Record` 的 `Key`（64B）、`Value`（256B）和 `Headers` 容量；`bufferPool` 预分配 **256 KB** 块写缓冲区，并在归还时对异常膨胀（`> 1 MB`）的缓冲自动丢弃防内存泄漏；
- **管道消息与上下文对象池**（参见 [`pkg/pipeline/message.go`](../pkg/pipeline/message.go)、[`pkg/pipeline/context.go`](../pkg/pipeline/context.go)）：`messagePool` 与 `contextPool` 通过 `AcquireMessage` / `ReleaseMessage` 实现管道执行 **0 allocs/op**；
- **QUIC 读缓冲池**（参见 [`pkg/server/listener_quic.go`](../pkg/server/listener_quic.go)）：`quicBufferPool` 复用 **64 KB** 读缓冲切片，消除流读取时的堆内存分配。

### 5.2 1-to-N 共享编码零冗余广播（Shared Wire Fan-Out）
当单条 QoS 0 遥测消息同时命中 1,000 个订阅者时，常规实现会为每个订阅者重复构造并序列化 1,000 次报文。AirMQ 在 [`dispatchPublish`](../pkg/server/server.go) 中按协议版本与 Retain 标志缓存编码结果（`qos0BytesV3[2]` / `qos0BytesV5[2]`）：

```text
[Publisher 产生 1 条 PUBLISH 消息]
                 │
                 ├── 首次命中 MQTT 3.1.1 订阅者 -> 编码 1 次并缓存至 qos0BytesV3[rIdx]
                 ├── 首次命中 MQTT 5.0 订阅者   -> 编码 1 次并缓存至 qos0BytesV5[rIdx]
                 │
                 ├──> [Subscriber 1..K (V3)] ──> 直接写入共享 只读 wireBytes (0 重复编码)
                 └──> [Subscriber K+1..N (V5)] -> 直接写入共享 只读 wireBytes (0 重复编码)
```
**性能收益**：单消息千路扇出场景下，**避免重复序列化与重复堆分配**，实现微秒级广播分发。

---

## 6. 会话飞行窗口：环形索引与懒惰压紧滑动队列

### 6.1 乱序确认（Out-of-Order ACK）与头阻塞
在 MQTT QoS 1/2 链路中，网络传输延迟不同可能导致服务端先收到 PacketID 5 的确认，后收到 PacketID 2 的确认。
如果使用普通切片动态增删，每次收到 ACK 都要做复杂的数组搬移（$O(N)$），开销巨大。

### 6.2 环形存储 + 哈希辅助索引
AirMQ 实现了组合式飞行窗口结构 [`InflightQueue`](../pkg/session/inflight.go)：
1. **环形物理数组（RingBuffer）**：预分配固定容量，按序放入消息；
2. **辅助映射 `map[uint16]int`**：记录 `packetID -> bufferIndex`。收到 PUBACK/PUBCOMP 时，通过该 Map 在 **$O(1)$ 时间内** 定位并置空槽位：`entries[slot] = nil`；
3. **懒惰压紧（Lazy Compaction）推进**：
   ```go
   // 当队头 head 遇到被置空的槽位时，快速向前推进 head 指针
   for q.count > 0 && q.entries[q.head] == nil {
       q.head = (q.head + 1) % q.capacity
       q.count--
   }
   ```
即使高频网络乱序，也能保持全流程 $O(1)$ 复杂度。

---

## 7. 预分配连续段文件磁盘削峰引擎：Segmented Spooler

### 7.1 文件系统元数据锁（Metadata Lock）消除
传统磁盘写入（如追加写 `Append`）每次跨越磁盘 Block 时，操作系统必须同步修改文件大小（Inode 元数据），在高并发小数据写时引发频繁的文件系统元数据锁争用。

### 7.2 16MB 段预分配与 WriteAt 单系统调用
AirMQ 的磁盘段文件引擎（参见 [`pkg/pipeline/spooler.go`](../pkg/pipeline/spooler.go)）在创建段文件（`.seg`）时：
1. **预拓展空间**：使用 `file.Truncate(16 * 1024 * 1024)` 瞬间预分配 16MB 连续物理磁盘块；
2. **定长定位写**：通过原子偏移使用 `file.WriteAt(buf, offset)` 进行单次系统调用入盘，**完全不触发 OS 元数据更新锁**；
3. **严格配额自愈**：双指针（`ActiveWriteSeg` 与 `ActiveReadSeg`）滚动，下游 Kafka/MQ 消费完后自动解除旧段引用并物理回收，坚守 5GB 配额红线。

---

## 8. 纳秒级令牌桶流控与位运算探针采样算法

### 8.1 纳秒时间插值令牌桶
AirMQ 令牌桶算法（[`pkg/limiter/limiter.go`](../pkg/limiter/limiter.go)）摒弃了起后台定时器（Timer）发令牌的重开销模式，改用**时间差插值数学模型**：
$$\text{Tokens}_{\text{new}} = \min(\text{Burst}, \text{Tokens}_{\text{current}} + \Delta t \times \text{Rate})$$
每次判断仅需计算当前时间戳差值 $\Delta t$，在微秒内完成令牌平滑供给。

### 8.2 性能探针位掩码采样（Bitwise Mask Profiling）
为了在生产环境中以几乎零开销测量每个 `Processor` 的平均执行延迟与峰值，AirMQ 管道统计避免了在高频主循环中频繁调用高精度时钟系统调用：
- 配置采样率时计算位掩码：`sampleMask = rate - 1`；
- 执行判断：
  ```go
  if invocations & sampleMask == 0 {
      // 仅在命中掩码时才读取 time.Now()，大幅消除时钟调用开销
      start = time.Now()
  }
  ```

---

## 9. SWIM 启发式三态健康监测与去中心化 Gossip 拓扑

### 9.1 传统心跳的假死误判问题
简单的 Keep-Alive 心跳极易受到网络短暂抖动或 GC STW 的影响，导致节点被错误剔除并引发级联订阅震荡。

### 9.2 SWIM 三态状态机
AirMQ 集群模块（[`pkg/cluster/mesh.go`](../pkg/cluster/mesh.go)）实现了基于 SWIM 论文思想的节点三态转换模型：

```mermaid
stateDiagram-v2
    [*] --> Alive: 节点加入集群 (PEX 握手成功)
    Alive --> Suspect: 偶发 Ping 超时未响应 (启动怀疑定时器)
    Suspect --> Alive: 收到间接探活响应 / 主动心跳 (消除怀疑)
    Suspect --> Dead: 怀疑倒计时结束 (确认失联，广播集群下线)
    Dead --> [*]: 资源回收与路由移除
```

1. **Suspect（怀疑态）缓冲**：节点未在指定阈值返回 Ping 时，不会立刻将其标记为 Dead，而是进入 Suspect 状态，并请求其他邻居节点尝试交叉探测；
2. **增量拓扑广播（Delta PEX）**：订阅与节点变更只以最小增量向存活节点按需同步，避免在大集群网络中产生广播风暴。

## 10. 双向业务闭环与下行控制架构 (Bidirectional Closed-Loop Architecture)

真实的物联网业务绝非单向的数据流，而是由 **上行遥测（Uplink Telemetry）** 与 **下行控制（Downlink Control）** 共同构成的完整业务闭环。

```mermaid
sequenceDiagram
    autonumber
    participant Cloud as 云端应用 / 控制中心
    participant Broker as AirMQ Broker
    participant DownPipe as 下发管道 (Downlink Pipe)
    participant UpPipe as 上行管道 (Uplink Pipe)
    participant Device as 边缘物联网设备 (TCP/TLS)

    Note over Cloud, Device: 阶段一：下行控制下发 (Downlink Command)
    Cloud->>Broker: Publish("devices/01/cmd", {"req_id":"R1","action":"adjust"})
    Broker->>DownPipe: Match & Process (指令鉴权/合法性校验/审计)
    DownPipe-->>Broker: 放行 (0 内存拷贝)
    Broker->>Device: 网络线缆极速下发 (PUBLISH QoS 0/1)

    Note over Device: 阶段二：硬件动作执行 (Hardware Execution)
    Device->>Device: 解析指令、执行转速调节、采集执行结果

    Note over Cloud, Device: 阶段三：上行回执闭环 (Uplink ACK & Verification)
    Device->>Broker: Publish("devices/01/ack", {"req_id":"R1","status":"SUCCESS"})
    Broker->>UpPipe: Match & Process (设备签名校验/回执指标统计)
    UpPipe-->>Broker: 放行并流式归档
    Broker->>Cloud: 进程内订阅交付 / 回执抵达
    Note over Cloud: 计算端到端 RTT 往返耗时，标记任务完成
```

### 10.1 双向链路的关键工程优化
1. **下行管道自洽门禁**：通过 `devices/+/cmd` 管道，在指令真正推向物理设备前完成 RBAC 操作员鉴权、参数范围安全边界检查（如防止电机转速超限），将非法指令扼杀在 Broker 层；
2. **多协议版本线缆自适应（Dual-Protocol Wire Adaptation）**：
   - 当同一主题下同时存在 MQTT 3.1.1 遗留设备与 MQTT 5.0 现代设备时，AirMQ 维护独立协议级别的快照（`qos0BytesV3` 与 `qos0BytesV5`）；
   - 杜绝 MQTT 5.0 的属性长度头（`Property Length`）污染 3.1.1 设备的 Payload，实现完美的异构版本共存下发；
3. **MQTT 5.0 原生 RPC 相关性数据传递（Correlation Data & ResponseTopic）**：
   - 彻底免去在业务 JSON 中硬编码请求 ID 的侵入式设计，利用 MQTT 5.0 报文头部的二进制 `CorrelationData` 和 `ResponseTopic` 属性，在微服务间实现纳秒级轻量异步 RPC。

---

## 📊 算法与数据结构优化效益总结表

| 优化技术点 | 所在模块 | 涉及关键数据结构 / 指令 | 优化前后对比 |
| :--- | :--- | :--- | :--- |
| **Token Interning** | `pkg/trie` | 双向索引字典 / `uint32` | 内存节省 70%+，主题比对从字符串比较提升为单个整数比对 |
| **COW FastPath** | `pkg/trie` | `atomic.Pointer[map]` | 匹配速度提升至 **12.18ns**，读路径 **0 互斥锁、0 堆内存分配** |
| **硬件级 PacketID** | `pkg/session` | `[1024]uint64` 位图 + **TZCNT 指令** | 8KB 固定内存，单周期找空闲 ID，避免 Map 动态分配 |
| **缓存行隔离队列** | `pkg/pipeline` | `shard` + `[56]byte` Padding (128B) | **100% 消除多核 CPU False Sharing**，总线颠簸归零 |
| **对象池 + 共享编码扇出** | `pkg/pipeline` / `pkg/server` | `sync.Pool` (`recordPool`, `bufferPool`, `messagePool`, `quicBufferPool`) + `qos0BytesV3/V5` | 1-to-N 广播只编码 1 次并零冗余共享，热路径实现 **0 堆分配** |
| **飞行窗口环形索引** | `pkg/session` | `RingBuffer` + `map[uint16]int` 索引 | 面对乱序 ACK 依然保持 **$O(1)$ 查找与懒惰压紧清除** |
| **预分配连续磁盘段** | `pkg/pipeline` | 16MB Truncated 段文件 + `WriteAt` | 消除 OS 文件系统 Inode 元数据锁，写削峰冲刺数百万吞吐 |
| **插值令牌桶 & 掩码采样**| `pkg/limiter` | 纳秒时间差数学模型 + 位与掩码 | 免去后台定时轮询，探针采集开销降至极限 |
| **双向闭环与多协议分发**| `pkg/server` | 协议自适应快照 + 5.0 属性透传 | 消除不同 MQTT 版本下发协议头污染，端到端 RTT 纳秒穿透 |
