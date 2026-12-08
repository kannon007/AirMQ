# AirMQ Core 完整 API 规范与配置速查 (API Reference)

本文档是 `AirMQ (github.com/kannon007/AirMQ/core)` 的全量导出接口、结构体与配置项技术规格手册。无论是 AI 编程助手生成嵌入式代码，还是架构师与研发人员定制开发，均可据此快速查阅。

---

## 目录

1. [Broker 核心与选项 (Broker & Options)](#1-broker-核心与选项-broker--options)
2. [进程内通信 (In-Process Pub/Sub)](#2-进程内通信-in-process-pubsub)
3. [程序化遥测、规则桥接与管理 API (Telemetry & Management)](#3-程序化遥测规则桥接与管理-api-telemetry--management)
4. [管道编排与运行上下文 (Pipe & Context)](#4-管道编排与运行上下文-pipe--context)
5. [消息信封与内存池 (Message & Pool)](#5-消息信封与内存池-message--pool)
6. [开箱即用处理器与校验器 (Built-in Processors & Validators)](#6-开箱即用处理器与校验器-built-in-processors--validators)

---

## 1. Broker 核心与选项 (Broker & Options)

### 构造与生命周期

```go
func NewBroker(opts ...Option) (*Broker, error)
func (b *Broker) Start() error
func (b *Broker) Ready() <-chan struct{}
func (b *Broker) WaitReady(ctx context.Context) error
func (b *Broker) Stop(ctx context.Context) error
func (b *Broker) Server() *server.Server
```

- `Start()`: 阻塞启动已配置的所有传输层监听器（TCP、TLS、WS、QUIC）及集群 Mesh 引擎。
- `Ready()`: 返回在所有已配置传输监听器就绪后关闭的只读通知通道。
- `WaitReady(ctx)`: 阻塞等待 Broker 就绪或 `ctx` 取消/超时，替代脆弱的 `time.Sleep` 启动等待。
- `Stop(ctx)`: 优雅关闭连接池、集群广播下线、持久化存储落盘与释放网络端口。

### 配置选项列表 (`Option`)

| 配置函数 | 入参类型 | 默认值 | 详细说明 |
| :--- | :--- | :--- | :--- |
| `WithTCP(addr)` | `string` | `":1883"` | 绑定 MQTT 监听地址，支持带协议格式（如 `tcp://0.0.0.0:1883`）。 |
| `WithMulticore(multicore)` | `bool` | `true` | 是否启用 gnet 多核事件循环（Event-Loop）提高并发吞吐。 |
| `WithReusePort(reusePort)` | `bool` | `true` | 是否开启系统底层套接字 `SO_REUSEPORT` 特性。 |
| `WithStore(s)` | `MessageStore` | - | 注入开发者自定义实现的底层存储引擎。 |
| `WithMemoryStore()` | - | 默认启用 | 内存级会话与 Retain 存储，纳秒级读写，重启不保留。 |
| `WithFileStore(dataDir)` | `string` | - | 挂载内置零依赖纯 Go 二进制持久化存储（延迟至 `NewBroker` 阶段打开，确保 `WithSyncWrites` / `WithMaxOfflinePerClient` 在 WAL/分段恢复前生效）。 |
| `WithFileStoreOptions(dataDir, opts)` | `string, FileStoreOptions` | - | 挂载内置二进制 `FileStore` 并直接透传 `FileStoreOptions`（`SyncWrites`、`MaxOfflinePerClient`、`SegmentBytes`、`CompactBytes`），在恢复前生效。 |
| `WithSyncWrites(sync)` | `bool` | `false` | 控制 `FileStore` 是否每次写入同步 fsync 刷盘（恢复前生效）。 |
| `WithTransport(l)` | `TransportListener` | - | 注入自定义传输监听器，随 `Start()` 启动并随 `Stop()` 优雅关闭。 |
| `WithMaxOfflinePerClient(limit)` | `int` | `10000` | 配置单客户端离线消息队列上限（`<= 0` 表示不限制，恢复前生效）。 |
| `WithHookManager(mgr)` | `*hook.Manager` | - | 配置自定义生命周期与认证钩子管理器。 |
| `WithHook(h)` | `Hook` | - | 注册单个认证、鉴权或消息生命周期钩子。 |
| `WithStaticAuth(cfg)` | `StaticAuthConfig` | - | 启用内置 `StaticAuthHook`（支持 bcrypt/SHA-256 密码与有序主题 ACL）。 |
| `WithBuildVersion(version)` | `string` | `"1.0.0"` | 通过 `server.Config.BuildVersion` 设置该 Broker 实例的版本号（不修改全局状态）。 |
| `WithWebSocket(addr, path)` | `string, string` | - | 开启 MQTT over WebSocket 监听（如 `":8083"`, `"/mqtt"`）。 |
| `WithWebSocketTLS(addr, path, cert, key)` | `string, string, string, string` | - | 开启 MQTT over 安全 WebSocket (WSS) 监听。 |
| `WithTLS(cfg)` | `TLSConfig` | - | 开启 TLS 1.2/1.3 监听，支持配置证书、私钥以及 mTLS 双向认证。 |
| `WithQUIC(cfg)` | `QUICConfig` | - | 开启基于 UDP 的 MQTT over QUIC (RFC 9000) 传输协议监听，支持 0-RTT 与连接迁移。 |
| `WithRateLimit(cRate, cBst, pRate, pBst)` | `float64...` | - | 细粒度令牌桶限流：全局连接建连速率/突发与发布 QPS/突发。 |
| `WithIPRateLimit(ipRate, ipBurst)` | `float64, int64` | - | 配置按源 IP 维度的连接握手速率与突发容量限流。 |
| `WithMaxConnections(n)` | `int` | `0` (不限) | 设置所有传输监听器允许的最大并发连接数。 |
| `WithMaxSubscriptions(n)` | `int` | `0` (不限) | 设置单客户端会话允许的最大活跃订阅数。 |
| `WithMaxTopicLevels(n)` | `int` | `0` (不限) | 设置允许的最大主题层级深度（按 `/` 分隔）。 |
| `WithMaxPacketSize(size)` | `uint32` | `4MB` | 设置认证后允许的最大入站 MQTT 报文长度（字节）。 |
| `WithWriteTimeout(d)` | `time.Duration` | `5s` | 设置 TLS/WebSocket 连接的写超时时间。 |
| `WithMetrics(addr)` | `string` | - | 启用专用的 Prometheus HTTP 监控指标拉取端点（如 `":8080"`，含 `/metrics`、`/healthz`、`/readyz`）。 |
| `WithPipeline(driver, cfg, filters, spoolDir)` | `string, map[string]any, []string, string` | - | 启用统一 Bridge/Rule 异步流式管道（支持 `kafka`、`redpanda`、`nats`、`stdout`、`mock`），自动注册默认 Bridge 与 Rule。 |
| `WithPipelineSpool(batchSize, flushMs, maxQuotaGB)` | `int, int, int` | `1000, 20, 5` | 调优管道批量落盘与磁盘削峰参数（批大小、刷新超时 ms、最大配额 GB）。 |
| `WithCluster(nodeID, addr, seeds)` | `string, string, []string` | - | 启动去中心化 Gossip (PEX/SWIM) 分布式集群网格。 |
| `WithClusterSecret(secret)` | `string` | `""` | 配置集群节点间 HMAC-SHA256 双向握手认证共享密钥。 |
| `WithClusterPeers(peers)` | `[]string` | - | 指定静态集群节点（形如 `["node-2=192.168.1.12:19992"]`）。 |
| `WithClusterTLS(serverTLS, clientTLS)` | `*tls.Config, *tls.Config` | - | 为集群节点间 RPC 网格连接配置双向 TLS 加密传输。 |
| `WithMiddleware(topicFilter, processors...)` | `string, ...Processor` | - | 为指定主题通配符直接串联一个或多个进程内同步处理器中间件。 |
| `WithPipe(topicFilter, pipe)` | `string, *Pipeline` | - | 为指定主题通配符绑定一个预组装的同步 `Pipe` (`Pipeline`)。 |
| `WithProcessor(topic, name, proc)` | `string, string, Processor` | - | 快速为指定主题绑定单个命名同步处理器。 |

---

## 2. 进程内通信 (In-Process Pub/Sub)

无需经过 TCP/IP 协议栈序列化与反序列化，可在宿主进程内以极低开销分发与消费数据：

```go
// 发布消息到 Broker，自动触发主题路由、规则管道、本地订阅者及集群广播
func (b *Broker) Publish(topic string, payload []byte, qos byte, retain bool) error
func (b *Broker) PublishMessage(topic string, qos byte, retain bool, payload []byte) error

// 进程内订阅指定主题（支持 MQTT 通配符 '+' 和 '#'）
// 返回一个取消订阅的闭包函数
func (b *Broker) Subscribe(filter string, qos byte, handler MessageHandler) (func(), error)

// 进程内订阅并显式获取唯一订阅 ID
func (b *Broker) SubscribeInternal(filter string, handler func(topic string, payload []byte)) (string, func(), error)

// 根据订阅 ID 注销内部监听
func (b *Broker) UnsubscribeInternal(id string) error
```

---

## 3. 程序化遥测、规则桥接与管理 API (Telemetry & Management)

`core.Broker` 直接暴露只读快照查询与动态治理接口，无需 HTTP Dashboard 即可在宿主 Go 服务中实现完整运维控制面：

```go
// 节点运行概览、客户端、订阅、保留消息、监听器与集群拓扑
func (b *Broker) GetOverview() OverviewStats
func (b *Broker) GetClients(page, limit int, query string) ([]ClientSummary, int)
func (b *Broker) GetClientDetail(clientID string) (*ClientDetail, bool)
func (b *Broker) KickClient(clientID string) error
func (b *Broker) GetSubscriptions(page, limit int, query string) ([]SubscriptionSummary, int)
func (b *Broker) UnsubscribeClient(clientID, topic string) error
func (b *Broker) GetRetainedMessages() ([]RetainedSummary, error)
func (b *Broker) DeleteRetainedMessage(topic string) error
func (b *Broker) GetListeners() []ListenerSummary
func (b *Broker) GetClusterNodes() ClusterSummary

// 流式管道、多桥接资源 (Bridges) 与转发规则 (Rules) 动态治理
func (b *Broker) GetPipelineStatus() *PipelineSummary
func (b *Broker) GetRegisteredDrivers() []string
func (b *Broker) GetBridges() []BridgeStatus
func (b *Broker) GetBridge(id string) (*BridgeStatus, error)
func (b *Broker) UpdateBridge(br Bridge) error
func (b *Broker) DeleteBridge(id string) error
func (b *Broker) PingBridge(ctx context.Context, id string) (*RulePingResult, error)
func (b *Broker) GetRules() []RuleStatus
func (b *Broker) GetRule(id string) (*RuleStatus, error)
func (b *Broker) UpdateRule(r Rule) error
func (b *Broker) DeleteRule(id string) error
func (b *Broker) PingRule(ctx context.Context, id string) (*RulePingResult, error)
func (b *Broker) TestMatchTopic(topic string) []string

// 进程内管道动态热插拔
func (b *Broker) AddProcessor(topicFilter, name string, proc Processor)
func (b *Broker) AddProcessorFunc(topicFilter, name string, matchFn func(c *Context) bool, processFn func(c *Context) error)
func (b *Broker) Handle(topicFilter string, p *Pipeline)
func (b *Broker) RemovePipeline(topicFilter string) bool
func (b *Broker) GetPipeline(topicFilter string) (*Pipeline, bool)
func (b *Broker) PipelineRouter() *Router
```

---

## 4. 管道编排与运行上下文 (Pipe & Context)

### 核心接口契约：`Processor`

每个处理器严格具备以下两个方法，由处理器自己决定是否处理，实现自治与解耦：

```go
type Processor interface {
    // Match 决定当前处理器是否应该处理该上下文。
    // 返回 true 进入 Process，返回 false 零开销跳过。
    Match(c *Context) bool

    // Process 执行具体业务处理逻辑。
    // 处理成功返回 nil；中断或拦截调用 c.Drop() 或 c.Abort()。
    Process(c *Context) error
}
```

### 管道管理器：`Pipe`

```go
// 创建一个全新管道
func NewPipe() *Pipe

// 链式追加命名处理器 (推荐明确命名以利于监控)
func (p *Pipe) Add(name string, proc Processor) *Pipe

// 链式追加闭包形式的处理器
func (p *Pipe) AddFunc(name string, matchFn func(c *Context) bool, processFn func(c *Context) error) *Pipe

// 获取所有处理器的实时指标快照（无锁/低开销）
func (p *Pipe) Stats() []ProcessorStats

// 输出对齐格式化的 ASCII 监控报表
func (p *Pipe) PrintStats() string

// 配置延迟探针采样率（1 为 100% 全量采集；16 为 1/16 采样降低时钟系统调用）
func (p *Pipe) SetSampleRate(rate int) *Pipe

// 获取已注册处理器数量
func (p *Pipe) Len() int

// 获取所有处理器的名称切片
func (p *Pipe) ProcessorNames() []string

// 清空所有处理器
func (p *Pipe) Clear() *Pipe

// 复制一份带有独立统计指标的管道副本
func (p *Pipe) Clone() *Pipe
```

### 运行上下文：`Context`

`Context` 贯穿整个处理管道，内嵌标准 `context.Context`，并提供流转控制：

```go
type Context struct {
    context.Context
    Message *Message // 当前流转的消息信封
}

// 业务主动过滤/丢弃消息，不再向下游处理器或本地客户端分发（不产生 Fatal 错误）
func (c *Context) Drop(reason string)
func (c *Context) IsDropped() bool
func (c *Context) DropReason() string

// 致命异常中断管道执行，后续处理器不再执行
func (c *Context) Abort(err error)
func (c *Context) IsAborted() bool
func (c *Context) Error() error

// 跨处理器传递元数据（基于轻量上下文 Map）
func (c *Context) Set(key string, val any)
func (c *Context) Get(key string) (any, bool)
```

---

## 5. 消息信封与内存池 (Message & Pool)

### 数据结构 `Message`

```go
type Message struct {
    ID        string            // 消息全局唯一标识
    Topic     string            // MQTT 发布主题
    Payload   []byte            // 消息体原始切片
    QoS       byte              // 服务质量等级 (0, 1, 2)
    Retain    bool              // 是否为保留消息
    Timestamp time.Time         // 进入管道的时间戳
    ClientID  string            // 发布者客户端 ID（内部事件为 "$internal"）
    Username  string            // 发布者用户名
    Headers   map[string]string // 协议元数据
    Attrs     map[string]any    // 处理器之间共享的自定义属性
}
```

### 零分配内存池 (Zero-Allocation Pool)

在百万级 QPS 处理链路中，**严禁使用 `new(Message)`**，必须通过对象池获取与回收：

```go
// 从复用池获取干净的 Message 实例
msg := core.AcquireMessage()
defer core.ReleaseMessage(msg)

// 修改或更新 Payload
msg.SetPayload(newBytes)
msg.SetTopic("new/topic")
msg.SetHeader("X-Trace-ID", "trace-12345")
msg.SetAttr("parsed_data", myStruct)
```

---

## 6. 开箱即用处理器与校验器 (Built-in Processors & Validators)

### 常用内置处理器

1. **`AuthProcessor`（认证拦截）**：
   ```go
   core.NewAuthProcessor(
       allowFn func(clientID, username string) bool,
       opts ...AuthOption,
   )
   // Options:
   // core.WithAuthTopic("secure/#")
   // core.WithAuthMatch(customMatchFn)
   ```
2. **`ValidateProcessor`（格式校验）**：
   > 注：`Match()` 仅跳过不匹配主题的消息；对于命中主题的 **0 字节空 Payload 也会进入 `Process()`**，以便 `JSONValidator`/`RawValidator`/`BinaryValidator` 拦截空包。
   ```go
   core.NewValidateProcessor(
       v Validator,
       opts ...ValidateOption,
   )
   // Options:
   // core.WithValidateTopic("telemetry/#")
   // core.WithValidateOnFail(func(c *Context, err error))
   // core.WithValidateMatch(customMatchFn)
   ```
3. **`ForwardProcessor`（数据桥接与转发）**：
   ```go
   core.NewForwardProcessor(
       sinkFn func(msg *Message) error,
       passthrough bool, // true 表示同时允许消息继续投递给本地订阅者
       opts ...ForwardOption,
   )
   // Options:
   // core.WithForwardTopic("export/#")
   // core.WithForwardMatch(customMatchFn)
   ```
4. **`TransformProcessor`（消息修改与清洗）**：
   ```go
   core.NewTransformProcessor(
       transformFn func(msg *Message) error,
       opts ...TransformOption,
   )
   ```
5. **`FilterProcessor`（谓词过滤）**：
   ```go
   core.NewFilterProcessor(func(msg *Message) bool {
       return len(msg.Payload) > 0
   })
   ```

### 校验器 (`Validator`)

| 构造器 | 适用格式 | 特性与配置项 |
| :--- | :--- | :--- |
| `NewJSONValidator(name)` | `json` | 极速 JSON 语法合规性检查（0 堆内存分配校验）。 |
| `NewBinaryValidator(name, min, max, opts...)` | `raw` / `tlv` / `protobuf` | 校验最小/最大字节数。<br>• `WithMagic([]byte)`: 头部魔数匹配；<br>• `WithTLVValidation()`: TLV 帧长一致性校验；<br>• `WithProtobufFormat()`: 标记为 Protobuf。 |
| `NewRawValidator(name, min, max)` | `raw` | 极简字节长度边界守卫。 |
