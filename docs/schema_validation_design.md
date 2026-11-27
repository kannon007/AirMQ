# MQTT 消息数据与格式校验架构设计文档 (Schema Validation Design)

本文档定义了 MQTT Broker 核心引擎中的**数据与格式校验器 (Schema Validator)** 架构设计规范与实现路线图，重点解决工业物联网场景下的多格式支持、高性能低延迟约束与统一管道编排。

---

## 一、 行业技术背景与格式选型分析

在物联网与工业数据采集中，MQTT 传输的 Payload 在网络底层统一为不可见的二进制字节流（`[]byte`）。但在业务应用层，数据呈现出明显的**分层分化**特征：

| 数据格式标准 | 行业占比与定位 | 核心优势 | 劣势与挑战 | 典型场景与厂商实现 |
| :--- | :--- | :--- | :--- | :--- |
| **JSON Schema**<br>*(Draft-07 / 2020-12)* | **绝对主流 (75%+)**<br>应用层与半结构化事实标准 | 极高的人机可读性、声明式强表达能力（字段必填、正则、数值区间、枚举）、云原生与微服务生态通用 | 文本体积相对较大，复杂嵌套 Schema 校验 CPU 消耗高 | **EMQX 5.0 Schema Registry**、阿里云 IoT 物模型、AWS IoT Core、ThingsBoard |
| **Google Protobuf**<br>*(Protocol Buffers)* | **次主流 (15~20%)**<br>高吞吐/窄带二进制标准 | 极端紧凑的二进制压缩比、微秒级序列化/反序列化性能、强类型契约 | 依赖编译期 `.proto` 文件，不可直接阅读，在线热更新与动态演进成本高 | 车联网 TSP 底层通道、4G/5G Cat.1 边缘网关、金融级高频行情 |
| **Custom Binary / TLV**<br>*(Tag-Length-Value)* | **工业私有协议 (5~10%)**<br>传统 PLC/传感器总线 | 内存直接对齐、无需任何动态分配、极低功耗 MCU 友好 | 缺乏通用标准，每个设备厂商私有定义 | 电力规约 (104规约)、Modbus RTU over MQTT、水文水利国标报文 |
| **Apache Avro** | **特定流式场景 (<5%)**<br>大数据湖仓标准 | 专为数据流转优化，Schema 集中注册管理 | 边缘端嵌入式 C/Go SDK 较重，不适合端侧设备 | Confluent Kafka Schema Registry、数据湖实时入仓 |

**结论**：校验器架构设计**必须以 JSON Schema 为第一核心**，同时在接口抽象上**完整兼顾 Protobuf 与自定义二进制 TLV 格式**。

---

## 二、 核心架构：多格式校验抽象

校验器在架构上不能仅局限于 JSON 文本，而是抽象为通用的 **`Validator`** 契约接口（参见 `pkg/pipeline/validator.go`）：

```mermaid
classDiagram
    class Validator {
        <<interface>>
        +Name() string
        +Format() PayloadFormat
        +Validate(payload []byte) error
    }
    class JSONValidator {
        -name string
        +Validate(payload) error
    }
    class BinaryValidator {
        -magic []byte
        -minLen int
        -maxLen int
        -verifyTLV bool
        +Validate(payload) error
    }
    class RawValidator {
        -minLen int
        -maxLen int
        +Validate(payload) error
    }

    Validator <|.. JSONValidator
    Validator <|.. BinaryValidator
    Validator <|.. RawValidator
```

### 1. `JSONValidator` (极速内置 + 开放扩展)
- **极速语法与空报文守卫**：先拒绝空报文（`len(payload) == 0` 返回 `ErrPayloadTooShort`），再通过 `json.Valid(payload)` 进行零堆分配语法校验；
- **业务字段与区间扩展**：可通过自定义 `Processor`（如 `examples/03_data_validation`）或传入 `WithValidateOnFail` 进行必填字段、物理量数值区间（如 `temperature ∈ [-50, 120]`）或第三方完整 JSON Schema 检查。

### 2. `BinaryValidator` (二进制 / TLV / Protobuf)
- 支持最小/最大长度检查（`minLen`, `maxLen`）；
- 支持 `WithMagic([]byte)` 固定魔数报头检查（如 `0x56 0x32 0x58 0x01`）；
- 支持 `WithTLVValidation()` 校验 `2B Type + 2B Length + NB Value` 帧长一致性；
- 支持 `WithProtobufFormat()` 标记 Protobuf 二进制载荷格式。

### 3. `RawValidator` (字节边界守卫)
- 极简最小/最大字节长度边界校验，适用于透传二进制流或原始报文长度拦截。

---

## 三、 性能第一要素：零旁路开销准则

格式校验是高频 CPU 密集操作，必须恪守以下性能准则，确保引入校验后**不劣化现有网络 Fast-Path 性能**：

```mermaid
flowchart TD
    A["MQTT PUBLISH 入站"] --> B{"全局是否有校验规则?<br/>(1 次 CPU L1 缓存原子读)"}
    B -->|"否 (Router.HasPipelines() == false)"| C["Fast-Path 裸流转发 (零拷贝 / 0 堆分配)"]
    B -->|"是"| D{"Topic 是否命中校验过滤?<br/>(ART 基数树高效匹配)"}
    D -->|"未命中"| C
    D -->|"命中 (如 telemetry/#)"| E["执行栈上校验 (sync.Pool 0 堆分配)"]
    E --> F{"校验通过?"}
    F -->|"合规"| G["进入正常路由流转 / Kafka 转发"]
    F -->|"不合规"| H{"处置策略 (OnFail)"}
    H -->|"默认 c.Drop()"| I["物理丢弃 (绝不污染下游)"]
    H -->|"WithValidateOnFail"| J["自定义审计 / 死信告警后丢弃"]
```

1. **零旁路开销 (Zero-Bypass Fast-Path)**：
   未绑定校验器的主题或全局未开启管道时，仅消耗 1 次原子加载判断（`~1.09ns`），直接原路进入裸流通道；
2. **空报文严格拦截 (`ValidateProcessor.Match`)**：
   `ValidateProcessor.Match(c)` 仅跳过不匹配主题过滤器的报文；对于命中主题的**空 Payload（0 字节）报文也会进入 `Process`**，确保 Schema / JSON / 二进制长度校验器能够主动拦截空包，绝不放行脏数据；
3. **栈上连续执行与对象池复用 (`sync.Pool`)**：
   管道内各处理器在当前栈上连续同步执行，配合 `messagePool` 与 `contextPool` 消除高频堆分配。

---

## 四、 处置策略与告警扩展 (OnFail Policies)

通过 `NewValidateProcessor(v, core.WithValidateOnFail(...))` 支持灵活的失败处置动作：

1. **默认静默丢弃 (`c.Drop(...)`)**：
   未指定 `onFail` 回调时，校验失败自动调用 `c.Drop("validation failed: " + err.Error())`，在入口处直接物理拦截报文，绝不进入主题树广播、不写入 Retained 存储、不投递给外部 MQ 桥接；
2. **自定义审计 / 死信扩展 (`WithValidateOnFail`)**：
   业务可通过 `WithValidateOnFail(func(c *Context, err error))` 拦截失败报文，按需记录告警日志、更新指标或路由至自定义死信审计通道后执行 `c.Drop(...)`。

---

## 五、 落地与工程交付

1. **统一管道底层 (`pkg/pipeline` / `core`)**：以自洽处理器契约（`Match(c *Context) bool` + `Process(c *Context) error`）构建高性能统一管道底座，与业务完全解耦；
2. **多格式校验器落地**：提供开箱即用的 `RawValidator`、`BinaryValidator`（支持 `WithMagic` 与 `WithTLVValidation` 帧校验）和 `JSONValidator`，通过标准 `core.NewValidateProcessor(v, opts...)` 无缝插入管道；
3. **零分配与极速旁路**：未配置管道的主题原子旁路耗时 `~1.09ns`，管道热路径通过 `sync.Pool` 达成 `0 allocs/op`。
