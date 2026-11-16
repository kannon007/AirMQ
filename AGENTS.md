# AGENTS.md - AI Agent 协作准则与工程质量规范

本文件是所有在此代码仓库（MQTT Broker）中工作的 AI Agent 与研发人员的**最高协作准则与工程规范**。任何在本项目中执行需求开发、架构演进、代码重构或缺陷修复的 Agent，必须无条件遵守以下条款。

---

## 一、 核心准则：重构与代码清理规范 (Refactoring & Code Hygiene Policy)

> [!IMPORTANT]
> **重构必清理，严禁留垃圾**：任何架构重构、功能替代或模块演进，绝不能只做“增量叠加”，必须同步识别并彻底清理旧的、无用的、被替代的废弃代码与临时文件，始终保持代码库与仓库的精简与干净。

### 1. 清理范围 Checklist (每次重构必须逐项核对)

1. **废弃的方法与接口 (Dead Methods & Interfaces)**
   - 凡已被新设计取代的旧接口方法，必须同步下线或移至受控的兼容层；
   - 彻底删除无引用的死代码（Dead Code）、废弃辅助函数及调试占位逻辑；
   - 严禁在代码库中留下大片被 `//` 注释掉的历史废弃代码，历史记录交由版本控制系统处理。

2. **废弃的结构体与数据字段 (Obsolete Structs & Fields)**
   - 检查并清理各层 DTO、配置模型与核心结构体中不再参与数据流转的冗余字段；
   - 避免无效字段占用序列化反序列化开销及内存带宽。

3. **构建产物与临时文件清理 (Build Artifacts & Temp Files)**
   - 严禁将调试生成的临时日志、抓包 dump、测试产生的段文件（如 `pipeline_spool/*.seg`）、临时 JSON 文件、`pebble_data/`、`badger_data/` 等散落在仓库根目录或提交至版本控制；
   - 本地构建生成的二进制文件（如 `broker.exe`、`bench.exe`）需输出至系统临时目录，测试后必须清理干净。

4. **文档与注释同步修正 (Documentation & Comment Synchronization)**
   - 发生重构或术语调整时，必须同步更新 `README.md`、`docs/*.md`、`.agents/skills/mqtt-core/` 与相关接口注释；
   - 彻底清除代码与文档中已被淘汰的旧模块引用或过时描述，保持专业、一致、准确的表述。

---

## 二、 架构与设计规范 (Architectural & Design Standards)

### 1. 纯 Go 无头内核与双层解耦数据集成体系
- **纯净无前端依赖架构**：AirMQ 定位为纯 Go 工业级嵌入式内核与高性能无头（Headless）MQTT Broker，不耦合 `web/` 前端或独立 `dashboard/` HTTP 控制台；运维可观测性通过 Prometheus `/metrics` 与 `core.Broker` 程序化遥测接口提供。
- **双层解耦的数据集成体系 (`pkg/pipeline`)**：
  - **数据桥接 (Data Bridges / 外部 MQ 连接资源池)**：独立管理 Kafka、Redpanda、NATS 等纯 Go Wire 协议连接端点（Servers）、熔断状态、吞吐指标，并提供实时连通性探测（Ping）；
  - **转发规则 (Rules)**：基于预编译无锁主题通配符（如 `telemetry/#`）匹配消息，在动作配置中**直接关联已配置的数据桥接**并指定目标主题与分区 Key 策略，严禁规则硬编码底层连接细节。

### 2. 高性能无锁与 Fast-Path 准则
- **核心热路径零阻塞**：消息发布（Publish）、规则评估（Rule Evaluate）、本地分发（Dispatch）必须保持纳秒级响应；
- **无锁快照与零内存分配**：
  - 规则引擎与路由器应使用 `atomic.Pointer` 进行无锁读取与原子快照替换；
  - 热路径评估（Fast-Path）必须做到 0 堆内存分配（0 allocs/op），杜绝在核心循环中高频创建临时对象。

### 3. 单二进制静态编译交付
- **零 CGO 强约束**：必须确保 `CGO_ENABLED=0` 纯 Go 静态编译，生成无任何动态链接库依赖的单一二进制文件，支持在物理隔离（Air-Gapped）工业内网开箱即用。

---

## 三、 验证协议与交付标准 (Verification Protocol)

每次修改、重构或交付前，Agent 必须按以下顺序完成闭环验证：

```mermaid
flowchart LR
    A[代码重构与文档同步] --> B[清理废弃代码与冗余]
    B --> C[CGO_ENABLED=0 单元测试通过]
    C --> D[CGO_ENABLED=0 静态构建通过]
    D --> E[运行中进程与端口清理]
    E --> F[全量自动化套件验证]
    F --> G[更新交付报告]
```

1. **清理自查**：确认未遗留任何废弃方法、未使用类型、多余临时文件、构建产物（`.exe`）或孤立注释；
2. **纯 Go 单元测试与集成测试**：
   ```powershell
   $env:CGO_ENABLED="0"; go test -v ./...
   ```
   必须保持 100% 全部 PASS；
3. **纯 Go 静态编译检查**：
   ```powershell
   $env:CGO_ENABLED="0"; go build -o $env:TEMP\airmq-check\ ./cmd/broker ./tools/bench ./examples/...
   Remove-Item -Recurse -Force $env:TEMP\airmq-check -ErrorAction SilentlyContinue
   ```
   确保所有二进制产物 0 错误编译，且仓库工作区不遗留任何 `.exe` 文件；
4. **进程管理准则**：
   - 启动测试或重新编译前，必须主动检查并释放占用的端口（`1883`, `8083`, `8883`, `14567`, `19991+` 等）；
   - 严禁遗留失控的僵尸进程锁定端口或磁盘段文件。
5. **全量自动化回归验证**：
   ```powershell
   .\scripts\run_all_tests.ps1 -SkipBench
   .\scripts\run_all_tests.ps1
   ```

---

## 四、 违规处理与红线

若 Agent 在重构过程中存在以下行为，视为交付不达标：
- ❌ 仅增加新功能，却保留原先被取代的旧方法、旧结构体或无用依赖代码；
- ❌ 在仓库根目录或源码包下遗留测试用的临时数据文件、`*.exe` 二进制产物、临时脚本或垃圾输出；
- ❌ 在文档或注释中保留已被移除模块（如 `web/`、`dashboard/`、`pkg/buffer`、`pkg/plugin/kafka`）的失效引用；
- ❌ 未运行全量测试或 `CGO_ENABLED=0` 静态构建即宣称完成。
