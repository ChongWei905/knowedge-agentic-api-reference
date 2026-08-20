# KnowEdge SDK 对外接口文档（建树 + 问答）

> 本文面向 **KnowEdge 核心/产品开发人员**与 **SDK 集成开发人员**，用于说明如何注入 LLM、VLM、Embedding 与 DbClient，并完成建树、向量索引和问答集成。
>

**怎么读这份文档**：先看[一、端到端总览](#一端到端总览)跑通一个完整流程；需要实现适配器、注入实例时看[三、注册扩展](#三注册扩展)；需要查某个接口的入参/输出细节时看对应的四（build）/五（query）/六（任务运行时）；错误处理统一在[八、错误模型](#八错误模型)。

术语约定：

| 术语 | 含义 |
|---|---|
| KnowEdge 开发方 | 负责 core、共享 runtime、SDK 门面以及 KnowEdge 产品适配层的研发与维护 |
| SDK 集成方 | 负责在目标系统中注入模型、存储、任务状态和可观测性实现，并调用 SDK 公共接口 |
| 调用方 | 发起某次 build/query 调用并持有对应 TaskHandle 的代码或进程 |
| Provider 实现 | 满足 SDK Protocol，并把领域请求映射到具体模型服务、数据库或对象存储的实现 |

---

## 一、端到端总览

一个完整的集成示例：初始化 client → 异步建树并写入存储 Provider → 从任务事件读取进度与日志 → 取树问答。

```python
from know_edge.sdk import ClientConfig, KnowEdgeClient, OutputMode

client = KnowEdgeClient(
    ClientConfig(
        # 以下均为调用方预先初始化的实例。
        # 凭据、endpoint、连接池均由实例自身持有。
        chat_client=injected_chat_client,
        embedding_client=injected_embedding_client,
        # DB 注入：下游实现 DbClient（5 个标准 DB 原语），build/query 共用；
        # 字段塑形/scope 过滤/查询构造全在 KnowEdge 内部 DbTreeStore。
        db_client=injected_db_client,
        # 持久对象存储：下游实现 FileSystem（OBS/S3/本地），处理持久 source/导出物/图片
        file_system=injected_file_system,
        # 扫描件 PDF 建树视觉能力（条件必填）：下游适配器示例见 十
        vision_client=injected_vision_client,   # TOC 视觉抽取/问答视觉（文本级）
        vlm_client=injected_vlm_client,         # 页面 VLM 识别（block 级）
        # task-scoped 临时数据缓存；不传则用内置 MemoryCache
        cache_system=None,
    )
)

# ======================================================================
# 1. 建树：提交即返回 TaskHandle，不阻塞调用线程
# ======================================================================
# 源文件由调用方读取为 bytes 后投递（SDK 公开契约不暴露本地路径读取）。
pdf_bytes = Path("/data/reports/WALMART_2024Q1_10Q.pdf").read_bytes()

build_task = client.submit_build(
    input_bytes=pdf_bytes,
    input_name="WALMART_2024Q1_10Q.pdf",
    doc_id="7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b",
    tree_mode="pro",
    output_json="reports/WALMART_2024Q1_10Q.tree.json",
    scope={"workspace_id": "ws-tenant-a", "owner_id": "user-001"},
    run_callback=observability_callback,
)

print(build_task.task_id)
for event in build_task.events():
    print(event.sequence, event.event_type, event.stage, event.progress_current)

build_result = build_task.result()
assert build_result.status == "completed"
doc_id = build_result.doc_id

# SDK 建树固定包含向量索引阶段：
# - chat/embedding/db/fs 四实例均为必需依赖，缺一在提交阶段直接报错；
# - build 固定 build_vectors=True，不允许静默跳过向量化/发布阶段。

# ======================================================================
# 2. 问答：Build 与 Query 使用同一套任务模型
# ======================================================================
query_task = client.submit_query(
    question="2024年第一季度沃尔玛总营收是多少？同比增长多少？",
    document_ids=[doc_id],
    scope={"workspace_id": "ws-tenant-a", "owner_id": "user-001"},
    output=OutputMode.ANSWER,
    policy="precise",
    run_callback=observability_callback,
)

query_result = query_task.result()
print(query_result.answer)
print(query_result.candidates)
print(query_result.citations)

# ======================================================================
# 3. 取消与失败重试
# ======================================================================
running_task = client.submit_build(
    input_bytes=Path("/data/reports/large-report.pdf").read_bytes(),
    input_name="large-report.pdf",
)
running_task.cancel(reason="user_cancel")
# 取消不返回 BuildResult，result() 抛 TaskCancelledError。
try:
    running_task.result()
except TaskCancelledError:
    pass

# retry 创建新任务，不复用原 task_id；新任务的 retry_of 指向旧任务。
# 失败不返回 BuildResult，result() 原样重抛任务异常；retry() 仅对 failed 任务可用。
failed_task = client.submit_build(
    input_bytes=Path("/data/reports/invalid-report.pdf").read_bytes(),
    input_name="invalid-report.pdf",
)
try:
    failed_task.result()
except Exception:
    # failed_task.status() == TaskStatus.FAILED
    retry_task = failed_task.retry()
    assert retry_task.task_id != failed_task.task_id
    assert retry_task.retry_of == failed_task.task_id
```

上面用到的 `observability_callback`、`injected_*` 实例来自第三章[注册扩展](#三注册扩展)。`TaskHandle` 的全部方法（`result`/`aresult`/`events`/`astream_events`/`cancel`/`retry`/`progress`/`status`）详见[六、任务运行时](#六任务运行时)。

### 同步兼容入口

原有同步调用方式保留。同步入口内部等价于 submit 后等待 result，业务入参与返回 DTO 不变：

```python
build_result = client.build(
    input_bytes=Path("/data/reports/WALMART_2024Q1_10Q.pdf").read_bytes(),
    input_name="WALMART_2024Q1_10Q.pdf",
    tree_mode="pro",
    scope={"workspace_id": "ws-tenant-a", "owner_id": "user-001"},
)

result = client.query(
    question="2024年第一季度沃尔玛总营收是多少？同比增长多少？",
    document_ids=[build_result.doc_id],
    output=OutputMode.ANSWER,
)
```

### 从远程存储读取 bytes 建树（OBS / S3 场景）

```python
pdf_bytes = obs_client.get_object("bucket", "WALMART_2024Q1_10Q.pdf").read()

task = client.submit_build(
    input_bytes=pdf_bytes,
    input_name="WALMART_2024Q1_10Q.pdf",
    tree_mode="pro",
)
build_result = task.result()
```

SDK 公开契约仅接受 `input_bytes`（文档二进制）+ `input_name`（文件名与类型判断）投递，不暴露本地路径读取。源文件读取、临时文件管理和 output_json 写入属于 SDK/runtime 的 I/O 适配职责，不进入纯逻辑核心。

KnowEdge 对外保留 build/query 两个同步业务接口，并新增对应的任务式入口：

| 方法 | 阶段 | 调用行为 | 返回 |
|---|---|---|---|
| KnowEdgeClient.build | 建树 + chunk + embedding + 向量索引 + 发布 | 阻塞至终态 | BuildResult |
| KnowEdgeClient.submit_build | 同上 | 立即返回 | TaskHandle[BuildResult] |
| KnowEdgeClient.query | 取树 + agentic 检索/推理 + 可选最终答案合成 | 阻塞至终态 | SdkQueryResult |
| KnowEdgeClient.submit_query | 同上 | 立即返回 | TaskHandle[SdkQueryResult] |

### 1.1 架构与依赖方向

```text
                     纯内存逻辑核心
              建树 / 检索 / 推理 / 答题状态转换
                            ▲
                            │
                    共享任务运行时
       生命周期 / 取消 / 重试 / 进度 / 日志 / 外部能力端口
                  ▲                         ▲
                  │                         │
          对外交付 Python SDK         KnowEdge 产品编排层
                  │                         │
    集成方模型实例 + DbClient     KnowEdge 自有模型与 DB 适配器
                                            │
                                  REST API / MCP / WebUI
```

职责约束：

| 层 | 可以做 | 不可以做 |
|---|---|---|
| 纯逻辑核心 | 内存数据结构、树算法、检索/推理状态转换、结果校验 | 网络、数据库、文件系统、任务线程、REST/MCP/WebUI |
| 共享 runtime | 驱动 core、调用注入端口、任务状态、取消、重试、事件、DB 写读编排 | 固化具体供应商、具体数据库或产品路由 |
| SDK | 参数校验、实例注入、TaskHandle、DTO 映射 | 形成独有业务算法或成为 KnowEdge 产品的必经入口 |
| 模型适配器 / DbClient | 调具体 LLM/VLM/Embedding；DbClient 转发 DB 原语 | 把供应商/DB 业务细节泄漏进 core；DbClient 不塑形 body、不构造 query |
| 产品编排层 | 组合 runtime 与 KnowEdge 自有适配器 | 调用对外 SDK 或复制一套建树/答题逻辑 |

SDK 交付物在物理包上包含其依赖的 core/runtime；SDK 集成开发仅需面向 know_edge.sdk 公共接口。

---

## 二、快速开始

### 0. 环境前置

| 依赖 | 要求 |
|---|---|
| Python | ≥ 3.11 |
| KnowEdge SDK | 安装对外交付的 SDK 包 |
| Chat | SDK 集成方实现并注入 ChatClient |
| VLM | 按需注入 vision_client（TOC 视觉抽取/问答视觉，文本级）与 vlm_client（页面 VLM 识别，block 级）；扫描件/视觉建树未注入时提交阶段报错 |
| Embedding | SDK 集成方实现并注入 EmbeddingClient；SDK Build 必需 |
| DB | SDK 集成方实现并注入 DbClient（5 个标准 DB 原语）；建树写三个逻辑数据集、问答取树，build/query 共用 |

### 1. 实现 SDK 端口协议

SDK 提供稳定的 `Protocol`、请求/响应 DTO、任务运行时和业务入口；SDK 集成方负责使用现有模型与存储模块实现适配器，并把适配器实例注入 `KnowEdgeClient`。不要求现有模块改用 KnowEdge 的内部实现，也不要求继承某个供应商 SDK。

以下接口构成集成实现清单（Protocol 契约与适配器实现示例见[三、注册扩展](#三注册扩展)）：

| SDK 接口 | 必要性 | 注入位置 | 集成实现职责 |
|---|---|---|---|
| ChatClient | 必须 | ClientConfig.chat_client | 文本、结构化输出和工具调用 |
| EmbeddingClient | 必须 | ClientConfig.embedding_client | Build 阶段生成向量；不得静默跳过 |
| DbClient | 必须 | ClientConfig.db_client | 5 个标准 DB 原语（index/get/search/bulk/delete_by_query）；build/query 共用，零 KnowEdge 依赖 |
| FileSystem | 必须 | ClientConfig.file_system | 持久对象存储接口（read_bytes/write_bytes/list/exists/delete），可实现为 OBS、S3、本地目录或其他持久存储。持久 source、最终导出物、durable checkpoint、持久图片与显式 debug artifact 必经 FS；任务临时数据走 CacheSystem。未注入在提交阶段报错 |
| ChatClient（视觉） | 条件必填 | ClientConfig.vision_client | TOC 视觉抽取 + agentic 问答视觉（一次 vision chat→文本，文本级）；扫描件/视觉分支未注入时提交阶段报错 |
| VlmPageRecognizer | 条件必填 | ClientConfig.vlm_client | 扫描件页面 VLM 识别（整页→block 列表，block 级）；与 vision_client 形状不同构不共用；扫描件页面识别分支未注入时提交阶段报错。示例实现 ApplicationVlmRecognizer（见 10.1） |
| RunCallback | 可选 | 每次 build/query 调用 | 推送进度、日志和摘要 |

这些接口使用结构化子类型：具体类只要满足 Protocol 即可注入，不强制继承。下面显式继承 Protocol，主要用于提高 IDE 导航和静态类型检查的可读性。

`ClientConfig.task_executor` 是预留的高级扩展点，其外部 Protocol 尚未在本文冻结，不属于首轮 SDK 集成实现清单，也不构成当前版本的稳定兼容性承诺。当前集成必须使用默认值 `None`，由 SDK 创建本地执行器；待调度边界正式确定后再补充自定义执行器契约。

### 2. 创建适配器实例并初始化 KnowEdgeClient

```python
from know_edge.sdk import ClientConfig, KnowEdgeClient

injected_chat_client = ApplicationChatAdapter(
    model_gateway=application_llm_gateway,
)

injected_embedding_client = ApplicationEmbeddingAdapter(
    embedding_service=application_embedding_service,
    model_id="embedding-model-version",
)

# 下游实现的 DbClient（见 3.5），build/query 共用
injected_db_client = DbClientImpl(es=application_db_client)

client = KnowEdgeClient(
    ClientConfig(
        chat_client=injected_chat_client,
        embedding_client=injected_embedding_client,
        db_client=injected_db_client,
        # 按输入需要添加：
        # vision_client=injected_vision_client,   # TOC 视觉抽取/问答视觉（条件必填）
        # vlm_client=injected_vlm_client,          # 页面 VLM 识别（条件必填）
        file_system=injected_file_system,           # 持久对象存储（必需，此处示例省略）
        # cache_system=None,                      # 不传则用内置 MemoryCache
    )
)
```

SDK 不读取调用方的模型或数据库凭据，不从环境变量推断外部连接，也不自行创建调用方的 HTTP/数据库 transport。注入实例的生命周期由创建这些实例的应用负责。

### 3. 提交建树任务

```python
task = client.submit_build(
    input_bytes=Path("/abs/report.pdf").read_bytes(),
    input_name="report.pdf",
    scope={"workspace_id": "workspace-a"},
)
result = task.result()

print(result.doc_id, result.status)
print(len(result.sections or []), len(result.chunks or []))
```

SDK Build 固定 `build_vectors=True`：必须生成向量并通过 `DbClient` 完成三数据集发布。`chat_client`/`embedding_client`/`db_client`/`file_system` 均为 SDK 必需依赖，缺少任一在提交阶段直接报错、不创建降级成功结果。

### 4. 建树任务控制

`RunCallback` 与 `TaskHandle.events()` 是同一任务事件的两种观测方式：前者适合把事件主动推送到日志、指标或链路追踪系统，后者适合由调用方按序消费进度。二者可按集成需要任选其一；同时启用时，应使用 `task_id + sequence` 去重。

#### 4.1 通过 RunCallback 输出结构化日志

```python
import logging
from typing import Any

logger = logging.getLogger("know_edge.task")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)


class LoggingRunCallback:
    """Write task lifecycle events to the application logger."""

    def on_stage(
        self,
        *,
        name: str,
        status: str,
        duration_ms: int,
        **meta: Any,
    ) -> None:
        logger.info(
            "stage task_id=%s sequence=%s name=%s status=%s duration_ms=%s",
            meta.get("task_id"),
            meta.get("sequence"),
            name,
            status,
            duration_ms,
        )

    def on_event(self, event_type: str, **payload: Any) -> None:
        logger.info(
            "event task_id=%s sequence=%s type=%s stage=%s "
            "progress_current=%s progress_total=%s message_code=%s",
            payload.get("task_id"),
            payload.get("sequence"),
            event_type,
            payload.get("stage"),
            payload.get("progress_current"),
            payload.get("progress_total"),
            payload.get("message_code"),
        )

    def on_summary(self, **summary: Any) -> None:
        logger.info(
            "summary task_id=%s sequence=%s status=%s duration_ms=%s",
            summary.get("task_id"),
            summary.get("sequence"),
            summary.get("status"),
            summary.get("duration_ms"),
        )


observability_callback = LoggingRunCallback()
task = client.submit_build(
    input_bytes=Path("/abs/report.pdf").read_bytes(),
    input_name="report.pdf",
    run_callback=observability_callback,
)
result = task.result()
```

生产实现应只记录允许公开的字段；不得把模型凭据、数据库凭据、原始私有响应或未经治理的文档内容写入日志。

#### 4.2 获取任务进度

```python
import time

from know_edge.sdk import TaskStatus

task = client.submit_build(
    input_bytes=Path("/abs/report.pdf").read_bytes(),
    input_name="report.pdf",
)

while task.status() in {TaskStatus.QUEUED, TaskStatus.RUNNING}:
    print(f"task_id={task.task_id} progress={task.progress}%")
    time.sleep(1)

result = task.result()
print(f"task_id={task.task_id} progress={task.progress}% status={result.status}")
```

task.progress 是无需消费事件流的当前进度快照，返回 0 到 100 的整数。普通控制台、REST 状态接口和 WebUI 轮询应优先使用该属性。需要阶段、消息、日志、断点游标或完整审计记录时，再使用 events() / astream_events() 或 RunCallback。

#### 4.3 终止任务

```python
import logging

logger = logging.getLogger("know_edge.control")
task = client.submit_build(
    input_bytes=Path("/abs/large-report.pdf").read_bytes(),
    input_name="large-report.pdf",
)

accepted = task.cancel(reason="operator_cancel")
if accepted:
    logger.info("cancel accepted task_id=%s", task.task_id)
else:
    # False 表示任务已处于 completed / failed / cancelled 终态。
    logger.info(
        "cancel ignored task_id=%s current_status=%s",
        task.task_id,
        task.status(),
    )

result = task.result()
logger.info("task_id=%s terminal_status=%s", task.task_id, result.status)
```

`cancel()` 只提交协作式取消请求，不阻塞等待清理完成；应继续调用 `result()` / `aresult()` 或消费事件流以确认最终状态。重复取消是安全的，首次被 runtime 接受后返回 `True`，任务进入终态后返回 `False`。不提供 pause/resume。

#### 4.4 使用 asyncio 监听进度

```python
import asyncio
import logging

logger = logging.getLogger("know_edge.async_progress")


async def build_and_observe() -> None:
    task = client.submit_build(
        input_bytes=Path("/abs/report.pdf").read_bytes(),
        input_name="report.pdf",
    )

    async for event in task.astream_events(after_sequence=0):
        logger.info(
            "task_id=%s sequence=%s type=%s stage=%s progress=%s/%s",
            event.task_id,
            event.sequence,
            event.event_type,
            event.stage,
            event.progress_current,
            event.progress_total,
        )

    result = await task.aresult()
    logger.info("task_id=%s terminal_status=%s", task.task_id, result.status)


asyncio.run(build_and_observe())
```

### 5. 提交问答任务

Build 与 Query 使用相同的 `TaskHandle`、状态机、事件流、取消和失败重试语义。下面的同步示例 `result()` 阻塞至终态返回，不需要 `await`；asyncio 上下文见 4.4 节，用 `await task.aresult()`：

```python
import logging

from know_edge.sdk import OutputMode

logger = logging.getLogger("know_edge.query")

query_task = client.submit_query(
    question="本季度营收同比增长是多少？",
    document_ids=[result.doc_id],
    scope={"workspace_id": "workspace-a"},
    output=OutputMode.ANSWER,
)

for event in query_task.events():
    logger.info(
        "query task_id=%s sequence=%s stage=%s progress=%s/%s",
        event.task_id,
        event.sequence,
        event.stage,
        event.progress_current,
        event.progress_total,
    )

query_result = query_task.result()
print(query_result.answer)
print(query_result.citations)
```

仅需要候选结果而不执行最终答案合成时，可使用同步入口：

```python
candidates = client.query(
    question="本季度营收同比增长是多少？",
    document_ids=[result.doc_id],
    scope={"workspace_id": "workspace-a"},
    output=OutputMode.CANDIDATE,
)
```

Query 复用已注入的 `chat_client` 与 `db_client`。当前检索策略不依赖 Rerank；后续对外开放 Rerank 能力后，所选策略需要 Rerank 而未注入时，提交阶段将明确报错，不会自动退化为其他检索策略。

---

## 三、注册扩展

本章是下游集成的核心：定义要实现哪些 Protocol、怎么注入 `ClientConfig`。顺序为集成清单 → ClientConfig → Protocol 契约 → 适配器实现示例 → DbClient 边界 → 可选 RunCallback。

### 3.1 集成实现清单

见二.1 的集成清单表。以下各节给出每个接口的契约与实现示例。

### 3.2 ClientConfig

```python
@dataclass(frozen=True)
class ClientConfig:
    chat_client: ChatClient
    embedding_client: EmbeddingClient
    db_client: DbClient
    file_system: FileSystem
    vision_client: ChatClient | None = None
    vlm_client: VlmPageRecognizer | None = None
    cache_system: CacheSystem | None = None
    max_workers: int = 4
    max_retained_tasks: int = 1_000
    max_model_concurrency: int = 4
```

| 字段 | 必填 | 说明 |
|---|---|---|
| chat_client | 是 | 调用方注入的文本、结构化输出与工具调用实例；TOC 推断、层级摘要等 LLM 阶段必需。未注入在提交阶段报错，不静默跳过 |
| embedding_client | 是 | 调用方注入的 Embedding 实例；SDK Build 固定 `build_vectors=True`，强制生成向量。不得静默跳过；未注入在提交阶段报错，不创建降级成功结果 |
| db_client | 是 | 下游实现的 DB 原语 Protocol（见 3.5），5 个方法：index/get/search/bulk/delete_by_query。Build 必须通过它完成三数据集发布，问答主路径从 DB 取整树。未注入在提交阶段报错。零 KnowEdge 依赖 |
| file_system | 是 | 持久对象存储接口 `FileSystem`（见 3.6），5 个方法：read_bytes/write_bytes/list/exists/delete。可实现为 OBS、S3、本地目录或其他持久存储。处理持久 source、最终导出物、durable checkpoint、持久图片与显式 debug artifact；任务临时数据走 `cache_system`。未注入在提交阶段报错 |
| vision_client | 条件必填 | 独立 VLM 实例（`ChatClient`），覆盖 agentic 问答视觉 + 扫描件 TOC 视觉抽取（一次 vision chat→文本，文本级）。视觉分支未注入时提交阶段报错，不回退到 chat_client、不静默降级 |
| vlm_client | 条件必填 | 扫描件**页面 VLM 识别**实例（`VlmPageRecognizer`，见 3.3），整页→block 列表（block 级），输出带坐标的结构化 block。与 `vision_client` 形状不同构、不共用；扫描件页面识别分支未注入时提交阶段报错。示例实现为 `ApplicationVlmRecognizer`（见 10.1） |
| cache_system | 否 | 瞬态字节缓存 `CacheSystem`（见 3.6），6 个方法：get/put/list/exists/delete/delete_prefix。只承载 task-scoped staging；普通用户不需实现，未注入时 SDK 使用内置 `MemoryCache`。内部阶段在数据消费完后立即释放；attempt 终态只做异常/取消/遗漏的兜底清理；不提供跨进程恢复或持久事实语义 |
| max_workers | 否 | 本地任务运行时线程池上限，默认 4。必须为正整数 |
| max_retained_tasks | 否 | 内存中保留的任务快照上限，默认 1_000。必须为正整数 |
| max_model_concurrency | 否 | 模型调用并发上限，默认 4。必须为正整数 |

> ClientConfig 保存可跨任务复用的实例。调用方负责确认这些实例能否并发复用；SDK 不复制、不序列化、不读取其私有成员。`chat_client`/`embedding_client`/`db_client`/`file_system` 为必需依赖，任一为 `None` 在构造时即抛 `ValueError`。
>
> 注入实例默认由调用方持有生命周期。关闭 KnowEdgeClient 只关闭 SDK 内部的任务运行时，不会关闭外部共享的模型、DB、FS 或连接池实例。
>
> ClientConfig **不暴露**任务执行器、物理索引名（`trees_index`/`sections_index`/`chunks_index`）、`cache_dir`/`image_storage` 路径、`omni` 扫描件子配置，也不暴露 capabilities/preflight 体系——逻辑数据集名由 SDK 内部固定（见 §7），能力校验在执行期做、不前置 preflight。

扫描件 PDF 建树所需的视觉能力分两个注入点：**页面 VLM 识别**走 `vlm_client`（`VlmPageRecognizer`，block 级）；**TOC 视觉抽取 + agentic 问答视觉**走 `vision_client`（`ChatClient`，文本级）。两者均为条件必填：对应分支未注入时提交阶段报错，不回退到 `chat_client`、不静默降级。下游适配器示例见[十、VLM 访问下游适配器示例](#十vlm-访问下游适配器示例)。

### 3.3 Protocol 契约定义

```python
class ChatClient(Protocol):
    def complete(self, request: ChatRequest) -> ChatResponse:
        """Execute one normalized text, vision, or tool-call request (sync)."""

    async def acomplete(self, request: ChatRequest) -> ChatResponse:
        """Async variant of ``complete``. Implementations must provide both."""


class EmbeddingClient(Protocol):
    @property
    def model_id(self) -> str:
        """Return the stable model identity recorded with vectors."""

    def embed(
        self,
        texts: Sequence[str],
        *,
        purpose: str,
    ) -> Sequence[Sequence[float]]:
        """Embed texts in input order."""


class VlmPageRecognizer(Protocol):
    """扫描件整页 VLM 识别（block 级）。下游实现并注入为 ``vlm_client``。

    不暴露 OmniExtractor / MinerU / VLMClient 任何内部接口——下游怎么实现是下游的事。
    页面 VLM 识别输出带坐标的 block 列表，与 TOC 视觉抽取（文本级，走 ``vision_client``）
    形状不同构，故分用两个注入点，不共用一个实例。
    """

    def recognize_page(
        self,
        image: "Image.Image",
        *,
        page_idx: int,
    ) -> list[dict[str, Any]]:
        """整页识别，返回 block 列表。

        每个 block 必含 bbox / type，文本类 block 还需 content；
        image/chart/seal 类可用 image_path 代替 content。
        失败返回空 list，不抛异常。
        """

    def recognize_region(
        self,
        cropped: "Image.Image",
        *,
        block_type: str,
    ) -> str:
        """单区域内容提取，返回该区域正文文本。

        block_type: text/title/table/equation/image/chart/code/seal。
        image/chart 类可返回空串。失败返回空串，不抛。
        """
```

`VlmPageRecognizer` 各方法返回的 block 字段含义：

| 字段 | 类型 | 必含 | 说明 |
|---|---|---|---|
| `bbox` | list[4] | 是 | 像素坐标 `[x0,y0,x1,y1]`，或 `[0,1]` 归一化。两种都收：>1 视像素，`[0,1]` 按 `page_w`/`page_h` 缩放 |
| `type` | str | 是 | `text`/`title`/`table`/`equation`/`image`/`chart`/`code`/`seal` 之一 |
| `content` | str | 文本类必含 | text/title/table/equation/code 的正文；image/chart/seal 用 `image_path` 不用 content |
| `score` | float | 否 | 置信度，默认 1.0 |
| `angle` | int \| None | 否 | 旋转角度（0/90/180/270） |
| `image_path` | str \| None | image/chart/seal 类 | 已裁图保存路径；下游可不写图，留空由 KnowEdge 侧兜底裁剪 |

> **思考模式冻结**：`ChatRequest.thinking` 固定为 `"disabled"`（`Literal["disabled"]`，构造时强制校验，非 `"disabled"` 直接抛 `ValueError`）。SDK **不提供开启思考模式的开关**。集成方适配器必须把它映射成模型服务对应的关闭参数，如 `enable_thinking=false`、`reasoning_effort=none` 等——具体参数名由各 provider 决定，但语义必须是"不产出/不保留思考内容"。`ChatResponse` 也不携带思考字段：原始供应商的思考内容、签名和凭据不进入公共 DTO 或任务事件。

ChatRequest/ChatResponse 由 SDK 提供，覆盖普通文本、结构化输出、视觉输入和原生工具调用。vision_client 与 chat_client 使用同一归一化协议，但可以是两个完全不同的实例、模型和 endpoint。**适配器由下游自行实现**（见 3.4 示例），SDK 不提供任何内置 adapter——Protocol 是公共契约，OpenAI-compatible 适配只是示例形态，不是 SDK 自带。

Provider 的 `model_id` 是显式契约。`chat_client` / `embedding_client` / `db_client` / `file_system` 均**必需**：任一未注入在提交阶段直接报错，不创建降级成功结果（见 3.2/4.1/4.3）。注入了的实例要求其 `model_id` 真实可用，SDK 不据模型名或 endpoint 推测实例行为，也不靠一次线上调用"试出来"后静默降级。

ChatRequest 的稳定字段包括 messages、image_inputs、tools、tool_choice、response_format、max_output_tokens、request_kind 和 request_id；ChatResponse 的稳定字段包括 content、tool_calls、finish_reason、usage 和 model_id。原始供应商响应、思考内容、签名和凭据不进入公共 DTO 或任务事件。

> 扫描件 PDF 建树的视觉能力分两个注入点：**页面 VLM 识别**（整页→block 列表，block 级）走 `vlm_client`（`VlmPageRecognizer`）；**TOC 视觉抽取 + agentic 问答视觉**（一次 vision chat→文本，文本级）走 `vision_client`（`ChatClient`）。两者形状不同构不共用。各实例可与 `chat_client` 连接不同 endpoint、使用不同模型；扫描件/视觉分支未注入所需实例时，提交阶段直接报错，不回退到 `chat_client`、不在两套之间静默回退。下游适配器示例见[十、VLM 访问下游适配器示例](#十vlm-访问下游适配器示例)。

### 3.4 适配器实现示例

```python
from collections.abc import Sequence

from know_edge.sdk import (
    ChatClient,
    ChatRequest,
    ChatResponse,
    EmbeddingClient,
)


class ApplicationChatAdapter(ChatClient):
    """Adapt an existing model gateway to the KnowEdge chat contract."""

    def __init__(self, model_gateway) -> None:
        self._model_gateway = model_gateway

    def complete(self, request: ChatRequest) -> ChatResponse:
        provider_response = self._model_gateway.complete(
            messages=request.messages,
            image_inputs=request.image_inputs,
            tools=request.tools,
            tool_choice=request.tool_choice,
            response_format=request.response_format,
            max_output_tokens=request.max_output_tokens,
            request_id=request.request_id,
        )

        # 以下转换函数由集成适配层实现，不把供应商原始响应泄漏到 SDK。
        return ChatResponse(
            content=provider_response.content,
            tool_calls=convert_tool_calls(provider_response.tool_calls),
            finish_reason=provider_response.finish_reason,
            usage=convert_usage(provider_response.usage),
            model_id=provider_response.model_id,
        )


class ApplicationEmbeddingAdapter(EmbeddingClient):
    """Adapt an existing embedding service to the KnowEdge contract."""

    def __init__(
        self,
        embedding_service,
        *,
        model_id: str,
    ) -> None:
        self._embedding_service = embedding_service
        self._model_id = model_id

    @property
    def model_id(self) -> str:
        return self._model_id

    def embed(
        self,
        texts: Sequence[str],
        *,
        purpose: str,
    ) -> Sequence[Sequence[float]]:
        vectors = self._embedding_service.embed(
            texts=list(texts),
            purpose=purpose,
        )
        return [list(map(float, vector)) for vector in vectors]
```

上述方法名只描述适配关系。`model_gateway` 与 `embedding_service` 可以是已有 Python 模块、HTTP client 或内部 RPC client；其凭据、连接池、重试和 endpoint 仍由实例自身管理。

#### DbClient 实现

`DbClient` 是下游侧唯一要实现的存储接口——5 个标准 DB 原语，与 KnowEdge 业务完全解耦。方法名沿用 ES/OpenSearch 风格（`index`/`get`/`search`/`bulk`/`delete_by_query`），当前默认后端为 ES/OpenSearch，下游包一层 `elasticsearch-py`（或 OpenSearch client）即可接入；其他兼容 DB 后端由下游自行适配同名方法，零 KnowEdge 依赖、零业务知识。

```python
from typing import Any, Protocol


class DbClient(Protocol):
    """DB 原语注入契约。方法名沿用 ES/OpenSearch 风格，当前默认后端为 ES/OpenSearch，
    下游包一层 elasticsearch-py / OpenSearch client 即可；其他兼容 DB 后端由下游
    适配同名方法。零 KnowEdge 依赖，零业务知识——只做 DB 调用转发。
    字段塑形 / scope 过滤 / 查询构造 / raw dict 契约全在 KnowEdge 内部 DbTreeStore。"""

    def index(self, *, index: str, id: str, body: dict[str, Any]) -> dict[str, Any]:
        """写入/覆盖单条 DB 文档（_id = id）。"""
        ...

    def bulk(self, actions: list[dict[str, Any]]) -> dict[str, Any]:
        """批量写入（actions 是标准 ES bulk action 列表，元素含 _index/_id/_source；兼容 DB 后端按等价批量写语义实现）。"""
        ...

    def delete_by_query(self, *, index: str, query: dict[str, Any]) -> dict[str, Any]:
        """按 query 批量删除。"""
        ...

    def get(self, *, index: str, id: str) -> dict[str, Any] | None:
        """按 _id 取单条文档 _source；不存在返回 None。"""
        ...

    def search(
        self,
        *,
        index: str,
        query: dict[str, Any],
        source: list[str] | None = None,   # _source 投影，None = 全字段
        size: int = 100,
    ) -> dict[str, Any]:
        """查询；返回原始 hits 响应，KnowEdge 侧自行解析。"""
        ...
```

下游最小参考实现（放你自己的项目里，KnowEdge 不提供）：

```python
# db_client_impl.py
from elasticsearch import Elasticsearch, helpers, NotFoundError


class DbClientImpl:
    """5 个标准 DB 操作的 elasticsearch-py 转发（ES/OpenSearch 后端示例）。零 KnowEdge 依赖。
    其他兼容 DB 后端参照同名方法自行实现。"""

    def __init__(self, es: Elasticsearch):
        self._es = es

    def index(self, *, index, id, body):
        return self._es.index(index=index, id=id, document=body)

    def bulk(self, actions):
        return helpers.bulk(self._es, actions)

    def delete_by_query(self, *, index, query):
        return self._es.delete_by_query(index=index, query=query)

    def get(self, *, index, id):
        try:
            return self._es.get(index=index, id=id)["_source"]
        except NotFoundError:
            return None

    def search(self, *, index, query, source=None, size=100):
        return self._es.search(index=index, query=query, _source=source, size=size)
```

#### FileSystem 实现

`FileSystem` 是与 `DbClient` 对称的持久对象存储端口——5 个原语（`read_bytes`/`write_bytes`/`list`/`exists`/`delete`，契约见 3.6），与 KnowEdge 业务完全解耦。下游包一层 `esdk-obs-python`（或 boto3 S3 兼容、本地目录）即可，零 KnowEdge 依赖、零业务知识。**只做对象读写转发，不分 json/text、不收业务语义**——JSON 序列化、key 前缀拼接、任务隔离全在 KnowEdge 内部，下游只认 `key` 与 `bytes`。

下游最小参考实现（放你自己的项目里，KnowEdge 不提供）——华为云 OBS 版：

```python
# file_system_impl.py
from esdk_obs_sdk.obs import ObsClient   # 或 boto3 S3 兼容
from know_edge.contracts.filesystem import FileRef


class ObsFileSystem:
    """FileSystem 的 esdk-obs-python 转发（OBS 后端示例）。零 KnowEdge 依赖。
    其他兼容后端（S3、本地目录、内存）参照同名方法自行实现。"""

    def __init__(self, obs: ObsClient, *, bucket: str):
        self._obs = obs
        self._bucket = bucket

    def read_bytes(self, ref: FileRef) -> bytes:
        resp = self._obs.getObject(self._bucket, ref.key, loadStreamInMem=True)
        if resp.status >= 300:
            raise KeyError(ref.key)   # 不存在抛 KeyError，由 KnowEdge 侧处理
        return resp.buffer.read()

    def write_bytes(self, key: str, data: bytes, *, media_type: str | None = None) -> FileRef:
        self._obs.putObject(self._bucket, key, content=data)
        return FileRef(key=key, name=key.rsplit("/", 1)[-1], media_type=media_type,
                       size=len(data), etag=None)

    def list(self, prefix: str) -> tuple[FileRef, ...]:
        resp = self._obs.listObjects(self._bucket, prefix=prefix)
        return tuple(FileRef(key=item.key, name=item.key.rsplit("/", 1)[-1])
                     for item in resp.body.contents)

    def exists(self, ref: FileRef) -> bool:
        return self._obs.headObject(self._bucket, ref.key).status < 300

    def delete(self, ref: FileRef) -> None:
        self._obs.deleteObject(self._bucket, ref.key)   # OBS delete 本身幂等
```

注入写法：

```python
injected_file_system = ObsFileSystem(
    obs=application_obs_client,      # 下游既有的 ObsClient
    bucket="my-bucket",              # bucket/endpoint/凭据由 adapter 自持
)
client = KnowEdgeClient(ClientConfig(
    chat_client=injected_chat_client,
    embedding_client=injected_embedding_client,
    db_client=injected_db_client,
    file_system=injected_file_system,        # 持久对象存储（OBS/S3/本地），处理持久 source/导出物/图片
    vision_client=injected_vision_client,  # TOC 视觉抽取/问答视觉（条件必填）
    vlm_client=injected_vlm_client,      # 页面 VLM 识别（条件必填）
    cache_system=None,                   # 不传则用内置 MemoryCache（task-scoped 临时数据）
))
```

### 3.5 DbClient 边界与多后端

> `DbClient` 只做 DB 调用转发，**零 KnowEdge 依赖**——不 import 树模型、不算 sha256、不做门禁、不构造业务 query、不塑形 body。字段塑形、scope→`workspace_id`/`owner_id` 过滤、查询 DSL 构造、9 字段 raw dict 契约等业务逻辑全在 KnowEdge 内部 `DbTreeStore`，下游不实现、不直接调。契约变更或 DB 查询逻辑升级全在 KnowEdge 侧，下游不动。
>
> **字段映射诉求**（下游既有 DB 字段名与 KnowEdge 不一致）：在下游自己的 `DbClient` 实现里做重命名/加字段即可——KnowEdge 永远用标准字段名与 `DbClient` 打交道，下游在 wrapper 里自行翻译，`ClientConfig` 不暴露 field_map/extra_fields 配置。
>
> **索引物理拓扑**（分片/副本/analyzer/HNSW 参数等）：在下游 `DbClientImpl.__init__` 或独立 bootstrap 脚本里一次性定，`ClientConfig` **不暴露索引名/分片/副本/HNSW 等任何物理拓扑字段**——逻辑数据集名（`document_trees`/`document_sections`/`section_chunks`）由 `DbClient` 常量固定（见 §7），运行时不读不改这些 settings。`dense_vector` 的 `dims` 在建索引 mapping 时定，须与所注入 embedding 模型实际维度一致。详见[七、DB 存储结构](#七db-存储结构)。
>
> **未来多后端扩展**：`DbClient` 以 DB 原语注入，方法名沿用 ES/OpenSearch 风格但默认后端可替换；当前版本不另设高层存储端口，若后续要换后端，届时再冻结面向领域记录（而非 DB 原语）的高层端口，见 FAQ Q9。

### 3.6 FileSystem 与 CacheSystem 边界

SDK 的存储接入分两套契约：**持久对象存储** `FileSystem`（必需）与**瞬态字节缓存** `CacheSystem`（可选）。两者职责严格分离，不互相替代。

#### FileSystem（持久对象存储，必需）

`FileSystem` 是 provider-neutral 的对象文件系统契约，用对象 key 而非 POSIX 路径，使同一 runtime 可由本地目录、OBS、S3 或内存实现支撑：

```python
@dataclass(frozen=True)
class FileRef:
    key: str            # 对象 key（非 POSIX 路径）
    name: str           # 展示用文件名
    media_type: str | None = None
    size: int | None = None
    etag: str | None = None


class FileSystem(Protocol):
    def read_bytes(self, ref: FileRef) -> bytes: ...
    def write_bytes(self, key: str, data: bytes, *, media_type: str | None = None) -> FileRef: ...
    def list(self, prefix: str) -> tuple[FileRef, ...]: ...
    def exists(self, ref: FileRef) -> bool: ...
    def delete(self, ref: FileRef) -> None: ...
```

契约要点：

- **是持久对象存储接口**，可实现为 OBS、S3、本地目录或其他持久存储。实现自持鉴权、传输、分页、重试及第三方抽取器所需的私有本地 spooling。
- **只承载持久化对象**：持久 source、最终导出物、durable checkpoint、持久图片、显式 debug artifact。**任务临时数据绝不进入 FS**——它走 `CacheSystem`。
- **无能力 preflight**：不支持或失败的操作在调用时抛异常并附可用原因，不做前置能力探测。
- **bucket/endpoint/凭据**由实现自持，`ClientConfig` 只收 `file_system` 实例——对齐 `DbClient` 不暴露物理拓扑。
- **不提供高层组合原语**：无批量写、无 append。要批量是调用方循环 `write_bytes`，要 append 是调用方 `read_bytes`+拼+`write_bytes`。避免在基本原语层泄漏对象存储没有的能力。

#### 输入与导出的 FS 落点

- `build` 的持久 source（调用方投递的 `input_bytes`）最终被持久化进注入的 FS，在 FS 中以 `FileRef` 表示；调用方传 `input_bytes` + `input_name`，不直接感知 FS 内部的 key。
- `output_json` 是 FS object key，**不应描述为必然的本地文件路径**——它在 FS 中是一个对象，后端是本地目录还是 OBS 由实现决定。

#### CacheSystem（瞬态字节缓存，可选）

独立 `CacheSystem` 契约（`MemoryCache` 是 SDK 内置默认实现）：

```python
@dataclass(frozen=True)
class CacheRef:
    key: str
    size: int
    etag: str


class CacheMissError(KeyError): ...


class CacheSystem(Protocol):
    def get(self, ref: CacheRef) -> bytes: ...           # 不存在抛 CacheMissError
    def put(self, key: str, data: bytes) -> CacheRef: ...
    def list(self, prefix: str) -> tuple[CacheRef, ...]: ...
    def exists(self, ref: CacheRef) -> bool: ...
    def delete(self, ref: CacheRef) -> None: ...
    def delete_prefix(self, prefix: str) -> None: ...
```

契约要点：

- **只承载 task-scoped staging**——同一任务内阶段间传递的临时字节。
- **普通用户不需实现**：未注入 `cache_system` 时 SDK 使用内置 `MemoryCache`。
- **内部阶段在数据消费完后立即释放**；返回的 handle 在所属阶段释放前可读，但调用方不得假设它存活到 Build/Query attempt 结束。
- **attempt 终态只做兜底清理**：仅在异常、取消或遗漏情况下对 task 前缀做清理，不构成正常路径。
- **不提供跨进程恢复或持久事实语义**：条目可被驱逐、从不作为持久真相。持久输入、输出、显式 debug artifact、durable checkpoint 必须用 `FileSystem` 或 durable run sink，不用此接口。
- **诊断 artifact**：Pro/Lite 默认不写诊断 artifact；只有 `debug_log=True` 时才通过 FS 持久化诊断产物。

### 3.7 可选运行时适配器 RunCallback

以下接口不参与建树和问答算法本身：

- 需要把事件主动写入日志或监控系统时，实现 `RunCallback`（契约见[六、任务运行时](#六任务运行时)）。
- 通过 `TaskHandle.progress` 获取进度快照，或通过 `TaskHandle.cancel()` 取消任务时，不必实现上述可选接口。

---

## 四、接口一：KnowEdgeClient.build（建树）

### 4.1 职责

把一个原始文档解析为内存文档表示，必要时调用注入的 VLM 实例处理扫描页或视觉目录，构建结构化文档树，生成 section/chunk，调用注入的 Embedding 实例生成向量，并通过注入的 DbClient 写入三个逻辑数据集发布可答题的数据。

共享 runtime 负责完整编排：

```text
校验输入（chat/embedding/db/fs 四实例必注入，缺即报错）
  → 解析/抽取
  → 构建树与摘要
  → 扁平化 sections
  → 生成 chunks
  → 生成 embeddings
  → 塑形 DB body（含 scope 注入）
  → 写三数据集（index / bulk）
```

SDK Build 固定 `build_vectors=True`：必须生成向量并通过 `DbClient` 完成三数据集发布，向量写入完成、可检索后才返回 `status="completed"`。`chat_client`/`embedding_client`/`db_client`/`file_system` 任一缺失在提交阶段直接报错，不创建降级成功结果、不静默跳过任何阶段。

### 4.2 接口

同步入口：

```python
def build(
    self,
    *,
    input_bytes: bytes,
    input_name: str,
    doc_id: str | None = None,
    tree_mode: str = "pro",
    debug_log: bool = False,
    output_json: str | None = None,
    scope: Any | None = None,
    run_callback: RunCallback | None = None,
) -> BuildResult: ...
```

任务式入口使用相同业务参数：

```python
def submit_build(
    self,
    *,
    input_bytes: bytes,
    input_name: str,
    doc_id: str | None = None,
    tree_mode: str = "pro",
    debug_log: bool = False,
    output_json: str | None = None,
    scope: Any | None = None,
    run_callback: RunCallback | None = None,
) -> TaskHandle[BuildResult]: ...
```

### 4.3 入参字段说明

| 参数 | 类型 | 默认 | 说明 |
|---|---|---|---|
| input_bytes | bytes | — | 文档二进制；调用方负责读取源文件（本地路径、OBS/S3 对象等）为 bytes 后投递。SDK 公开契约不暴露本地路径读取 |
| input_name | str | — | 配合 input_bytes 提供文件名，用于类型判断与持久化命名；必填 |
| doc_id | str \| None | 自动生成 | 文档唯一 ID；未传时由规范化内容生成稳定 ID |
| tree_mode | str | pro | pro 完整多层树；lite 精简树 |
| debug_log | bool | False | 是否请求额外调试事件；不改变任务正确性 |
| output_json | str \| None | None | 可选树 JSON 导出的 FS object key；后端是本地目录还是 OBS 由 `file_system` 实现决定 |
| scope | Any \| None | None | 调用方提供的租户/权限上下文；runtime 原样传给存储端口 |
| run_callback | RunCallback \| None | None | 每次任务的进度/日志观察器 |

输入校验：

- `input_bytes` 与 `input_name` 均**必填**：调用方负责把源文件（本地路径、OBS/S3 对象等）读取为 bytes 后投递；SDK 公开契约不暴露本地路径读取，不接受 `input_path`。两者缺一在提交阶段直接报错。
- `chat_client` / `embedding_client` / `db_client` / `file_system` 均**必需**：SDK Build 固定 `build_vectors=True`，必须生成向量并通过 `DbClient` 完成三数据集发布。任一未注入在提交阶段直接报错，不创建降级成功结果、不静默跳过任何阶段。
- `vision_client` 为**条件必填**：agentic 问答视觉 / 扫描件 TOC 视觉抽取分支未注入时提交阶段报错，不回退到 chat_client、不静默降级。
- `vlm_client` 为**条件必填**：扫描件**页面 VLM 识别**分支（`VlmPageRecognizer`，见 3.3）未注入时提交阶段报错，不回退到 chat_client、不静默降级。示例实现为 `ApplicationVlmRecognizer`（见 10.1）。
- run_callback 是 per-run 数据。

### 4.4 输出

#### BuildResult 字段

```python
@dataclass(frozen=True)
class BuildResult:
    doc_id: str
    status: str
    output_json: str | None
    sections: list[DocSection] | None
    chunks: list[DocChunk] | None
```

| 字段 | 类型 | 说明 |
|---|---|---|
| doc_id | str | 文档唯一 ID |
| status | str | 仅 `completed`（成功终态）；失败/取消不通过 DTO 返回，见 4.4 错误语义 |
| output_json | str \| None | 传入 output_json 且成功写出时有值 |
| sections | list[DocSection] \| None | 成功时返回扁平节点副本 |
| chunks | list[DocChunk] \| None | 成功时返回 chunk 副本；不含 embedding |

> **无 `error` 字段、无 `retrieval_ready` 字段**。失败/取消不产生 `BuildResult`：`TaskHandle.result()` 在执行失败时**原样重新抛出任务异常**，取消时抛 `TaskCancelledError`，等待超时抛 `TimeoutError`；`TaskHandle.exception()` 用于不重抛地查看终态异常（见 4.5）。Embedding 向量不进入 BuildResult，但 SDK 只有在向量已通过 `db_client` 写入 `section_chunks` 数据集、可检索后才返回 `status="completed"`。

task_id 不塞进 BuildResult，而由 TaskHandle.task_id 暴露。这样同步业务 DTO 保持收窄，异步控制信息也不会与文档结果混在一起。

#### DocSection

| 字段 | 类型 | 说明 |
|---|---|---|
| section_id | str | section 唯一 ID |
| parent_id | str \| None | 父 section ID |
| doc_id | str | 文档 ID |
| node_id | str | 树节点 ID |
| title | str | 节点标题 |
| depth | int | 节点深度 |
| summary | str | 节点摘要 |
| title_path | str | 标题路径 |
| page_index | int \| None | 来源物理页 |
| text | str | 节点完整正文 |
| is_leaf | bool | 是否叶节点 |
| images | list[dict] | 图片元数据 |

#### DocChunk

| 字段 | 类型 | 说明 |
|---|---|---|
| chunk_id | str | chunk 唯一 ID |
| doc_id | str | 文档 ID |
| section_id | str | 所属 section |
| node_id | str | 所属树节点 |
| chunk_index | int | 节点内序号 |
| title | str | 节点标题 |
| title_path | str | 标题路径 |
| page_index | int \| None | 来源物理页 |
| chunk_text | str | chunk 正文 |
| token_count | int | token 数 |

#### 返回示例

成功：

```python
BuildResult(
    doc_id="7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b",
    status="completed",
    output_json="reports/WALMART_2024Q1_10Q.tree.json",
    sections=[...],
    chunks=[...],
)
```

失败与取消不产生 `BuildResult`：调用 `TaskHandle.result()` / `aresult()` 时，执行失败原样重新抛出任务异常，取消抛 `TaskCancelledError`，等待超时抛 `TimeoutError`。错误模型见[八、错误模型](#八错误模型)。

### 4.5 错误处理

见[八、错误模型](#八错误模型)。

---

## 五、接口二：KnowEdgeClient.query（问答）

### 5.1 职责

从存储 Provider 读取一棵或多棵已就绪文档树，在内存中重建检索结构，执行 agentic 检索/推理，并按 output 返回完整答案或候选证据。

问答主路径不要求向量召回；但 SDK Build 仍固定构建向量索引，供集成系统的检索、展示或其他业务流程使用。

### 5.2 两档输出模式

| 档位 | 枚举值 | 阶段 | answer | citations |
|---|---|---|---|---|
| 答案 | OutputMode.ANSWER | plan → agent loop → finalize | 合成答案 | 答案引用 |
| 候选 | OutputMode.CANDIDATE | plan → agent loop，在 finalize 前停止 | 空串 | 空列表 |

### 5.3 接口方法

同步入口：

```python
def query(
    self,
    question: str | AgenticQuestion,
    *,
    document_ids: list[str] | None = None,
    scope: Any | None = None,
    output: OutputMode = OutputMode.ANSWER,
    policy: QueryPolicy | str | None = None,
    run_callback: RunCallback | None = None,
) -> SdkQueryResult: ...
```

任务式入口：

```python
def submit_query(
    self,
    question: str | AgenticQuestion,
    *,
    document_ids: list[str] | None = None,
    scope: Any | None = None,
    output: OutputMode = OutputMode.ANSWER,
    policy: QueryPolicy | str | None = None,
    run_callback: RunCallback | None = None,
) -> TaskHandle[SdkQueryResult]: ...
```

### 5.4 入参字段说明

| 参数 | 类型 | 必填 | 默认 | 说明 |
|---|---|---|---|---|
| question | str \| AgenticQuestion | 是 | — | 用户问题 |
| document_ids | list[str] \| None | 否 | None | 指定文档；None 时由 Provider 在 scope 内列出 answer-ready 文档 |
| scope | Any \| None | 否 | None | 调用方提供的租户/权限上下文 |
| output | OutputMode | 否 | ANSWER | 返回完整答案或仅候选 |
| policy | QueryPolicy \| str \| None | 否 | precise | 公开策略仅两个名称：`precise`（高召回精细）与 `balanced`（低成本平衡）。`QueryPolicy.resolve()` 接受枚举、字符串或 None（默认 `precise`），未知值抛 `ValueError` |
| run_callback | RunCallback \| None | 否 | None | 任务进度与日志观察器 |

`QueryPolicy` 是 `StrEnum`，公开值固定为 `precise` / `balanced`，不暴露内部稳定 ID（如 HIGH_RECALL/LOW_COST）。当前检索策略不依赖 Rerank；后续对外开放 Rerank 能力后，所选 policy 需要 Rerank 而未注入时，提交阶段将直接报错，不静默退化到另一策略。

### 5.5 输出

```python
@dataclass(frozen=True)
class SdkQueryResult:
    output: str
    task_id: str
    question: str
    answer: str
    status: str
    confidence: str
    caveats: list[str]
    candidates: list[SdkCandidate]
    citations: list[dict]
    stop_reason: str
    usage: dict
```

| 字段 | ANSWER 档 | CANDIDATE 档 |
|---|---|---|
| output | answer | candidate |
| task_id | 任务 ID | 任务 ID |
| question | 用户问题 | 用户问题 |
| answer | 合成答案 | 空串 |
| status | answered / insufficient_evidence / max_rounds | candidates_only |
| confidence | high/medium/low 或空串 | 空串 |
| caveats | 答案告诫 | 空列表 |
| candidates | 全量 EvidenceLedger | 全量 EvidenceLedger |
| citations | 引用 candidate 的 evidence_id | 空列表 |
| stop_reason | 终止原因 | 终止原因 |
| usage | 模型调用用量 | 不含最终合成 |

> **无 `terminal_error` 字段**。Query 失败/取消不通过 `SdkQueryResult` 返回：`TaskHandle.result()` / `aresult()` 在执行失败时**原样重新抛出任务异常**，取消时抛 `TaskCancelledError`，等待超时抛 `TimeoutError`；`TaskHandle.exception()` 用于不重抛地查看终态异常。`status` 的 `answered`/`insufficient_evidence`/`max_rounds`/`candidates_only` 是任务正常终态（有 `SdkQueryResult` 返回），不把 `error`/`cancelled` 作为 `status` 取值——这两种情况不产生结果 DTO。错误模型见[八、错误模型](#八错误模型)。

#### candidates 元素字段

| 字段 | 类型 | 说明 |
|---|---|---|
| evidence_id | str | 稳定证据 ID |
| source_kind | str | node / page |
| document_id | str | 文档 ID |
| document_name | str | 文档名 |
| section_id | str | 候选所属章节 ID，形式为 `{document_id}#{node_id}`；与 §7.2 `document_sections`/`section_chunks` 的 `section_id` 对齐，用于把候选定位到文档结构树的具体节点 |
| node_id | str | 节点 ID |
| title | str | 节点标题 |
| title_path | str | 标题路径 |
| pages | str | 页码范围 |
| excerpt | str | agent 实际读取的正文片段 |

### 5.6 输入输出实际示例

#### 5.6.1 ANSWER 档

```python
result = client.query(
    question="2024年第一季度沃尔玛总营收是多少？同比增长多少？",
    document_ids=["7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b"],
    output=OutputMode.ANSWER,
    policy="precise",
)
```

```json
{
  "output": "answer",
  "task_id": "ask-001",
  "question": "2024年第一季度沃尔玛总营收是多少？同比增长多少？",
  "answer": "2024年第一季度沃尔玛总营收为 1616 亿美元，同比增长 6%。",
  "status": "answered",
  "confidence": "high",
  "caveats": [],
  "candidates": [
    {
      "evidence_id": "E001",
      "source_kind": "node",
      "document_id": "7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b",
      "document_name": "WALMART_2024Q1_10Q.pdf",
      "section_id": "7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b#0002",
      "node_id": "0002",
      "title": "营收分析",
      "title_path": "2024年第一季度报告 > 财务摘要 > 营收分析",
      "pages": "",
      "excerpt": "本季度营收 1616 亿美元，同比增长 6%……"
    }
  ],
  "citations": [{"evidence_id": "E001"}],
  "stop_reason": "answer_committed",
  "usage": {"request_count": 5, "estimated_prompt_tokens": 4200}
}
```

#### 5.6.2 CANDIDATE 档

```python
result = client.query(
    question="2024年第一季度沃尔玛总营收是多少？同比增长多少？",
    document_ids=["7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b"],
    output=OutputMode.CANDIDATE,
)
```

```json
{
  "output": "candidate",
  "task_id": "ask-002",
  "question": "2024年第一季度沃尔玛总营收是多少？同比增长多少？",
  "answer": "",
  "status": "candidates_only",
  "confidence": "",
  "caveats": [],
  "candidates": [],
  "citations": [],
  "stop_reason": "coverage_converged",
  "usage": {"request_count": 4, "estimated_prompt_tokens": 3600}
}
```

---

## 六、任务运行时

### 6.1 TaskHandle

```python
class TaskHandle(Generic[T]):
    @property
    def task_id(self) -> str: ...

    @property
    def retry_of(self) -> str | None: ...

    def status(self) -> TaskStatus: ...

    @property
    def progress(self) -> int: ...

    def cancel(self, reason: str = "user_cancel") -> bool: ...

    def result(self, timeout: float | None = None) -> T: ...

    async def aresult(self, timeout: float | None = None) -> T: ...

    def exception(self, timeout: float | None = None) -> BaseException | None: ...

    def events(self, after_sequence: int = 0) -> Iterator[TaskEvent]: ...

    async def astream_events(
        self,
        after_sequence: int = 0,
    ) -> AsyncIterator[TaskEvent]: ...

    def logs(self, after_sequence: int = 0) -> Iterator[TaskEvent]: ...

    def retry(self) -> TaskHandle[T]: ...
```

`submit_build` 与 `submit_query` 都返回 `TaskHandle`——它是提交后立即拿到的任务句柄，**不阻塞调用线程**。调用方通过它查询状态、取结果、消费事件、取消或重试。`TaskHandle` 是泛型 `TaskHandle[T]`：Build 侧 `T=BuildResult`，Query 侧 `T=SdkQueryResult`。

各成员的功能与典型用法：

| 成员 | 签名 | 行为 / 返回 | 典型场景 |
|---|---|---|---|
| `task_id` | `@property -> str` | 只读，任务唯一 ID（提交时生成，终态后不变）。重试创建的新任务是新 `task_id`。 | 日志、链路追踪、去重、关联 `retry_of`。 |
| `retry_of` | `@property -> str \| None` | 只读，指向本任务重试自的原任务 `task_id`；首次提交的任务为 `None`。 | 审计重试链路；UI 展示"来自哪次失败重试"。 |
| `status()` | `-> TaskStatus` | 非阻塞返回当前状态枚举（`queued`/`running`/`cancelling`/`completed`/`failed`/`cancelled`）。不触发执行、不等待。 | 轮询前判活；与 `progress` 配合做状态展示。 |
| `progress` | `@property -> int` | 只读，0–100 整数进度快照。`queued` 时 0；**只有成功终态（`completed`）必然为 100**，失败和取消保留中断时最后已知的进度值。**无需消费事件流即可读取**。 | 控制台、REST 状态接口、WebUI 轮询——这些只需一个数，不必拉事件流。 |
| `cancel(reason=...)` | `-> bool` | **协作式**取消，只提交取消请求、不阻塞等待清理完成。被 runtime 接受返回 `True`，任务已终态返回 `False`。幂等。请求提交后任务先进入 `cancelling`，待 runtime 在阶段边界/外部调用前后确认后才转 `cancelled`。 | 运营中止长任务、用户主动取消。 |
| `result(timeout=...)` | `-> T` | **同步阻塞**至任务终态。`completed` 返回业务结果 `T`；`failed` **原样重新抛出任务异常**（不返回失败 DTO）；`cancelled` 抛 `TaskCancelledError`；`timeout` 到期抛 `TimeoutError`。 | 同步集成、脚本、CLI——`submit_build` 后直接 `task.result()` 拿成功结果，失败靠捕获异常。 |
| `aresult(timeout=...)` | `async -> T` | `result()` 的**异步对应物**，需 `await`。语义与 `result()` 一致（成功返回 `T`，失败重抛，取消抛 `TaskCancelledError`，超时抛 `TimeoutError`）。 | asyncio 上下文——配合 `astream_events` 做异步监听后取终态。 |
| `exception(timeout=...)` | `-> BaseException \| None` | 阻塞至终态后**不重抛**地查看终态异常：`failed` 返回任务异常，`cancelled` 返回 `TaskCancelledError`，`completed` 返回 `None`。用于想观察失败原因但不中断当前控制流的场景。 | 排障、记录终态异常而不触发异常传播。 |
| `events(after_sequence=0)` | `-> Iterator[TaskEvent]` | 同步迭代，从 `after_sequence` 之后持续到任务终态的事件流。`sequence` 严格递增，可作去重与断点游标。 | 同步消费阶段/进度/日志/消息，做结构化记录或断点续传。 |
| `astream_events(after_sequence=0)` | `async -> AsyncIterator[TaskEvent]` | `events()` 的**异步对应物**，`async for` 消费。 | asyncio 上下文异步监听——与 `aresult` 配套。 |
| `logs(after_sequence=0)` | `-> Iterator[TaskEvent]` | 同步迭代**结构化日志**事件（`TaskEvent` 中 `event_type` 为日志类者），从 `after_sequence` 之后续消费至终态。语义与 `events()` 同源，只是按日志维度过滤/投映。 | 结构化运行日志消费、审计。 |
| `retry()` | `-> TaskHandle[T]` | **仅对 `failed` 任务调用**，**创建新任务和新 `task_id`**（不复用原 `task_id`），复制原始不可变输入与配置快照，并设置新 handle 的 `retry_of` 指向原失败任务。原任务及其结果、事件保持不变。对非 `failed` 任务调用抛错。 | 失败任务重试。 |

**同步 vs 异步成对**：`result()`/`aresult()`、`events()`/`astream_events()` 是两对同步/异步等价接口。同步路径用 `submit_*` + `events()` + `result()`；asyncio 路径用 `submit_*` + `astream_events()` + `await aresult()`。`submit_build`/`submit_query` 本身是同步立即返回的，两条路径都从它起步。**不提供 pause/resume。**

任务状态：

```text
queued → running → completed
              ↘ cancelling → cancelled
              ↘ failed
```

`cancelling` 是 `cancel()` 被接受、runtime 尚未在阶段边界确认清理前的过渡态；确认后转 `cancelled`。任务状态与业务结果的映射：

| TaskStatus | 调用 result()/aresult() 的行为 |
|---|---|
| completed | 返回业务 DTO（Build 的 `BuildResult`；Query 的 `SdkQueryResult`，其 `status` 为 answered/insufficient_evidence/max_rounds/candidates_only） |
| failed | **原样重新抛出任务异常**，不返回 DTO |
| cancelled | 抛 `TaskCancelledError` |

规则：

- 不支持 pause/resume。
- cancel 幂等；终态任务返回 False。请求被接受后任务先转 `cancelling`，待 runtime 在阶段边界及模型/存储调用前后确认后才转 `cancelled`。
- 取消是协作式的，runtime 在阶段边界及模型/存储调用前后检查。
- 注入的 Provider 若支持请求级 abort，runtime 会注册 abort；否则已发出的外部请求可能要等返回或超时后才能结束。
- `retry()` 仅对 `failed` 任务创建新任务（复制原始不可变输入与配置快照，设置 `retry_of`）；对非 `failed` 任务调用抛错。原任务及其事件保持不可变。
- `result()`/`aresult()`：`completed` 返回业务结果；`failed` 重抛任务异常；`cancelled` 抛 `TaskCancelledError`；等待超时抛 `TimeoutError`。`exception()` 用于不重抛地查看终态异常（`failed` 返回异常、`cancelled` 返回 `TaskCancelledError`、`completed` 返回 `None`）。
- `logs()` 返回结构化日志事件流，与 `events()` 同源、按日志维度投映。
- events 是从 after_sequence 之后持续到任务终态的同步事件流；astream_events 提供等价异步事件流。
- `progress` 返回 0 到 100 的整数进度快照，无需消费事件流即可读取；`queued` 时为 0，**只有 `completed` 必然为 100**，`failed`/`cancelled` 保留最后已知进度。普通控制台、REST 状态接口和 WebUI 轮询应优先使用该属性，需要阶段、消息、日志、断点游标或完整审计记录时再使用 events() / astream_events() 或 RunCallback。

### 6.2 TaskEvent

```python
@dataclass(frozen=True)
class TaskEvent:
    sequence: int
    task_id: str
    task_kind: str
    event_type: str
    stage: str | None
    state: str | None
    timestamp: str
    progress_current: int | None
    progress_total: int | None
    message_code: str | None
    payload: Mapping[str, Any]
```

`TaskEvent` 是 `events()` / `astream_events()` 产出的事件信封，Build 与 Query 共用。各字段含义：

| 字段 | 类型 | 含义 |
|---|---|---|
| `sequence` | int | 单任务内**严格递增**的事件序号。是去重与断点游标的依据——`events(after_sequence=N)` / `astream_events(after_sequence=N)` 从 N 之后续消费；对象存储/日志实现应把它放进 key，避免同类事件覆盖。 |
| `task_id` | str | 产出本事件的任务 ID，与 `TaskHandle.task_id` 一致。跨任务消费事件流时用它区分来源。 |
| `task_kind` | str | 任务种类标识（如 build / query），用于区分事件来自建树还是问答。Build 与 Query 共用同一事件信封，靠本字段分流。 |
| `event_type` | str | 事件类型（如 stage / event / summary 等）。`RunCallback.on_event(event_type, ...)` 与本字段同名同源——`TaskEvent` 是 runtime 内部真源，`RunCallback` 是对外适配面。 |
| `stage` | str \| None | 事件所属的执行阶段标识。Build 侧阶段取值为 `input`/`parse`/`vision`/`tree_build`/`sectioning`/`chunking`/`embedding`/`vector_index`/`publication`，Query 侧为 `document_resolution`/`tree_loading`/`retrieval`/`reasoning`/`answer_synthesis`/`citation_validation`。非阶段绑定的事件为 `None`。 |
| `state` | str \| None | 当前阶段内的子状态/进度标记，描述"本阶段进行到哪一步"。比 `stage` 更细一档，非状态机终态（终态看 `TaskHandle.status()`）。无子状态时为 `None`。 |
| `timestamp` | str | 事件发生时间戳（字符串形式，runtime 生成）。用于事件排序展示与耗时统计。 |
| `progress_current` | int \| None | 本事件的当前进度数（与 `progress_total` 配对，表示 `current/total`）。消费事件流时用它做阶段内进度展示。只想要整体快照、不需要阶段内细分时，直接读 `TaskHandle.progress` 即可，不必解析事件。 |
| `progress_total` | int \| None | 本事件所属阶段/步的总进度数。`progress_current/progress_total` 给出阶段内比例。无进度语义的事件两者皆为 `None`。 |
| `message_code` | str \| None | 稳定的消息/告警代码，供调用方据此做处理或过滤（不靠自由文本 message 判断）。无消息时为 `None`。 |
| `payload` | Mapping[str, Any] | 事件附加载荷，按 `event_type`/`stage` 携带结构化键值（如阶段名、状态、耗时 `duration_ms`、`task_id`、`sequence` 等）。**不含模型凭据、数据库凭据或原始 SDK 私有响应**——受 8.2 异常类型与信息脱敏约束。`RunCallback` 的 `on_stage`/`on_event`/`on_summary` 各自的 meta/payload/summary 即从本字段及事件信封适配而来。 |

保证：

- sequence 在单任务内严格递增，可作为去重与断点游标。
- Build 与 Query 共用事件信封和任务终态。
- payload 不包含模型凭据、数据库凭据或原始 SDK 私有响应。
- runtime 的类型化事件是内部真源；RunCallback 是 SDK 对外适配面。

### 6.3 RunCallback

保留三方法接口：

```python
class RunCallback(Protocol):
    def on_stage(
        self,
        *,
        name: str,
        status: str,
        duration_ms: int,
        **meta: Any,
    ) -> None: ...

    def on_event(self, event_type: str, **payload: Any) -> None: ...

    def on_summary(self, **summary: Any) -> None: ...
```

所有调用都包含 task_id 和 sequence。对象存储实现应把 sequence 放进 object key，避免同类事件覆盖：

```python
key = f"runs/{task_id}/events/{sequence:012d}-{event_type}.json"
```

---

## 七、DB 存储结构

> 本部分定义 DB 注入方案下 KnowEdge 内部通过 `DbClient` 写入的**三个逻辑数据集**。`DbClient` 在 `contracts/database.py` 暴露三个逻辑数据集常量：`DOCUMENT_TREES_INDEX="document_trees"`、`DOCUMENT_SECTIONS_INDEX="document_sections"`、`SECTION_CHUNKS_INDEX="section_chunks"`——这是公共数据集名称，**不是 `ClientConfig` 字段**：`ClientConfig` 不暴露任何物理索引名/分片/副本/参数等拓扑字段（见 3.2）。下游 `DbClient` 实现按这三个名称建对应存储（ES/OpenSearch 的 mapping + settings，或关系库的表）：`number_of_shards`/`number_of_replicas`、analyzer（如 `ik_max_word`）、`dense_vector` 的 HNSW 参数（`m`/`ef_construction`/`similarity`）等物理拓扑在建索引时一次性定，运行时不读不改这些 settings。换其他兼容 DB 后端时，由下游在 wrapper/bootstrap 脚本里按等价能力建表/建索引。若在 `DbClient` wrapper 里走自定义字段名，mapping 字段名相应改。`dense_vector` 的 `dims` 在建索引 mapping 时定，须与所注入 embedding 模型实际维度一致（见 7.2）。

DB 侧维护三个逻辑数据集。**只有 `document_trees` 是问答主路径强依赖的**，其余给检索工具/前端展示用：

| 数据集 | 常量 | 用途 | 问答主路径是否读 |
|---|---|---|---|
| `document_trees` | `DOCUMENT_TREES_INDEX` | 树头 + 完整文档树 payload（含节点 text） | **是**（取树来源，`TreeResolver` 重建） |
| `document_sections` | `DOCUMENT_SECTIONS_INDEX` | 文档树节点行（结构/元数据 + 节点正文，供检索工具/展示） | 否 |
| `section_chunks` | `SECTION_CHUNKS_INDEX` | 检索分块（含 embedding，供检索工具） | 否 |

> **没有独立的公共 `document_tree_nodes` 数据集**——节点级展开由 `document_sections` 承载（节点行 + 节点正文 `text`）。`document_sections` 与 `document_trees.tree_payload` 整树 blob 信息重叠但形态不同：问答主路径走 `document_trees` 一次性取整树重建，结构化检索/展示走 `document_sections` 节点行。当前 `KnowEdgeClient.query`（agentic 问答主路径）不读 `document_sections`/`section_chunks`——agent 在 `document_trees` 加载的内存树里检索。但 `document_sections`/`section_chunks` 是 agentic 路径的"出口"（写完给检索/前端用），也是 KnowEdge 原生 retrieval 流水线（独立对外暴露的检索 API）的召回源数据。SDK 第一版只收 `build`/`query`（agentic），retrieval 路径暂未收口；将来若收口，复用同一 `DbClient`。

### 7.1 document_trees 索引（★ 问答主路径取树来源）

```json
{
  "mappings": {
    "properties": {
      "doc_id": { "type": "keyword" },
      "tree_id": { "type": "keyword" },
      "document_revision_id": { "type": "keyword" },
      "document_sha256": { "type": "keyword" },
      "tree_sha256": { "type": "keyword" },
      "root_container_key": { "type": "keyword" },
      "root_payload": { "type": "object", "enabled": false },
      "canonical_sha256": { "type": "keyword" },
      "canonical_size_bytes": { "type": "long" },
      "node_count": { "type": "integer" },
      "created_at": { "type": "date" },
      "input_type": { "type": "keyword" },
      "document_name": {
        "type": "keyword",
        "fields": { "text": { "type": "text", "analyzer": "ik_max_word" } }
      },
      "tree_payload": { "type": "object", "enabled": false },
      "status": { "type": "keyword" },
      "summary_status": { "type": "keyword" },
      "workspace_id": { "type": "keyword" },
      "owner_id": { "type": "keyword" }
    }
  }
}
```

| 字段 | 必需 | 说明 |
|---|---|---|
| doc_id | 是 | 文档 ID，DB 文档 `_id`；问答侧按它取树 |
| tree_id | 是 | 树 ID |
| document_revision_id | 否 | 修订 ID |
| document_sha256 | 否 | 源文档 sha256 |
| tree_sha256 | 是 | 树 payload sha256；问答侧取树后校验 |
| root_container_key | 是 | 根容器键，`structure`（文档原生结构树）或 `result`（build 产物树）；与 SQL `document_trees.root_container_key` 对齐，`CHECK (root_container_key IN ('structure','result'))` |
| root_payload | 是 | 树级元数据（去掉根节点列表后的部分，如 `doc_name`/`build_mode`/`routing_profile`）；`object, enabled:false` 不索引只存。对应 SQL `document_trees.root_payload JSONB` |
| canonical_sha256 | 是 | 整棵树的 canonical JSON sha256（`sort_keys=True`、紧凑分隔符、`allow_nan=False`），存取 round-trip 完整性校验用；对应 SQL `document_trees.canonical_sha256` |
| canonical_size_bytes | 是 | canonical JSON 字节数；对应 SQL `document_trees.canonical_size_bytes BIGINT CHECK (>= 0)` |
| node_count | 是 | 树节点总数；对应 SQL `document_trees.node_count INTEGER CHECK (>= 0)` |
| created_at | 是 | 树创建时间戳；对应 SQL `document_trees.created_at TIMESTAMPTZ DEFAULT now()` |
| input_type | 否 | `pdf`/`markdown` |
| document_name | 是 | 文档名 |
| tree_payload | 是 | **完整嵌套树 dict**（含节点正文 + `routing_profile`/`display_page_by_physical_page`，结构见 7.4）；`object, enabled:false` 不索引只存 |
| status | 是 | 修订状态，问答侧只取 `answer_ready`（其他：`processing`/`failed`） |
| summary_status | 是 | 摘要状态，问答侧只取 `ready`（其他：`pending`/`failed`） |
| workspace_id | 否 | 多租户：工作空间 ID；单租户留空。由 `DbTreeStore` 从 `scope` 写入，问答侧按 scope 过滤 |
| owner_id | 否 | 多租户：所有者 ID；单租户留空。由 `DbTreeStore` 从 `scope` 写入，问答侧按 scope 过滤 |

> `root_container_key`/`root_payload`/`canonical_sha256`/`canonical_size_bytes`/`node_count`/`created_at` 六字段与 SQL `document_trees` 表对齐；`tree_payload` 是 DB 侧的整树冗余 blob（问答主路径取树来源），与 `root_payload`/节点行（见 [7.2](#72-document_sections--section_chunks-数据集检索工具展示用)）信息重叠但形态不同——问答走 `tree_payload` 一次性取整树重建，结构化检索/展示走 `document_sections` 节点行。`canonical_sha256` 与 `tree_sha256` 均为树完整性校验值，前者面向 SQL 存取 round-trip、后者面向 DB 对外契约。

示例数据：

```json
{
  "doc_id": "7f3c1a2e-8b4d-4e1f-9c2a-3b5d6e7f8a9b",
  "tree_id": "t1c2b3a4-0000-4ccc-9ccc-000000000001",
  "document_revision_id": "r2d3e4f5-0000-4ddd-adddd-000000000001",
  "document_sha256": "a1b2...e1f2",
  "tree_sha256": "f1e2...f1e2",
  "root_container_key": "structure",
  "root_payload": { "doc_name": "WALMART_2024Q1_10Q.pdf", "build_mode": "default", "routing_profile": {"strategy": "auto"} },
  "canonical_sha256": "9a8b...c3d4",
  "canonical_size_bytes": 84210,
  "node_count": 137,
  "created_at": "2026-08-14T03:21:07Z",
  "input_type": "pdf",
  "document_name": "WALMART_2024Q1_10Q.pdf",
  "tree_payload": { "...见 7.4..." },
  "status": "answer_ready",
  "summary_status": "ready",
  "workspace_id": "ws-tenant-a",
  "owner_id": "user-001"
}
```

### 7.2 document_sections / section_chunks 数据集（检索工具/展示用）

`document_sections`（文档树节点行，**含完整节点正文 `text`**，承担结构化检索/按节点定位/父子遍历职责）和 `section_chunks`（检索分块，含 embedding）。这两个数据集是 agentic 路径的"出口"——build 写完给检索工具/前端用，问答主路径本身只读 `document_trees`。

`document_sections` mapping：

```json
{
  "mappings": {
    "properties": {
      "section_id": { "type": "keyword" },
      "parent_id": { "type": "keyword" },
      "doc_id": { "type": "keyword" },
      "node_id": { "type": "keyword" },
      "title": { "type": "text", "analyzer": "ik_max_word",
                 "fields": { "keyword": { "type": "keyword" } } },
      "depth": { "type": "integer" },
      "summary": { "type": "text", "analyzer": "ik_max_word" },
      "title_path": { "type": "text", "analyzer": "ik_max_word",
                      "fields": { "keyword": { "type": "keyword" } } },
      "page_index": { "type": "integer" },
      "is_leaf": { "type": "boolean" },
      "text": { "type": "text", "analyzer": "ik_max_word" },
      "images": { "type": "object", "enabled": false },
      "content_segments": { "type": "object", "enabled": false }
    }
  }
}
```

| 字段 | 必需 | 说明 |
|---|---|---|
| section_id | 是 | section 主键，DB 文档 `_id`；`{doc_id}#{node_id}`，反查用它 |
| parent_id | 是 | 父 section_id；根节点为 `null` |
| doc_id | 是 | 所属文档 ID |
| node_id | 是 | 文档内先序编号，与 `document_trees.tree_payload` 节点的 `node_id` 对应 |
| title | 是 | 节点标题；`text` 子字段分词检索，`keyword` 子字段精确匹配/聚合 |
| depth | 是 | 树层级，根为 `0` |
| summary | 是 | 节点摘要，可为空串 |
| title_path | 是 | 标题路径；同样 `text`+`keyword` 双字段 |
| page_index | 否 | 来源物理页码 |
| is_leaf | 是 | 是否叶子节点 |
| text | 是 | **节点完整正文**；agent `read_nodes` 读的就是它 |
| images | 否 | 关联图片元数据；`enabled:false` 不索引只存 |
| content_segments | 否 | **精确片段 sidecar**：按 `node_id` 分组的有序片段数组，每片含 `segment_id`/`segment_index` 等；默认空数组 `[]`，`enabled:false` 不索引只存。对应 SQL `document_sections.content_segments JSONB NOT NULL DEFAULT '[]'`，供精确片段定位/对齐用 |

`section_chunks` mapping：

```json
{
  "mappings": {
    "properties": {
      "chunk_id": { "type": "keyword" },
      "doc_id": { "type": "keyword" },
      "section_id": { "type": "keyword" },
      "node_id": { "type": "keyword" },
      "chunk_index": { "type": "integer" },
      "title": { "type": "text", "analyzer": "ik_max_word",
                 "fields": { "keyword": { "type": "keyword" } } },
      "title_path": { "type": "text", "analyzer": "ik_max_word",
                      "fields": { "keyword": { "type": "keyword" } } },
      "page_index": { "type": "integer" },
      "chunk_text": { "type": "text", "analyzer": "ik_max_word" },
      "search_text": { "type": "text", "analyzer": "ik_max_word" },
      "token_count": { "type": "integer" },
      "text_hash": { "type": "keyword" },
      "embedding": { "type": "dense_vector", "dims": 1024,
                     "index": true, "similarity": "cosine" },
      "images": { "type": "object", "enabled": false }
    }
  }
}
```

| 字段 | 必需 | 说明 |
|---|---|---|
| chunk_id | 是 | chunk 主键，DB 文档 `_id`；`{doc_id}#{node_id}#{chunk_index}` |
| doc_id | 是 | 所属文档 ID |
| section_id | 是 | 所属 section_id（关联 `document_sections.section_id`） |
| node_id | 是 | 所属树节点 node_id |
| chunk_index | 是 | 段内序号，从 `0`；同一 section 下 chunk 按它排序 |
| title | 是 | 所属 section 标题 |
| title_path | 是 | 所属 section 标题路径 |
| page_index | 否 | 来源物理页码 |
| chunk_text | 是 | **chunk 纯正文切片**（节点 `text` 按窗口切分） |
| search_text | 是 | **检索增强文本**：`chunk_text` + 标题上下文；**embedding 向量用它生成**（不是 `chunk_text`），BM25 检索也用它 |
| token_count | 是 | chunk token 数 |
| text_hash | 是 | `chunk_text` 的 sha256，去重/一致性校验用 |
| embedding | 是 | 向量；`dense_vector`，`dims` 在 `PUT` 索引 mapping 时定（须与所注入 embedding 模型实际维度一致）、`index=true`、`similarity=cosine` |
| images | 否 | 关联图片元数据；`enabled:false` 不索引只存 |

> `embedding` 的 `dims` 在 `PUT` 索引 mapping 时定，不应在 SDK 契约中硬编码为 1024；建索引时须与所注入 embedding 模型实际维度一致。

### 7.3 写入语义：delete-then-write

`DbTreeStore` 对每个文档的每个数据集按 `doc_id` 采用 delete-then-write：先 `delete_by_query(term: doc_id)` 清掉旧记录，再 `index`（trees）/`bulk`（sections、chunks）写新记录。这保证同一文档的旧数据被整体替换，不会残留半截旧版本与半截新版本混读。多租户 `workspace_id`/`owner_id` 由 `DbTreeStore` 从调用点 `scope` 注入到顶层字段，问答侧取树/列文档时按 scope 构造 term 过滤。

### 7.4 tree_payload 嵌套结构（★ 重要）

`document_trees.tree_payload` 是一个 dict，外层是文档级元数据，`nodes` 是嵌套树节点列表：

外层字段：

| 字段 | 类型 | 必需 | 说明 |
|---|---|---|---|
| nodes | list[dict] | 是 | 嵌套树节点列表；可有多棵子树（多个根节点） |
| document_name | str | 否 | 文档名；`TreeResolver` 取它作 `document_name` 兜底 |
| routing_profile | dict \| None | 否 | 路由策略；`TreeResolver` 从这里取喂 `LocalTreeDocument.routing_profile` |
| display_page_by_physical_page | dict \| None | 否 | 物理页→展示页映射；`TreeResolver` 从这里取喂 provenance |

节点字段（`nodes` 列表元素，递归嵌套）：

| 字段 | 类型 | 必需 | 说明 |
|---|---|---|---|
| node_id | str | 是 | 文档内先序编号（如 `0000`/`0001`），文档内唯一 |
| title | str | 是 | 节点标题 |
| summary | str | 是 | 节点摘要，可为空串 |
| text | str | 是 | **节点正文**（agent `read_nodes` 读的就是它）；可为空串 |
| page_index | int \| None | 否 | 来源页码 |
| start_index | int \| None | 否 | 文本起始索引 |
| end_index | int \| None | 否 | 文本结束索引 |
| nodes | list[dict] | 是 | 子节点列表（非叶子节点）；叶子节点为 `[]` |

示例（tree_payload 完整内容）：

```json
{
  "document_name": "WALMART_2024Q1_10Q.pdf",
  "routing_profile": {"strategy": "auto"},
  "display_page_by_physical_page": {"1": 1, "2": 2},
  "nodes": [
    {
      "node_id": "0000",
      "title": "2024年第一季度报告",
      "summary": "沃尔玛 2024 财年第一季度 10-Q 报告。",
      "text": "沃尔玛 2024 财年第一季度 10-Q 报告全文...",
      "page_index": 1,
      "nodes": [
        {
          "node_id": "0001",
          "title": "财务摘要",
          "summary": "营收同比增长 6%。",
          "text": "本季度财务摘要：营收同比增长 6%...",
          "page_index": 3,
          "nodes": [
            {
              "node_id": "0002",
              "title": "营收分析",
              "summary": "本季度营收 1616 亿元，同比增长 6%。",
              "text": "本季度营收 1616 亿元，同比增长 6%，环比增长 2%...",
              "page_index": 5,
              "nodes": []
            }
          ]
        }
      ]
    }
  ]
}
```

> `tree_payload` 在 ES 里是 `object, enabled:false`——一个不透明 blob。下游 `DbClient` 实现只会把它当一个值传进传出，不应翻它内部重命名。`nodes` 内部结构（`node_id`/`title`/`summary`/`text`/`page_index`/`start_index`/`end_index`/`nodes`）由 KnowEdge 侧产出与 `TreeResolver` 消费，下游改了重建直接失败；下游可改的只有顶层存储字段名，这正是 `DbClient` wrapper 重命名能做的。

---

## 八、错误模型

Build 与 Query 不携带终端错误 DTO：`BuildResult` 无 `error` 字段、`SdkQueryResult` 无 `terminal_error` 字段。失败和取消都通过 `TaskHandle` 的异常语义暴露，不通过结果 DTO 携带结构化错误对象。

### 8.1 错误处理原则

- 参数和配置错误：在同步调用或 `submit_build`/`submit_query` 提交阶段抛出异常，不创建任务。
- 执行期错误：任务进入 `failed`；调用 `TaskHandle.result()` / `aresult()` 时**原样重新抛出任务异常**（不返回失败 DTO）。`TaskHandle.exception()` 可不重抛地查看该终态异常。失败信息同时进入任务事件。
- 结构化输出错误：初始生成失败后最多执行两次修复重试；仍未通过 JSON 与业务结构校验时，任务以异常形式失败（异常类型表示 `structured_output_invalid`）。
- 取消：任务经 `cancelling` 进入 `cancelled`，不进入普通失败重试路径；`result()` / `aresult()` 抛 `TaskCancelledError`，`exception()` 返回 `TaskCancelledError`。
- 等待超时：`result()` / `aresult()` / `exception()` 在 `timeout` 到期时抛 `TimeoutError`。
- 重试：`retry()` 仅对 `failed` 任务可用，创建新任务（新 `task_id`，`retry_of` 指向原任务）；不支持 pause/resume。
- 发布失败：不得返回成功；KnowEdge 内部对三数据集按 doc_id 采用 delete-then-write（先 `delete_by_query` 再 `index`/`bulk`），保证同一文档旧数据被整体替换，不会残留半截新版本。
- 回调失败：不允许破坏建树结果；runtime 记录观察器错误并继续任务。

### 8.2 异常类型与信息脱敏

任务异常是 runtime 归一化后的异常类型（携带稳定 `code` 与脱敏 `message`），不要求调用方依赖异常 `message` 文本分支判断——程序分支应按异常类型/`code`，不按措辞。约束异常 `message` 与 `TaskEvent.payload`：

- `message` 必须是可安全展示的脱敏摘要，不保证跨版本措辞稳定，不得用作程序分支依据。
- 供应商侧稳定错误码（若有）只保存归一化标识，不保存原始响应正文。
- Provider 凭据、数据库连接信息、请求正文、文档内容、模型思考内容和堆栈不得进入业务 DTO、异常 `message` 或 `TaskEvent.payload`。
- 原始异常和堆栈只允许进入受控的内部诊断日志，并受现有日志脱敏、访问控制和保留策略约束。

---

## 九、常见问题

**Q1：KnowEdge 自有 REST API、MCP、WebUI 是否调用 KnowEdgeClient？**

不调用。它们通过产品编排层直接组合共享 runtime、纯逻辑 core 和 KnowEdge 自有模型/数据库适配器。SDK 与产品编排层是 runtime 的平级消费者。

**Q2：为什么还要共享 runtime？**

取消、重试、任务状态、进度、日志和 Build/Query 编排不能在 SDK 与产品层各写一套。共享 runtime 保证双方使用同一生命周期语义，同时避免让产品依赖对外 SDK。

**Q3：SDK 能否关闭向量索引？**

不能。SDK Build 固定 `build_vectors=True`：必须生成向量并通过 `DbClient` 完成三数据集发布。`embedding_client`、`db_client`、`file_system` 均为必需依赖（见 3.2/4.1），缺一在提交阶段直接报错，不创建降级成功结果。build 始终把 chunk embedding 写入 `section_chunks`，并在写入完成、可检索后才返回 `status="completed"`。

**Q4：任务支持暂停后继续吗？**

不支持。只支持提交、运行、取消、失败和创建新任务重试。

**Q5：失败重试是否复用 task_id？**

不复用。重试创建新任务，retry_of 指向原任务；原任务、结果和事件保持不可变。

**Q6：TaskHandle.cancel 与 task.progress 有什么区别？**

`task.progress` 是只读的当前进度快照（0 到 100 的整数），供控制台、REST 状态接口和 WebUI 轮询使用；`TaskHandle.cancel()` 是协作式取消控制，提交取消请求后仍需继续调用 `result()` / `aresult()` 或消费事件流以确认最终状态。两者面向不同场景，互不替代。

**Q7：能否立即终止已经发出的 LLM/VLM HTTP 请求？**

取决于注入的模型 Provider 是否支持请求级 abort。runtime 保证调用前后和阶段边界检查取消；支持 abort 的适配器可立即中断，否则需要等当前外部调用返回或超时。

**Q8：为什么不再要求 OpenAI-compatible client？**

OpenAI 形状是某类 transport 协议，不应成为 KnowEdge SDK 的隐性 ABI。SDK 使用稳定的 Chat/Embedding 领域端口；OpenAI-compatible、DashScope 或其他模型访问实现均通过适配器接入。

**Q9：数据库接口限定哪种后端？**

当前 SDK 注入方案以 ES/OpenSearch 为默认后端：下游实现 `DbClient`（5 个标准 DB 原语，方法名沿用 ES/OpenSearch 风格），建树写 `document_trees`/`document_sections`/`section_chunks` 三个逻辑数据集，问答主路径从 `document_trees` 取整树重建。三数据集 mapping 与数据集名见[七、DB 存储结构](#七db-存储结构)。`DbClient` 的方法名是契约层稳定的，但默认后端可替换——其他兼容 DB 后端由下游在 wrapper 里适配同名方法（`index`/`get`/`search`/`bulk`/`delete_by_query`）即可接入，KnowEdge 不感知具体后端。当前版本**不在 `ClientConfig` 暴露更高存储抽象**——`db_client` 直接以 DB 原语注入，不预留 `TreeStore`/`KnowledgeAccessProvider` 之类的高层领域端口字段。

若后续要冻结面向领域记录的高层存储端口（非本版契约），其形态预计为**领域记录级**而非 DB 原语级：端口方法面向"对一份已建好的树执行什么存储动作"（如 upsert_tree / upsert_sections / upsert_chunks / delete_document / get_tree / list_answer_ready_ids），记录在边界处已定型，后端只负责持久化/检索，不做字段塑形、scope 过滤、查询 DSL 构造；不包含显式发布/暂存/提升原语，原子性由后端自管（delete-then-write、关系库事务等）。这样 DB 路径当前的简单性（下游只写 ~20 行 5 原语转发）不回退，换库时实现方实现上述领域方法即可，不必对抗 `bulk`/`search` 等当前后端特有的原语。

**Q10：取消时由谁清理半成品？**

由 KnowEdge 内部 `DbTreeStore` 的 delete-then-write 保证：每个文档的每张索引按 `doc_id` 先 `delete_by_query` 再写新记录，旧数据被整体替换，不会残留半截新版本。不能要求调用方在日志 callback 中解析事件并手工删除半成品。

**Q11：document_ids=None 时答哪些文档？**

由 `DbTreeStore.list_answer_ready_ids(scope)` 构造 ES query（`status=answer_ready AND summary_status=ready` + scope 过滤）调 `db_client.search`，再由 runtime 校验数量（≤500）和稳定顺序。

**Q12：ANSWER 与 CANDIDATE 如何区分？**

两档返回同一个 SdkQueryResult。看 result.output 或 result.status；CANDIDATE 档 answer 为空串且 citations 为空列表。

**Q13：如何获取“答案真正引用的候选”？**

用 result.citations 中的 evidence_id 过滤 result.candidates。

**Q14：回调是否是任务状态真源？**

不是。TaskHandle/runtime 状态机是真源；回调只是观察器。回调失败不能改变业务任务终态。

**Q15：三数据集的写入粒度是否完全冻结？**

本文件冻结的是高层语义：按 doc_id delete-then-write 写 `document_trees`/`document_sections`/`section_chunks` 三个逻辑数据集、按 scope 读取、列 answer-ready 文档、按 doc_id 删除文档。具体批量大小、`bulk` 分片、`_source` 投影、analyzer（如 `ik_max_word`）和字段重命名可在 `DbClient` wrapper 内进一步细化，但不得改变本文件的 build/query 业务入参与结果 DTO。

**Q16：扫描件 PDF 建树的视觉能力如何注入？**

分两个注入点，均为条件必填：**页面 VLM 识别**（整页→block 列表，block 级）走 `ClientConfig.vlm_client`（`VlmPageRecognizer` 协议，见 3.3）；**TOC 视觉抽取 + agentic 问答视觉**（一次 vision chat→文本，文本级）走 `ClientConfig.vision_client`（`ChatClient` 协议）。两者形状不同构不共用。对应分支未注入所需实例时提交阶段报错，不回退到 `chat_client`、不静默降级。各实例可与 `chat_client` 连接不同 endpoint、使用不同模型。下游适配器实现示例见[十、VLM 访问下游适配器示例](#十vlm-访问下游适配器示例)。VLM 调用使用与普通模型调用相同的取消检查、进度事件和日志出口。

**Q17：结构化输出校验失败后重试多少次？**

每个逻辑模型请求先执行一次初始生成，随后最多进行两次修复重试，即最多三次模型调用。任意一次校验成功即停止；两次修复后仍无效，任务以 `structured_output_invalid` 失败。每次调用均计入 usage 和预算。

**Q18：delete-then-write 是否要求跨数据集 ACID 事务？**

不要求。三数据集按 doc_id delete-then-write（先 `delete_by_query` 再 `index`/`bulk`）不是跨数据集物理 ACID 事务，而是业务可见性上的整体替换语义：同一文档的 `document_trees`/`document_sections`/`section_chunks` 旧记录被整体清掉再写新记录，不会新旧混读。问答主路径只读 `document_trees` 一个数据集，其余主要供检索工具消费，弱一致性窗口不影响取树重建。

**Q19：SDK 集成方现在是否需要实现 TaskExecutor？**

不需要。`TaskExecutor` 仍是未冻结的开放项，首轮集成必须省略 `ClientConfig.task_executor` 或传入 `None`，由 SDK 使用默认进程内执行器。自定义线程池与分布式任务平台是否使用同一扩展协议，将在执行范围、序列化、状态持久化和远程取消边界确定后另行冻结。

**Q20：Build 与 Query 失败为什么不通过结果 DTO 暴露错误对象？**

失败/取消不产生 `BuildResult`/`SdkQueryResult`。执行期失败（Provider 调用、解析、结构校验、发布等）由 runtime 归一化为任务异常，调用 `TaskHandle.result()` / `aresult()` 时**原样重新抛出**；`TaskHandle.exception()` 可不重抛地查看终态异常。这样成功路径的结果 DTO 保持收窄（只装成功终态数据），异常路径的失败上下文（阶段、Provider 类别等）通过异常携带，不污染成功 DTO。

**Q21：Provider 调用失败时 result() 是否抛异常？**

是。任务创建后的执行期失败（Provider 调用、解析、结构校验、发布等）不返回失败 DTO，`TaskHandle.result()` / `aresult()` 原样重新抛出任务异常；取消抛 `TaskCancelledError`；等待超时抛 `TimeoutError`。只有提交前错误由 SDK 方法直接抛异常，不创建任务。

**Q22：什么任务可以显式重试？**

只有 `failed` 任务可调用 `TaskHandle.retry()`，创建新任务（新 `task_id`，`retry_of` 指向原任务）；对非 `failed` 任务调用抛错。runtime 不会自动重试，是否重试完全由调用方决定。

---

## 十、VLM 访问下游适配器示例

扫描件 PDF 建树时，视觉能力分两个注入点（均为条件必填）：页面 VLM 识别走 `ClientConfig.vlm_client`（`VlmPageRecognizer`，block 级），TOC 视觉抽取 + agentic 问答视觉走 `ClientConfig.vision_client`（`ChatClient`，文本级）。下游实现适配器（不再以凭据三件套注入）。本节给出两套适配器的实现示例与注入写法。SDK 公共 Protocol 为 `ChatClient`/`EmbeddingClient`/`VlmPageRecognizer`/`DbClient`/`FileSystem`/`CacheSystem`/`RunCallback`（见 3.3/3.4/3.6/3.7）。

### 10.1 页面 VLM 识别（`VlmPageRecognizer` 实现，block 级）

下游负责把整页位图识别为 block 列表，实现 `VlmPageRecognizer` Protocol（见 3.3）并注入 `vlm_client`。以下以自建 MinerU 服务为例，下游完全可以换成别的 VLM + 自定义 prompt——KnowEdge 不暴露 OmniExtractor / MinerU / VLMClient 任何内部接口。

```python
from loguru import logger
from mineru_vl_utils import MinerUClient   # 下游的依赖，不是 KnowEdge 的


class ApplicationVlmRecognizer:
    """下游把自建 VLM 服务适配成 KnowEdge 的扫描件页面识别契约。

    以自建 MinerU VLM 服务为例（经网关暴露）。下游完全可以换成别的 VLM +
    自定义 prompt——KnowEdge 不暴露 OmniExtractor / MinerU / VLMClient 任何
    内部接口，本类是下游侧的适配器。

    裁图归属：image/chart 类 block **不填 image_path**，由 OmniExtractor 注入
    路（VLMRecognize）复用现有 `_crop_and_save` 兜底裁图并填路径。本 adapter
    只返回 block 的 bbox+type+content。
    """

    # Protocol block_type -> MinerU ContentBlock type。
    # seal 不在 MinerU BLOCK_TYPES 内（ContentBlock 构造会 assert），映射到 image。
    # image/chart 默认在 content_extract 的 skip_list 里（返回 None），走 recognize_region
    # 时直接返回空串，不调 MinerU。
    _TYPE_MAP = {
        "text": "text",
        "title": "title",
        "table": "table",
        "equation": "equation",
        "code": "code",
        "image": "image",
        "chart": "chart",
        "seal": "image",
    }
    # image/chart 类走 recognize_region 无意义（无可抽取文本），直接跳过 MinerU 调用。
    _NO_CONTENT_TYPES = {"image", "chart", "seal"}

    def __init__(self, server_url: str, model: str, api_key: str | None):
        self._unavailable = False
        try:
            self._c = MinerUClient(
                backend="http-client",
                model_name=model,
                server_url=server_url,
                server_headers=(
                    {"Authorization": f"Bearer {api_key}"} if api_key else None
                ),
                # 网关可能不实现 /v1/models 完整语义；model 已显式给出，跳过探针，
                # 否则构造期 _check_model_name 会因 404/列表不符而 RequestError，
                # 导致 adapter 永久不可用。
                skip_model_name_checking=True,
                use_tqdm=False,
                debug=False,
            )
        except Exception as e:
            # 对齐 VLMRecognize 的"不阻断、运行时跳过"语义：构造失败不抛，
            # recognize_page/recognize_region 调用时返回空，由调用方兜底跳过该页。
            self._unavailable = True
            self._c = None
            logger.warning(
                f"ApplicationVlmRecognizer: MinerUClient init failed "
                f"(server={server_url}, model={model}): {e}. VLM pages will be skipped."
            )

    def recognize_page(self, image, *, page_idx):
        # 整页识别 -> block 列表。MinerUClient.two_step_extract 内部完成
        # layout 检测 + 按块内容抽取 + post_process，输出 ContentBlock 列表，
        # bbox 恒为 [0,1] 归一化（ContentBlock 强制 assert）。
        if self._unavailable:
            return []
        try:
            blocks = self._c.two_step_extract(image)
        except Exception as e:
            logger.warning(f"Page {page_idx}: recognize_page failed: {e}, returning empty")
            return []

        out = []
        for b in blocks:
            # ContentBlock.content 对 image/chart/未抽取块默认 None；text 类必含。
            # 下游 _build_raw_block 用 block.get("content","") 取值，若塞 None
            # 进去会拿到 None（key 存在 -> get 返回 None 而非默认 ""），
            # _clean_text_content(None) 会炸，故这里统一兜底为 ""。
            entry = {
                "bbox": b.bbox,                 # [0,1] 归一化，直接交给下游 _normalize_bbox
                "type": b.type,
                "content": b.content or "",
                "score": 1.0,
                "angle": getattr(b, "angle", None),
                # image/chart 不填 image_path：裁图走 OmniExtractor 兜底。
            }
            out.append(entry)
        return out

    def recognize_region(self, cropped, *, block_type):
        # 单区域内容提取 -> 文本。block_type 取 Protocol 枚举：
        # text/title/table/equation/image/chart/code/seal。
        if self._unavailable:
            return ""
        if block_type in self._NO_CONTENT_TYPES:
            # image/chart/seal 无可抽取文本，返回空串（对齐 MinerU skip_list 语义）。
            return ""
        mineru_type = self._TYPE_MAP.get(block_type, "text")
        try:
            result = self._c.content_extract(cropped, type=mineru_type)
        except Exception as e:
            logger.warning(
                f"recognize_region failed (type={block_type}->{mineru_type}): {e}, "
                f"returning empty"
            )
            return ""
        return result or ""
```

`recognize_page` 返回的 block 列表字段契约见 [3.3 `VlmPageRecognizer`](#33-protocol-契约定义)。要点：

- **bbox**：MinerUClient 输出恒为 `[0,1]` 归一化（`ContentBlock` 构造 assert），直接交给下游 `_normalize_bbox`（`parser.py:205`）按归一化分支缩放，无需转换。像素坐标亦可，二者下游都收。
- **content**：`ContentBlock.content` 对 image/chart 类默认 `None`，这里统一兜底为 `""`（否则下游 `block.get("content","")` 拿到 `None` 污染 `_clean_text_content`）。text/title/table/equation/code 类必含正文。
- **image_path**：image/chart 类**不填**——裁图由 OmniExtractor 注入路 `VLMRecognize` 复用现有 `_crop_and_save` 兜底完成（设计文档 §4.2 第 3 点）。
- **失败语义**：`recognize_page` 失败返回空 list、`recognize_region` 返回空串，均不抛异常（对齐 `_mineru_two_step` 的 try/except 兜底，`vlm_recognize.py:313-317`）。
- **构造期失败**：`MinerUClient` 构造失败（网关不可达、`/v1/models` 不符）不抛，置 `_unavailable`，运行时 recognize 调用返回空，由 `VLMRecognize` 跳过该页（对齐 `vlm_recognize.py:154-162`）。

### 10.2 TOC 视觉抽取（vision 版 `ApplicationChatAdapter`，文本级）

TOC 视觉抽取是一次 vision chat：输入 `image + prompt`，输出文本，与 `ChatClient.complete` 的 `ChatRequest`/`ChatResponse` 1:1 同构。复用 `ChatClient` 协议，不新造协议。

```python
class ApplicationTocVisionClient:
    """下游把 VLM 网关适配成 KnowEdge 的 vision chat 契约，供 TOC 视觉抽取。"""

    def __init__(self, vlm_gateway, *, model: str):
        self._gateway = vlm_gateway
        self._model = model

    def complete(self, request: ChatRequest) -> ChatResponse:
        prompt = request.messages[-1]["content"]
        image = request.image_inputs[0]
        resp = self._gateway.vision_complete(
            model=self._model, prompt=prompt, image=image,
        )
        return ChatResponse(
            content=resp.text, tool_calls=None, finish_reason="stop",
            usage={}, model_id=self._model,
        )
```

### 10.3 注入

扫描件 PDF 建树的视觉能力分两套注入：`ApplicationVlmRecognizer`（10.1）注入 `vlm_client`（页面 VLM 识别，block 级），`ApplicationTocVisionClient`（10.2）注入 `vision_client`（TOC 视觉抽取 + agentic 问答视觉，文本级）。下游适配器自持凭据，不再以凭据三件套注入。

```python
client = KnowEdgeClient(ClientConfig(
    chat_client=injected_chat_client,
    embedding_client=injected_embedding_client,
    db_client=injected_db_client,
    file_system=injected_file_system,                       # 持久对象存储（OBS/S3/本地）
    vlm_client=ApplicationVlmRecognizer(...),          # 页面 VLM 识别（block 级）
    vision_client=ApplicationTocVisionClient(...),      # TOC 视觉抽取 + agentic 问答视觉（文本级）
    cache_system=None,                                  # 不传则用内置 MemoryCache
))
```

下游不再以 `api_key` / `base_url` / `model` 凭据三件套注入——凭据由各 adapter 自身持有。

---

## 附录 A：图片落地与读取

> 建树过程中的图片（PyMuPDF 自生图、VLM 裁剪图）是终端产物，落地与读取通过注入的存储契约完成，**不再由 `image_storage`/`cache_dir` 的 scheme 字符串决定**（这些字段已从 `ClientConfig` 移除）。持久图片走 `FileSystem`（`write_bytes` 落 `FileRef`，`read_bytes` 读回），任务期临时图片走 `CacheSystem`（`put` 落 `CacheRef`，`get` 读回，消费完即释放）。具体实现细节属 KnowEdge 内部，非对外契约。
