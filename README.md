# KnowEdge SDK 对外接口文档（建树 + 问答）

> 本文面向 **KnowEdge 核心/产品开发人员**与 **SDK 集成开发人员**，用于说明如何注入 LLM、VLM、Embedding 与 DbClient，并完成建树、向量索引和问答集成。
>

> **当前实现基线（2026-08-20）**：`know-edge==0.2.0`，代码提交 `e87425ff`。本次只校正与当前冻结接口冲突的内容：Build/Query 不再接收 `scope`，租户隔离由 tenant-bound `DbClient` 负责；数据库契约为四个逻辑数据集的一次原子发布。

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
from pathlib import Path

from know_edge.sdk import ClientConfig, KnowEdgeClient, OutputMode, TaskCancelledError

client = KnowEdgeClient(
    ClientConfig(
        # 以下均为调用方预先初始化的实例。
        # 凭据、endpoint、连接池均由实例自身持有。
        chat_client=injected_chat_client,
        embedding_client=injected_embedding_client,
        # DB 注入：下游实现五个 DbClient 方法并在实例上绑定租户；build/query 共用。
        db_client=tenant_bound_db_client,
        # 持久对象存储：下游实现 FsClient（OBS/S3/本地）。
        fs_client=injected_file_system,
        # Omni 扫描件提取：用户部署的版面识别模型，输出带坐标的 block 列表。
        vlm_client=injected_vlm_client,
        # task-scoped 临时数据缓存；不传则用内置 MemoryCache
        cache_client=None,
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
| 模型适配器 / DbClient | 调具体模型；DbClient 翻译中立记录/query/action、绑定租户并映射物理存储 | 把供应商或物理数据库细节泄漏进 core |
| 产品编排层 | 组合 runtime 与 KnowEdge 自有适配器 | 调用对外 SDK 或复制一套建树/答题逻辑 |

SDK 交付物在物理包上包含其依赖的 core/runtime；SDK 集成开发仅需面向 know_edge.sdk 公共接口。

---

## 二、快速开始

### 0. 环境前置

| 依赖 | 要求 |
|---|---|
| Python | ≥ 3.11 |
| KnowEdge SDK | 安装对外交付的 SDK 包 |
| Chat | SDK 集成方实现并注入 ChatClient；统一承载文本、结构化输出、工具调用与多模态 chat |
| VLM | 按需注入 `vlm_client`，连接用户部署的 Omni 扫描件版面识别模型（整页→block 列表） |
| Embedding | SDK 集成方实现并注入 EmbeddingClient；SDK Build 必需 |
| DB | SDK 集成方实现并注入 DbClient（5 个标准方法）；建树原子发布四个逻辑数据集，build/query 共用 |

### 1. 实现 SDK 端口协议

SDK 提供稳定的 `Protocol`、请求/响应 DTO、任务运行时和业务入口；SDK 集成方负责使用现有模型与存储模块实现适配器，并把适配器实例注入 `KnowEdgeClient`。不要求现有模块改用 KnowEdge 的内部实现，也不要求继承某个供应商 SDK。

以下接口构成集成实现清单（Protocol 契约与适配器实现示例见[三、注册扩展](#三注册扩展)）：

| SDK 接口 | 必要性 | 注入位置 | 集成实现职责 |
|---|---|---|---|
| ChatClient | 必须 | ClientConfig.chat_client | 文本、结构化输出、工具调用与多模态 chat；通过 `image_inputs` 和 `request_kind` 区分职责 |
| EmbeddingClient | 必须 | ClientConfig.embedding_client | Build 阶段生成向量；不得静默跳过 |
| DbClient | 必须 | ClientConfig.db_client | 5 个数据库中立方法（index/get/search/bulk/delete_by_query）；调用方负责物理映射和租户隔离 |
| FsClient | 必须 | ClientConfig.fs_client | 持久对象接口（read_bytes/write_bytes/list/exists/delete）；原始 `input_bytes` 不会自动写入 FS |
| VlmPageRecognizer | 条件必填 | ClientConfig.vlm_client | Omni 扫描件页面版面识别（整页→带坐标的 block 列表）；与 ChatClient 的文本响应形状不同构。示例实现见 10.1 |
| CacheClient | 可选 | ClientConfig.cache_client | task-scoped 临时数据；不传时使用内置 MemoryCache |
| RunCallback | 可选 | 每次 build/query 调用 | 推送进度、日志和摘要 |

这些接口使用结构化子类型：具体类只要满足 Protocol 即可注入，不强制继承。下面显式继承 Protocol，主要用于提高 IDE 导航和静态类型检查的可读性。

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
        # 按需添加用户部署的 Omni 扫描件版面识别模型。
        # vlm_client=injected_vlm_client,
        fs_client=injected_file_system,
        # cache_client=None,  # 不传则用内置 MemoryCache
    )
)
```

SDK 不读取调用方的模型或数据库凭据，不从环境变量推断外部连接，也不自行创建调用方的 HTTP/数据库 transport。注入实例的生命周期由创建这些实例的应用负责。

### 3. 提交建树任务

```python
task = client.submit_build(
    input_bytes=Path("/abs/report.pdf").read_bytes(),
    input_name="report.pdf",
)
result = task.result()

print(result.doc_id, result.status)
print(len(result.sections or []), len(result.chunks or []))
```

SDK Build 固定 `build_vectors=True`：必须生成向量并通过一次 `DbClient.bulk()` 原子发布四个逻辑数据集。`chat_client`/`embedding_client`/`db_client`/`fs_client` 均为 SDK 必需依赖，缺少任一在构造或执行阶段报错、不创建降级成功结果。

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

`cancel()` 只提交协作式取消请求，不阻塞等待清理完成；应继续调用 `result()` / `aresult()` 或消费事件流以确认最终状态。请求被接受返回 `True`；任务已终态、已在 cancelling，或 Build 已进入不可取消的 commit 区段时返回 `False`。不提供 pause/resume。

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
@dataclass(frozen=True, slots=True)
class ClientConfig:
    chat_client: ChatClient
    embedding_client: EmbeddingClient
    db_client: DbClient
    fs_client: FsClient
    vlm_client: VlmPageRecognizer | None = None
    cache_client: CacheClient | None = None
    max_workers: int = 4
    max_retained_tasks: int = 1_000
    max_model_concurrency: int = 4
```

| 字段 | 必填 | 说明 |
|---|---|---|
| chat_client | 是 | 调用方注入的统一 Chat 实例，承载文本、结构化输出、工具调用及多模态 chat；TOC 视觉抽取通过 `image_inputs` 与 `request_kind="vision_extraction"` 路由。未注入在提交阶段报错，不静默跳过 |
| embedding_client | 是 | 调用方注入的 Embedding 实例；SDK Build 固定 `build_vectors=True`，强制生成向量。不得静默跳过；未注入在提交阶段报错，不创建降级成功结果 |
| db_client | 是 | 数据库中立的 `DbClient`（见 3.5），5 个方法全部保留。Build 通过一次 `bulk()` 原子发布四个逻辑数据集；调用方负责物理映射和租户隔离 |
| fs_client | 是 | 持久对象接口 `FsClient`（见 3.6），5 个方法：read_bytes/write_bytes/list/exists/delete。原始输入不会自动持久化；显式 `output_json` 和 debug artifact 才写入 FS |
| vlm_client | 条件必填 | Omni 扫描件**页面版面识别**实例（`VlmPageRecognizer`，见 3.3），连接用户部署模型并把整页转换为带坐标的结构化 block。它不是普通多模态 chat，与 `ChatClient` 的响应形状不同构。示例实现见 10.1 |
| cache_client | 否 | 瞬态字节缓存 `CacheClient`（见 3.6），6 个方法。未注入时使用内置 `MemoryCache`，不提供跨进程恢复或持久事实语义 |
| max_workers | 否 | 本地任务运行时线程池上限，默认 4。必须为正整数 |
| max_retained_tasks | 否 | 内存中保留的任务快照上限，默认 1_000。必须为正整数 |
| max_model_concurrency | 否 | 模型调用并发上限，默认 4。必须为正整数 |

> ClientConfig 保存可跨任务复用的实例。调用方负责确认这些实例能否并发复用；SDK 不复制、不序列化、不读取其私有成员。`chat_client`/`embedding_client`/`db_client`/`fs_client` 为必需依赖，任一为 `None` 在构造时即抛 `ValueError`。
>
> 注入实例默认由调用方持有生命周期。关闭 KnowEdgeClient 只关闭 SDK 内部的任务运行时，不会关闭外部共享的模型、DB、FS 或连接池实例。
>
> ClientConfig **不暴露**任务执行器、物理索引名、租户字段映射、`cache_dir`/`image_storage` 路径或 `omni` 扫描件内部子配置。逻辑数据集名由 SDK 固定，物理拓扑与租户绑定由 `DbClient` 实现负责。

普通多模态 LLM 调用统一走 `chat_client`；同一适配器可依据 `ChatRequest.request_kind` 在内部路由到不同模型或 endpoint。`vlm_client` 仅用于 Omni 扫描件页面版面识别，输出 block 列表，不承担 TOC/问答的普通 vision chat。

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
    页面 VLM 识别输出带坐标的 block 列表，与 ChatClient 的多模态文本响应形状不同构，
    故保留独立注入点，不共用一个实例。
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

ChatRequest/ChatResponse 由 SDK 提供，覆盖普通文本、结构化输出、视觉输入和原生工具调用。所有这些请求都通过同一个 `chat_client` 进入；适配器可依据 `request_kind` 在内部选择不同模型或 endpoint。**适配器由下游自行实现**（见 3.4 示例），SDK 不提供任何内置 adapter——Protocol 是公共契约，OpenAI-compatible 适配只是示例形态，不是 SDK 自带。

`EmbeddingClient.model_id` 与 `ChatResponse.model_id` 是显式契约。`chat_client` / `embedding_client` / `db_client` / `fs_client` 均**必需**；DbClient 和 FsClient 不要求提供 `model_id`。

ChatRequest 的稳定字段包括 messages、image_inputs、tools、tool_choice、response_format、max_output_tokens、request_kind 和 request_id；ChatResponse 的稳定字段包括 content、tool_calls、finish_reason、usage 和 model_id。原始供应商响应、思考内容、签名和凭据不进入公共 DTO 或任务事件。

> `vlm_client` 是 Omni 扫描件页面版面识别端口，输出带坐标的 block 列表；TOC 视觉抽取与 agentic 问答视觉仍走统一的 `chat_client`，两者不要混用。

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
            request_kind=request.request_kind,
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

    async def acomplete(self, request: ChatRequest) -> ChatResponse:
        """Call the gateway's native async API and apply the same normalization."""
        provider_response = await self._model_gateway.acomplete(request)
        return convert_chat_response(provider_response)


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

`DbClient` 是下游侧唯一要实现的数据库接口。五个方法名称和签名保持不变，但参数和返回值是 KnowEdge 的数据库中立协议，不是 Elasticsearch 原生 action、query 或 hits。ES/OpenSearch、关系数据库和其他后端都由调用方适配。

五个方法都属于公共契约；即使当前主要执行路径暂未调用其中某个方法，也不能从实现中删除。

```python
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Protocol

from know_edge.sdk import BulkReceipt


class DbClient(Protocol):
    """Translate standard records and neutral queries to a caller-owned backend."""

    def index(self, *, index: str, id: str, body: Mapping[str, Any]) -> Mapping[str, Any]:
        ...

    def bulk(self, actions: Iterable[Mapping[str, Any]]) -> BulkReceipt:
        """Atomically commit one Build publication and return its receipt."""
        ...

    def delete_by_query(self, *, index: str, query: Mapping[str, Any]) -> Mapping[str, Any]:
        ...

    def get(self, *, index: str, id: str) -> Mapping[str, Any] | None:
        ...

    def search(
        self,
        *,
        index: str,
        query: Mapping[str, Any],
        source: Sequence[str] | None = None,
        size: int = 100,
    ) -> Mapping[str, Any]:
        ...
```

适配器需要把 `{"filters": ..., "order_by": ...}` 翻译成物理查询，把物理结果恢复成 `{"total": ..., "hits": [{"id": ..., "source": ...}]}`。`bulk()` action 使用 `operation/index/id/body/query` 字段；不能直接返回 `helpers.bulk()` 的 tuple。

下游实现骨架：

```python
# db_client_impl.py
class TenantBoundDbClient:
    """Translate the neutral contract and enforce one tenant on all five methods."""

    def bulk(self, actions):
        publication = [self._translate_action(action) for action in actions]
        result = self._backend.atomic_publish(publication)
        return {
            "acknowledged": True,
            "errors": False,
            "affected": result.affected,
            "published_vector_count": result.published_vector_count,
            "vector_searchable": result.vector_searchable,
            "vector_index_id": result.vector_index_id,
        }

    # index/delete_by_query/get/search 也必须实现，并采用相同租户绑定与字段恢复规则。
```

#### FsClient 实现

`FsClient` 是与 `DbClient` 对称的持久对象存储端口——5 个方法（`read_bytes`/`write_bytes`/`list`/`exists`/`delete`，契约见 3.6）。下游可包装 OBS、S3 或本地目录；JSON 序列化和 object key 组织由 KnowEdge 侧负责。

下游最小参考实现（放你自己的项目里，KnowEdge 不提供）——华为云 OBS 版：

```python
# file_system_impl.py
from esdk_obs_sdk.obs import ObsClient   # 或 boto3 S3 兼容
from know_edge.contracts.filesystem import FileRef


class ObsFileSystem:
    """FsClient 的 esdk-obs-python 转发（OBS 后端示例）。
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
    fs_client=injected_file_system,
    vlm_client=injected_vlm_client,         # Omni 扫描件页面版面识别（block 级）
    cache_client=None,                     # 不传则用内置 MemoryCache
))
```

### 3.5 DbClient 边界与多后端

> `DbClient` 只依赖 SDK 公共契约，不依赖 KnowEdge core。它负责把标准记录、中立 query/action 翻译到物理数据库，并把结果恢复为标准 envelope；字段映射、物理路由和租户隔离都属于该适配层。
>
> **租户边界**：SDK 不定义 `workspace_id`、`owner_id` 或其他租户字段，也不接收动态 `scope`。调用方应注入 tenant-bound DbClient，并在 `index`/`bulk`/`delete_by_query`/`get`/`search` 五个方法中保持一致隔离。
>
> **物理拓扑**：逻辑数据集固定为 `document_trees`、`document_pages`、`document_sections`、`section_chunks`。表、索引、schema、alias、分片和向量参数由 DbClient/bootstrap 自行决定，SDK 没有默认数据库后端。

### 3.6 FsClient 与 CacheClient 边界

SDK 的存储接入分两套契约：**持久对象存储** `FsClient`（必需）与**瞬态字节缓存** `CacheClient`（可选）。两者职责严格分离，不互相替代。

#### FsClient（持久对象存储，必需）

`FsClient` 是 provider-neutral 的对象文件系统契约，用对象 key 而非 POSIX 路径，使同一 runtime 可由本地目录、OBS、S3 或内存实现支撑：

```python
@dataclass(frozen=True)
class FileRef:
    key: str            # 对象 key（非 POSIX 路径）
    name: str           # 展示用文件名
    media_type: str | None = None
    size: int | None = None
    etag: str | None = None


class FsClient(Protocol):
    def read_bytes(self, ref: FileRef) -> bytes: ...
    def write_bytes(self, key: str, data: bytes, *, media_type: str | None = None) -> FileRef: ...
    def list(self, prefix: str) -> tuple[FileRef, ...]: ...
    def exists(self, ref: FileRef) -> bool: ...
    def delete(self, ref: FileRef) -> None: ...
```

契约要点：

- **是持久对象存储接口**，可实现为 OBS、S3、本地目录或其他持久存储。实现自持鉴权、传输、分页、重试及第三方抽取器所需的私有本地 spooling。
- **只承载显式持久化对象**：当前 SDK 不自动保存原始 `input_bytes`；显式 `output_json` 和 debug artifact 才写入 FS。任务临时数据走 `CacheClient`。
- **无能力 preflight**：不支持或失败的操作在调用时抛异常并附可用原因，不做前置能力探测。
- **bucket/endpoint/凭据**由实现自持，`ClientConfig` 只收 `fs_client` 实例。
- **不提供高层组合原语**：无批量写、无 append。要批量是调用方循环 `write_bytes`，要 append 是调用方 `read_bytes`+拼+`write_bytes`。避免在基本原语层泄漏对象存储没有的能力。

#### 输入与导出的 FS 落点

- `build` 直接消费调用方提交的 `input_bytes`，不会自动将原始输入写入 FS；原始文档的持久化、下载和预览由调用方系统负责。
- `output_json` 是 FS object key，**不应描述为必然的本地文件路径**——它在 FS 中是一个对象，后端是本地目录还是 OBS 由实现决定。

#### CacheClient（瞬态字节缓存，可选）

独立 `CacheClient` 契约（`MemoryCache` 是 SDK 内置默认实现）：

```python
@dataclass(frozen=True)
class CacheRef:
    key: str
    size: int
    etag: str


class CacheMissError(KeyError): ...


class CacheClient(Protocol):
    def get(self, ref: CacheRef) -> bytes: ...           # 不存在抛 CacheMissError
    def put(self, key: str, data: bytes) -> CacheRef: ...
    def list(self, prefix: str) -> tuple[CacheRef, ...]: ...
    def exists(self, ref: CacheRef) -> bool: ...
    def delete(self, ref: CacheRef) -> None: ...
    def delete_prefix(self, prefix: str) -> None: ...
```

契约要点：

- **只承载 task-scoped staging**——同一任务内阶段间传递的临时字节。
- **普通用户不需实现**：未注入 `cache_client` 时 SDK 使用内置 `MemoryCache`。
- **内部阶段在数据消费完后立即释放**；返回的 handle 在所属阶段释放前可读，但调用方不得假设它存活到 Build/Query attempt 结束。
- **attempt 终态只做兜底清理**：仅在异常、取消或遗漏情况下对 task 前缀做清理，不构成正常路径。
- **不提供跨进程恢复或持久事实语义**：条目可被驱逐、从不作为持久真相。显式持久输出和 debug artifact 必须用 `FsClient`，不用此接口。
- **诊断 artifact**：Pro/Lite 默认不写诊断 artifact；只有 `debug_log=True` 时才通过 FS 持久化诊断产物。

### 3.7 可选运行时适配器 RunCallback

以下接口不参与建树和问答算法本身：

- 需要把事件主动写入日志或监控系统时，实现 `RunCallback`（契约见[六、任务运行时](#六任务运行时)）。
- 通过 `TaskHandle.progress` 获取进度快照，或通过 `TaskHandle.cancel()` 取消任务时，不必实现上述可选接口。

---

## 四、接口一：KnowEdgeClient.build（建树）

### 4.1 职责

把原始文档解析为内存文档表示；扫描件页面按需调用注入的 `vlm_client` 提取带坐标的版面 block，TOC 视觉抽取等多模态 LLM 请求统一调用 `chat_client`。随后构建结构化文档树，生成 page/section/chunk，调用注入的 Embedding 实例生成向量，并通过 DbClient 原子发布四个逻辑数据集。

共享 runtime 负责完整编排：

```text
校验输入（chat/embedding/db/fs 四实例必注入，缺即报错）
  → 解析/抽取
  → 构建树与摘要
  → 扁平化 sections
  → 生成 chunks
  → 生成 embeddings
  → 生成数据库中立的标准记录与 action
  → 一次 bulk 原子发布四个逻辑数据集和 current pointer
```

SDK Build 固定 `build_vectors=True`：向量写入完成且 DbClient 证明可检索后才返回 `status="completed"`。`chat_client`/`embedding_client`/`db_client`/`fs_client` 任一缺失在构造或执行阶段报错。

### 4.2 接口

同步入口：

```python
def build(
    self,
    input_bytes: bytes,
    *,
    input_name: str,
    doc_id: str | None = None,
    tree_mode: str = "pro",
    debug_log: bool = False,
    output_json: str | None = None,
    run_callback: RunCallback | None = None,
) -> BuildResult: ...
```

任务式入口使用相同业务参数：

```python
def submit_build(
    self,
    input_bytes: bytes,
    *,
    input_name: str,
    doc_id: str | None = None,
    tree_mode: str = "pro",
    debug_log: bool = False,
    output_json: str | None = None,
    run_callback: RunCallback | None = None,
) -> TaskHandle[BuildResult]: ...
```

### 4.3 入参字段说明

| 参数 | 类型 | 默认 | 说明 |
|---|---|---|---|
| input_bytes | bytes | — | 文档二进制；调用方负责读取源文件（本地路径、OBS/S3 对象等）为 bytes 后投递。SDK 公开契约不暴露本地路径读取 |
| input_name | str | — | 配合 input_bytes 提供文件名，用于类型判断与展示命名；必填 |
| doc_id | str \| None | 自动生成 | 文档唯一 ID；未传时由源字节 SHA256 生成稳定 ID |
| tree_mode | str | pro | pro 完整多层树；lite 精简树 |
| debug_log | bool | False | 是否通过 fs_client 写出任务调试 artifact；不改变任务正确性 |
| output_json | str \| None | None | 可选树 JSON 导出的相对 FS object key；不能是本地绝对路径 |
| run_callback | RunCallback \| None | None | 每次任务的进度/日志观察器 |

输入校验：

- `input_bytes` 与 `input_name` 均**必填**：调用方负责把源文件（本地路径、OBS/S3 对象等）读取为 bytes 后投递；SDK 公开契约不暴露本地路径读取，不接受 `input_path`。两者缺一在提交阶段直接报错。
- `chat_client` / `embedding_client` / `db_client` / `fs_client` 均**必需**；Build 固定生成向量并通过一次 `DbClient.bulk()` 原子发布。
- TOC 视觉抽取与其他多模态 LLM 请求通过 `chat_client` 的 `image_inputs` 和 `request_kind` 承载，不存在第二个 ChatClient 注入点。
- `vlm_client` 为**条件必填**：Omni 扫描件页面版面识别分支（`VlmPageRecognizer`，见 3.3）使用用户部署模型输出 block 列表。示例实现见 10.1。
- run_callback 是 per-run 数据。

### 4.4 输出

#### BuildResult 字段

```python
@dataclass(frozen=True, slots=True)
class BuildResult:
    doc_id: str
    status: Literal["completed"]
    retrieval_ready: bool
    revision_id: str
    tree_id: str
    tree: Mapping[str, Any]
    section_count: int
    chunk_count: int
    vector_count: int
    vector_dimensions: int | None
    output_json: str | None = None
    output_ref: FileRef | None = None
    sections: tuple[DocSection, ...] = ()
    chunks: tuple[DocChunk, ...] = ()
    warnings: tuple[str, ...] = ()
```

| 字段 | 类型 | 说明 |
|---|---|---|
| doc_id | str | 文档唯一 ID |
| status | str | 仅 `completed`（成功终态）；失败/取消不通过 DTO 返回，见 4.4 错误语义 |
| retrieval_ready | bool | 树、分块和向量已成功发布且可检索 |
| revision_id / tree_id | str | 不可变 Revision 与本次 Tree 身份 |
| tree | Mapping | 对外树结构 |
| section_count / chunk_count / vector_count | int | 本次 Build 的投影与向量数量 |
| vector_dimensions | int \| None | 已发布向量维度 |
| output_json | str \| None | 传入 output_json 且成功写出时有值 |
| output_ref | FileRef \| None | 显式导出成功后的对象引用 |
| sections | tuple[DocSection, ...] | 扁平节点副本 |
| chunks | tuple[DocChunk, ...] | chunk 副本；不含 embedding |
| warnings | tuple[str, ...] | 非终止性告警 |

> `BuildResult` 无 `error` 字段。失败/取消不产生结果 DTO；`result()` 重新抛出任务异常或 `TaskCancelledError`。Build 成功时 `retrieval_ready=True` 且 `vector_count == chunk_count`。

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
    retrieval_ready=True,
    revision_id="...",
    tree_id="...",
    tree={...},
    section_count=12,
    chunk_count=24,
    vector_count=24,
    vector_dimensions=1024,
    output_json="reports/WALMART_2024Q1_10Q.tree.json",
    sections=(...),
    chunks=(...),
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
    question: str,
    *,
    document_ids: Sequence[str] | None = None,
    output: OutputMode | str = OutputMode.ANSWER,
    policy: QueryPolicy | str | None = None,
    run_callback: RunCallback | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> SdkQueryResult: ...
```

任务式入口：

```python
def submit_query(
    self,
    question: str,
    *,
    document_ids: Sequence[str] | None = None,
    output: OutputMode | str = OutputMode.ANSWER,
    policy: QueryPolicy | str | None = None,
    run_callback: RunCallback | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> TaskHandle[SdkQueryResult]: ...
```

### 5.4 入参字段说明

| 参数 | 类型 | 必填 | 默认 | 说明 |
|---|---|---|---|---|
| question | str | 是 | — | 用户问题；`AgenticQuestion` 是内部 Runtime 模型，不是公共输入类型 |
| document_ids | Sequence[str] \| None | 否 | None | 指定文档；None 时从当前 bound DbClient 的可见范围列出最多 500 个 answer-ready 文档 |
| output | OutputMode \| str | 否 | ANSWER | 返回完整答案或仅候选 |
| policy | QueryPolicy \| str \| None | 否 | precise | 公开策略仅两个名称：`precise`（高召回精细）与 `balanced`（低成本平衡）。`QueryPolicy.resolve()` 接受枚举、字符串或 None（默认 `precise`），未知值抛 `ValueError` |
| run_callback | RunCallback \| None | 否 | None | 任务进度与日志观察器 |
| metadata | Mapping[str, Any] \| None | 否 | None | 传入内部 QueryCommand 的调用方元数据副本 |

`QueryPolicy` 是 `StrEnum`，公开值固定为 `precise` / `balanced`，不暴露内部稳定 ID（如 HIGH_RECALL/LOW_COST）。当前检索策略不依赖 Rerank；后续对外开放 Rerank 能力后，所选 policy 需要 Rerank 而未注入时，提交阶段将直接报错，不静默退化到另一策略。

### 5.5 输出

```python
@dataclass(frozen=True, slots=True)
class SdkQueryResult:
    output: str
    task_id: str
    question: str
    answer: str
    status: str
    confidence: str
    caveats: tuple[str, ...]
    candidates: tuple[SdkCandidate, ...]
    citations: tuple[Citation, ...]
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
| caveats | 答案告诫 | 空 tuple |
| candidates | 全量 EvidenceLedger | 全量 EvidenceLedger |
| citations | `Citation` 对象，通过 evidence_id 引用 candidate | 空 tuple |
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
| metadata | Mapping[str, Any] | 未投影到固定字段的附加证据元数据 |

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

    def logs(self, after_sequence: int = 0) -> tuple[TaskLog, ...]: ...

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
| `cancel(reason=...)` | `-> bool` | **协作式**取消。被接受返回 `True`；终态、已在 cancelling 或已进入 commit 区段时返回 `False`。提交后仍需等待最终状态。 | 运营中止长任务、用户主动取消。 |
| `result(timeout=...)` | `-> T` | **同步阻塞**至任务终态。`completed` 返回业务结果 `T`；`failed` **原样重新抛出任务异常**（不返回失败 DTO）；`cancelled` 抛 `TaskCancelledError`；`timeout` 到期抛 `TimeoutError`。 | 同步集成、脚本、CLI——`submit_build` 后直接 `task.result()` 拿成功结果，失败靠捕获异常。 |
| `aresult(timeout=...)` | `async -> T` | `result()` 的**异步对应物**，需 `await`。语义与 `result()` 一致（成功返回 `T`，失败重抛，取消抛 `TaskCancelledError`，超时抛 `TimeoutError`）。 | asyncio 上下文——配合 `astream_events` 做异步监听后取终态。 |
| `exception(timeout=...)` | `-> BaseException \| None` | 阻塞至终态后**不重抛**地查看终态异常：`failed` 返回任务异常，`cancelled` 返回 `TaskCancelledError`，`completed` 返回 `None`。用于想观察失败原因但不中断当前控制流的场景。 | 排障、记录终态异常而不触发异常传播。 |
| `events(after_sequence=0)` | `-> Iterator[TaskEvent]` | 同步迭代，从 `after_sequence` 之后持续到任务终态的事件流。`sequence` 严格递增，可作去重与断点游标。 | 同步消费阶段/进度/日志/消息，做结构化记录或断点续传。 |
| `astream_events(after_sequence=0)` | `async -> AsyncIterator[TaskEvent]` | `events()` 的**异步对应物**，`async for` 消费。 | asyncio 上下文异步监听——与 `aresult` 配套。 |
| `logs(after_sequence=0)` | `-> tuple[TaskLog, ...]` | 返回调用时已经产生的结构化日志快照，不持续阻塞。用 `after_sequence` 获取增量。 | 结构化运行日志消费、审计。 |
| `retry()` | `-> TaskHandle[T]` | **仅对 `failed` 任务调用**，创建新任务和新 `task_id`，并设置 `retry_of`。原任务状态、异常和事件保持不变。对非 `failed` 任务调用抛错。 | 失败任务重试。 |

`TaskLog` 字段为 `sequence`、`level`、`message`、`fields`、`timestamp`。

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
- cancel 是协作式请求；终态、已在 cancelling 或进入 commit 区段后返回 False。请求被接受后任务先转 `cancelling`，待 runtime 在阶段边界及模型/存储调用前后确认后才转 `cancelled`。
- 取消是协作式的，runtime 在阶段边界及模型/存储调用前后检查。
- 当前公共模型 Protocol 没有 request-abort hook；已发出的外部请求通常需要等待返回或超时。
- `retry()` 仅对 `failed` 任务创建新任务（复制原始不可变输入与配置快照，设置 `retry_of`）；对非 `failed` 任务调用抛错。原任务及其事件保持不可变。
- `result()`/`aresult()`：`completed` 返回业务结果；`failed` 重抛任务异常；`cancelled` 抛 `TaskCancelledError`；等待超时抛 `TimeoutError`。`exception()` 用于不重抛地查看终态异常（`failed` 返回异常、`cancelled` 返回 `TaskCancelledError`、`completed` 返回 `None`）。
- `logs()` 返回调用时已有的 `tuple[TaskLog, ...]` 快照，不持续阻塞。
- events 是从 after_sequence 之后持续到任务终态的同步事件流；astream_events 提供等价异步事件流。
- `progress` 返回 0 到 100 的整数进度快照，无需消费事件流即可读取；`queued` 时为 0，**只有 `completed` 必然为 100**，`failed`/`cancelled` 保留最后已知进度。普通控制台、REST 状态接口和 WebUI 轮询应优先使用该属性，需要阶段、消息、日志、断点游标或完整审计记录时再使用 events() / astream_events() 或 RunCallback。

### 6.2 TaskEvent

```python
@dataclass(frozen=True, slots=True)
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
    progress_percent: float | None
    message_code: str | None
    payload: Mapping[str, Any]
```

`TaskEvent` 是 `events()` / `astream_events()` 产出的事件信封，Build 与 Query 共用。各字段含义：

| 字段 | 类型 | 含义 |
|---|---|---|
| `sequence` | int | 单任务内**严格递增**的事件序号。是去重与断点游标的依据——`events(after_sequence=N)` / `astream_events(after_sequence=N)` 从 N 之后续消费；对象存储/日志实现应把它放进 key，避免同类事件覆盖。 |
| `task_id` | str | 产出本事件的任务 ID，与 `TaskHandle.task_id` 一致。跨任务消费事件流时用它区分来源。 |
| `task_kind` | str | 任务种类标识（如 build / query），用于区分事件来自建树还是问答。Build 与 Query 共用同一事件信封，靠本字段分流。 |
| `event_type` | str | 事件类型（当前主要为 `state`/`progress`/`log`）。`RunCallback.on_event(event_type, ...)` 与本字段同名同源。 |
| `stage` | str \| None | 当前 Build 阶段包括 `validating_source`/`resolving_duplicate`/`extracting_content`/`analyzing_structure`/`building_structure`/`generating_summary`/`validating_output`/`publishing_revision`；Query 进度阶段为 `trees_resolved`/`engine_completed`/`answer_ready`。调用方应容忍新增阶段。 |
| `state` | str \| None | state 事件携带的公开生命周期状态；非状态事件通常为 `None`。终态仍以 `TaskHandle.status()` 为准。 |
| `timestamp` | str | 事件发生时间戳（字符串形式，runtime 生成）。用于事件排序展示与耗时统计。 |
| `progress_current` | int \| None | 本事件的当前进度数（与 `progress_total` 配对，表示 `current/total`）。消费事件流时用它做阶段内进度展示。只想要整体快照、不需要阶段内细分时，直接读 `TaskHandle.progress` 即可，不必解析事件。 |
| `progress_total` | int \| None | 本事件所属阶段/步的总进度数。`progress_current/progress_total` 给出阶段内比例。无进度语义的事件两者皆为 `None`。 |
| `progress_percent` | float \| None | 事件产生时的整体进度百分比。无进度语义时为 `None`。 |
| `message_code` | str \| None | Runtime 映射出的消息标识或文本；当前不作为跨版本稳定错误码承诺。 |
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

DbClient 使用四个稳定逻辑数据集。这些名称不是物理表或索引；表、schema、alias、RLS、分片和向量参数由调用方实现决定。

| 数据集 | 常量 | 用途 | 问答主路径是否读 |
|---|---|---|---|
| `document_trees` | `DOCUMENT_TREES_INDEX` | current pointer + 不可变 Revision Tree | **是** |
| `document_pages` | `DOCUMENT_PAGES_INDEX` | PDF 不可变物理页文本证据 | **是**（PDF `read_pages`） |
| `document_sections` | `DOCUMENT_SECTIONS_INDEX` | 文档树节点行（结构/元数据 + 节点正文，供检索工具/展示） | 否 |
| `section_chunks` | `SECTION_CHUNKS_INDEX` | 检索分块（含 embedding，供检索工具） | 否 |

`document_trees` 使用 `current:{document_id}` 指针定位 `revision:{document_revision_id}`。PDF Query 锁定 Revision 后从 `document_pages` 读取物证，不重新打开原始 PDF。

页、章节和分块记录都携带 `document_id`、`document_revision_id`、`tree_id`；页记录还包含 `physical_page`、`text`、`text_sha256`，chunk 向量包含 `embedding`、`dimensions`、`embedding_model`。

<details>
<summary>历史 ES mapping 草案（仅供迁移参考，不属于当前 SDK 标准记录）</summary>

> 下列 7.1/7.2 mapping 来自旧版三数据集设计，字段和物理 ES 配置不构成当前冻结契约；新接入请以 DbClient 收到的标准 body/query/action 为准。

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

</details>

### 7.3 写入语义：单次原子发布

一个 Build 只调用一次 `DbClient.bulk(actions)`。action stream 依次清理同一 Revision 的 page/section/chunk、写入不可变 Revision Tree 和投影记录，最后更新 current pointer。DbClient 必须全量提交或整体回滚；成功 receipt 至少包含 `acknowledged=True`、`errors=False`、`affected`，含向量时还要报告准确的 `published_vector_count` 与 `vector_searchable=True`。旧 Revision 不会按 `document_id` 自动删除。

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
- 结构化输出错误：由具体 Build/Query 阶段按自身校验和修复策略处理；公共 SDK 不冻结统一的“两次修复”或 `structured_output_invalid` 错误码。
- 取消：任务经 `cancelling` 进入 `cancelled`，不进入普通失败重试路径；`result()` / `aresult()` 抛 `TaskCancelledError`，`exception()` 返回 `TaskCancelledError`。
- 等待超时：`result()` / `aresult()` / `exception()` 在 `timeout` 到期时抛 `TimeoutError`。
- 重试：`retry()` 仅对 `failed` 任务可用，创建新任务（新 `task_id`，`retry_of` 指向原任务）；不支持 pause/resume。
- 发布失败：不得返回成功；DbClient 必须将四数据集和 current pointer 的单次 `bulk()` 全量提交或整体回滚。
- 回调失败：不允许破坏业务结果；RunCallback 是 best-effort 观察接口，重要审计数据应由调用方自行可靠落库。

### 8.2 异常类型与信息脱敏

`TaskHandle.result()` / `aresult()` 主要重新抛出任务保存的原始异常；部分 Query 引擎失败会在边界包装为 `RuntimeError` 并保留 cause。当前公共 SDK 不承诺所有异常都带统一稳定 `.code`。约束异常消息与 `TaskEvent.payload`：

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

不能。SDK Build 固定 `build_vectors=True`：必须生成向量并通过一次 `DbClient.bulk()` 原子发布四个逻辑数据集。`embedding_client`、`db_client`、`fs_client` 均为必需依赖；向量数量或可检索性未被 receipt 证明时不会返回成功。

**Q4：任务支持暂停后继续吗？**

不支持。只支持提交、运行、取消、失败和创建新任务重试。

**Q5：失败重试是否复用 task_id？**

不复用。重试创建新任务，retry_of 指向原任务；原任务的状态、异常和事件保持不变。

**Q6：TaskHandle.cancel 与 task.progress 有什么区别？**

`task.progress` 是只读的当前进度快照（0 到 100 的整数），供控制台、REST 状态接口和 WebUI 轮询使用；`TaskHandle.cancel()` 是协作式取消控制，提交取消请求后仍需继续调用 `result()` / `aresult()` 或消费事件流以确认最终状态。两者面向不同场景，互不替代。

**Q7：能否立即终止已经发出的 LLM/VLM HTTP 请求？**

当前公共 `ChatClient` / `EmbeddingClient` 没有 request-abort hook。runtime 会在阶段边界和外部调用前后检查取消；已经发出的请求通常需要等待返回或超时。

**Q8：为什么不再要求 OpenAI-compatible client？**

OpenAI 形状是某类 transport 协议，不应成为 KnowEdge SDK 的隐性 ABI。SDK 使用稳定的 Chat/Embedding 领域端口；OpenAI-compatible、DashScope 或其他模型访问实现均通过适配器接入。

**Q9：数据库接口限定哪种后端？**

不限定，也没有默认后端。`DbClient` 的五个方法名和签名稳定，但 query、action、search envelope 与 `BulkReceipt` 都是数据库中立协议。调用方可映射到 ES/OpenSearch、关系数据库、每租户 schema/table、alias 或 RLS；四个逻辑数据集见[七、DB 存储结构](#七db-存储结构)。

**Q10：取消时由谁清理半成品？**

Build 在发布前使用 CacheClient 暂存投影；发布时只调用一次 `DbClient.bulk()`。DbClient 必须全量提交或整体回滚，Runtime 随后清理任务暂存数据，不要求调用方从 callback 解析事件手工清理。

**Q11：document_ids=None 时答哪些文档？**

SDK 从当前 tenant-bound DbClient 的可见范围查询 `record_type=current` 且 answer-ready 的文档，最多 500 个并保持稳定顺序。SDK 不接收或解释 `scope`。

**Q12：ANSWER 与 CANDIDATE 如何区分？**

两档返回同一个 SdkQueryResult。看 result.output 或 result.status；CANDIDATE 档 answer 为空串且 citations 为空 tuple。

**Q13：如何获取“答案真正引用的候选”？**

用 result.citations 中的 evidence_id 过滤 result.candidates。

**Q14：回调是否是任务状态真源？**

不是。TaskHandle/runtime 状态机是真源；回调只是观察器。回调失败不能改变业务任务终态。

**Q15：四个逻辑数据集的写入粒度是否完全冻结？**

本文件冻结四个逻辑数据集和单次原子发布语义。DbClient 可以自行决定物理批量、表/index、字段映射和租户隔离，但必须恢复标准记录与 search envelope，并保证 `bulk()` 全有或全无。

**Q16：扫描件 PDF 建树的视觉能力如何注入？**

扫描件的**页面版面识别**走 `ClientConfig.vlm_client`（`VlmPageRecognizer` 协议，见 3.3），连接用户部署的 Omni 模型并返回带坐标的 block 列表；TOC 视觉抽取与 agentic 问答视觉是普通多模态 chat，通过 `ClientConfig.chat_client` 的 `image_inputs` 与 `request_kind` 承载。两者输出形状和职责不同，不共用实例，也不存在独立的 vision ChatClient 注入点。下游适配器实现示例见[十、VLM 访问下游适配器示例](#十vlm-访问下游适配器示例)。

**Q17：结构化输出校验失败后重试多少次？**

公共 SDK 不冻结统一重试次数或统一 `structured_output_invalid` 错误码。具体阶段按自身校验策略处理，最终失败通过 TaskHandle 异常语义暴露。

**Q18：单次 bulk 是否要求跨数据集原子性？**

要求等价的全有或全无语义。Runtime 对一个 Build 只调用一次 `DbClient.bulk()`；实现可以使用数据库事务、generation table/index 加原子指针或 alias swap，但不能返回部分成功 receipt。

**Q19：SDK 集成方现在是否需要实现 TaskExecutor？**

不需要，而且当前 `ClientConfig` 没有 `task_executor` 字段。SDK 使用自己的进程内 TaskRuntime。

**Q20：Build 与 Query 失败为什么不通过结果 DTO 暴露错误对象？**

失败/取消不产生 `BuildResult`/`SdkQueryResult`。`TaskHandle.result()` / `aresult()` 主要重新抛出保存的任务异常；部分 Query 引擎失败会包装为带 cause 的 `RuntimeError`。`TaskHandle.exception()` 可不重抛地查看终态异常。

**Q21：Provider 调用失败时 result() 是否抛异常？**

是。任务创建后的执行期失败（Provider 调用、解析、结构校验、发布等）不返回失败 DTO，`TaskHandle.result()` / `aresult()` 原样重新抛出任务异常；取消抛 `TaskCancelledError`；等待超时抛 `TimeoutError`。只有提交前错误由 SDK 方法直接抛异常，不创建任务。

**Q22：什么任务可以显式重试？**

只有 `failed` 任务可调用 `TaskHandle.retry()`，创建新任务（新 `task_id`，`retry_of` 指向原任务）；对非 `failed` 任务调用抛错。runtime 不会自动重试，是否重试完全由调用方决定。

---

## 十、VLM 访问下游适配器示例

本章区分两类形状不同的模型调用：Omni 扫描件页面版面识别走 `ClientConfig.vlm_client`（`VlmPageRecognizer`，整页→block 列表）；TOC 视觉抽取与 agentic 问答视觉属于普通多模态 chat，仍走唯一的 `ClientConfig.chat_client`（image + prompt→文本）。下游实现各自的适配器，不再以凭据三件套注入。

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

### 10.2 TOC 视觉抽取（`ApplicationChatAdapter` 内部路由，文本级）

TOC 视觉抽取是一次多模态 chat：输入 `image + prompt`，输出文本，与 `ChatClient.complete` 的 `ChatRequest`/`ChatResponse` 1:1 同构。SDK 通过 `image_inputs` 和 `request_kind="vision_extraction"` 表达职责；下游可在同一个 `ApplicationChatAdapter` 内把这类请求路由到独立的多模态模型或 endpoint，不新增第二个 ClientConfig 注入点。

```python
class ApplicationChatAdapter:
    """Adapt text and multimodal model routes to one KnowEdge ChatClient."""

    def __init__(self, text_gateway, multimodal_gateway):
        self._text_gateway = text_gateway
        self._multimodal_gateway = multimodal_gateway

    def complete(self, request: ChatRequest) -> ChatResponse:
        gateway = (
            self._multimodal_gateway
            if request.request_kind == "vision_extraction"
            else self._text_gateway
        )
        response = gateway.complete(
            messages=request.messages,
            image_inputs=request.image_inputs,
            tools=request.tools,
            tool_choice=request.tool_choice,
            response_format=request.response_format,
            max_output_tokens=request.max_output_tokens,
            request_kind=request.request_kind,
            request_id=request.request_id,
        )
        return convert_chat_response(response)
```

### 10.3 注入

`ApplicationChatAdapter` 作为唯一的 `chat_client`，可在内部一对多路由文本与多模态模型；`ApplicationVlmRecognizer` 单独作为 `vlm_client`，只承担 Omni 扫描件页面版面识别。下游适配器自持凭据。

```python
client = KnowEdgeClient(ClientConfig(
    chat_client=ApplicationChatAdapter(text_gateway, multimodal_gateway),
    embedding_client=injected_embedding_client,
    db_client=injected_db_client,
    fs_client=injected_file_system,                    # 持久对象存储（OBS/S3/本地）
    vlm_client=ApplicationVlmRecognizer(...),          # Omni 页面版面识别（block 级）
    cache_client=None,                                 # 不传则用内置 MemoryCache
))
```

下游不再以 `api_key` / `base_url` / `model` 凭据三件套注入——凭据由各 adapter 自身持有。

---

## 附录 A：图片落地与读取

> 建树过程中的图片（PyMuPDF 自生图、VLM 裁剪图）是终端产物，落地与读取通过注入的存储契约完成，**不再由 `image_storage`/`cache_dir` 的 scheme 字符串决定**（这些字段已从 `ClientConfig` 移除）。持久图片走 `FsClient`（`write_bytes` 落 `FileRef`，`read_bytes` 读回），任务期临时图片走 `CacheClient`（`put` 落 `CacheRef`，`get` 读回，消费完即释放）。具体实现细节属 KnowEdge 内部，非对外契约。
