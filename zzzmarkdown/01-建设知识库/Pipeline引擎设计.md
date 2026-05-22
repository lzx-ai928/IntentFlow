# Pipeline 引擎设计

## 做了什么（一句话）

文档入库采用配置化的 Pipeline 引擎，6 个节点通过 nextNodeId 形成单链表，由引擎驱动链式执行，节点间通过共享 Context 传递数据。

## 怎么做的（流程）

### 整体入库流程

```
用户上传文档 → 引擎从数据库读取流水线配置 → 链式执行 6 个节点 → 向量入库
```

### 6 个节点职责

| 节点 | 职责 | 写入 Context 的字段 |
|------|------|---|
| Fetcher | 获取原始字节（本地/URL/OSS），策略模式路由，幂等跳过 | rawBytes, mimeType |
| Parser | Tika 解析多格式文档为纯文本 | rawText, document |
| Enhancer | 文档级 LLM 增强：格式整理、关键词提取、问题生成、元数据提取 | enhancedText, keywords, questions, metadata |
| Chunker | 文本分块，支持固定大小 / 语义感知两种策略 | chunks (List\<VectorChunk\>) |
| Enricher | 分块级 LLM 增强：对每个 chunk 提取关键词、生成摘要，并下发文档级 metadata | chunk.metadata |
| Indexer | 向量化 + 写入向量库 | 写入 Milvus/PG |

### 引擎编排机制

1. 用户在管理后台配置流水线（选节点、排顺序、填参数），存入数据库
2. 执行时从数据库读出 `PipelineDefinition`，包含 `List<NodeConfig>`
3. 找到入度为 0 的起始节点（没被任何 nextNodeId 引用的节点）
4. 沿 nextNodeId 逐个执行，每个节点从共享的 `IngestionContext` 读输入、写输出
5. 节点可配置执行条件（ConditionEvaluator），不满足则跳过
6. 节点失败则流水线中断，记录错误日志

### 核心类

| 类 | 职责 |
|---|---|
| `IngestionEngine` | 引擎，负责编排执行 |
| `IngestionContext` | 共享上下文，黑板模式，节点间数据传递 |
| `PipelineDefinition` | 流水线定义（id + name + List\<NodeConfig\>） |
| `NodeConfig` | 单个节点配置（nodeId, nodeType, settings, condition, nextNodeId） |
| `IngestionNode` | 节点接口（getNodeType + execute） |
| `ConditionEvaluator` | 条件评估器（SpEL / all / any / 字段比较） |

### 关键源码

```java
// IngestionNode 节点接口
public interface IngestionNode {
    String getNodeType();
    NodeResult execute(IngestionContext context, NodeConfig config);
}

// IngestionEngine 自动发现所有节点，按 nodeType 建 Map
this.nodeMap = nodes.stream()
        .collect(Collectors.toMap(IngestionNode::getNodeType, n -> n));

// 引擎执行核心逻辑：找起始节点，沿 nextNodeId 链式执行
NodeConfig current = findStartNode(definition.getNodes());
while (current != null) {
    IngestionNode node = nodeMap.get(current.getNodeType());
    if (shouldSkip(current, context)) { // 条件跳过
        current = findNext(current.getNextNodeId(), definition.getNodes());
        continue;
    }
    NodeResult result = node.execute(context, current);
    if (!result.isSuccess()) break;  // 失败中断
    current = findNext(current.getNextNodeId(), definition.getNodes());
}

// ChunkerNode — 节点实现示例
@Component
public class ChunkerNode implements IngestionNode {
    public String getNodeType() {
        return IngestionNodeType.CHUNKER.getValue();
    }
    public NodeResult execute(IngestionContext context, NodeConfig config) {
        // 从 context 读输入 → 处理 → 写回 context
        String text = context.getEnhancedText() != null ? context.getEnhancedText() : context.getRawText();
        List<VectorChunk> chunks = chunker.chunk(text, chunkConfig);
        context.setChunks(chunks);
        return NodeResult.ok("已分块 " + chunks.size() + " 段");
    }
}
```

## 为什么这么做（设计动机）

### 为什么用 Pipeline 而不是硬编码？

- **可配置**：同一套引擎代码，不同的流水线配置跑出不同流程，不用改代码重新部署
- **可扩展**：新增节点只需实现 `IngestionNode` 接口 + `@Component`，引擎自动发现
- **可观测**：每个节点独立记录耗时和状态，出问题一眼定位到哪个环节
- **可复用**：条件跳过让同一套 pipeline 适配不同场景（比如纯文本跳过增强）

### 为什么分两层增强？

- 时机不同：Enhancer 在分块前（能看到完整文档），Enricher 在分块后（针对每个片段）
- 粒度不同：文档级做全局信息提取，分块级做局部精细处理
- 合并的问题：分块后丢失全局上下文，分块前无法针对单个 chunk 做处理

### 节点自动发现机制

```java
// Spring 注入所有 IngestionNode 实现类，按 nodeType 建立映射
this.nodeMap = nodes.stream()
        .collect(Collectors.toMap(IngestionNode::getNodeType, n -> n));
```

新增节点不需要改引擎代码，体现开闭原则。

## 还能怎么做（替代方案 & 改进方向）

| 当前设计 | 替代方案 / 改进 |
|---|---|
| 串行执行 | 多个 chunk 的 Enricher 可以并行执行，提升吞吐 |
| 失败直接中断 | 可以加重试机制（指数退避） |
| 没有断点续传 | 大文档处理到一半失败，目前要从头来 |
| 单链表结构 | 可以演进为 DAG（有向无环图），支持分支和并行 |
| Context 黑板模式 | 优点是简单灵活，缺点是节点间隐式依赖（不看代码不知道谁写了什么字段） |

## 面试 3 分钟口述版

> 文档入库我们采用了 Pipeline 引擎设计。整体是 6 个节点通过 nextNodeId 形成单链表，配置存在数据库，运行时动态加载。
>
> 执行时引擎找到入度为 0 的起始节点，沿链路逐个执行。节点间通过共享的 IngestionContext 传递数据，每个节点从 context 读输入、处理后把结果写回 context，类似黑板模式。
>
> 6 个节点分别是：Fetcher 获取文件字节，Parser 解析为文本，Enhancer 做文档级 LLM 增强（格式整理、关键词提取、问题生成），Chunker 做文本分块，Enricher 对每个分块做局部增强（摘要、关键词），最后 Indexer 向量化写入向量库。
>
> 扩展性方面，新增节点只需实现接口加 @Component，引擎通过 Spring 自动发现，不需要改引擎代码。节点还支持配置执行条件，不满足可以跳过，让同一套 pipeline 适配不同场景。
>
> 两层增强是一个设计亮点：分块前做全局增强能看到完整文档上下文，分块后做局部增强能针对每个片段精细处理，两者互补提升检索质量。
