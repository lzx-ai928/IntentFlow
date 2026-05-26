整个编排的骨架
``` java
  public void execute(StreamChatContext ctx) {
      loadMemory(ctx);        // 1. 加载对话历史
      rewriteQuery(ctx);      // 2. Query 改写 + 拆分子问题
      resolveIntents(ctx);    // 3. 意图识别

      if (handleGuidance(ctx)) return;      // 4. 歧义 → 短路返回澄清
      if (handleSystemOnly(ctx)) return;    // 5. 纯系统意图 → 短路直接调 LLM
      RetrievalContext retrievalCtx = retrieve(ctx);  // 6. 多路检索
      if (handleEmptyRetrieval(ctx, retrievalCtx)) return;  // 6.5 检索为空 → 短路

      streamRagResponse(ctx, retrievalCtx);  // 7. Prompt 组装 + 流式生成
  }
```
 首先加载对话历史，然后对用户问题进行改写并拆分为子问题，接着对每个子问题做意图识别。如果意图置信度低、存在歧义，直接返回澄清问题引导用户明确意图；如果全部是纯系统意图（如闲聊），不走检索直接调 LLM 回复；否则进入多路检索，检索结果为空则直接返回提示，有结果则组装 Prompt 后流式调 LLM 生成回答。

### 面试回答

> 用户提问后进入一个 7 步 Pipeline：
> 第一步加载对话记忆，并行拉取长期摘要和最近 N 轮历史消息；第二步 Query 改写，先做术语归一化替换，再用 LLM 消除指代、补充上下文并拆分成子问题；第三步意图识别，对每个子问题用 LLM 对意图树的叶子节点打分，判断该去哪找答案。
>
> 接下来有三个短路点：如果意图有歧义就直接返回澄清问题让用户选；如果全是系统意图比如闲聊，不走检索直接调 LLM 回复；如果检索结果为空，直接告诉用户没找到相关信息。
>
> 没有短路的话，进入多通道检索，意图定向和全局向量并行搜索，结果合并后去重加 Rerank 精排取 topK；最后 Prompt 编排根据场景选模板，把证据和问题组装成消息列表，流式调 LLM 生成回答。