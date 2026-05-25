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