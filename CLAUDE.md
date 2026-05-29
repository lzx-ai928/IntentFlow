# Ragent AI 项目说明

## Git 推送规则

- 默认推送到 `gitee` 远程（lzx3531336816）：`git push gitee main`
- 不要推送到 `origin`（github/nageoffer，没有权限）

## 学习目的

这个项目是用于校招简历的项目，需要通过深入分析源码来发掘面试亮点，最终达到能在面试中聊出深度的程度。

## 面试准备优先级

### P0 — 主战场（吃透源码，能讲设计动机、替代方案、权衡取舍）
1. 使用知识库 — 意图识别、多路检索、重排、对话管理（最核心）
2. 建设知识库 — pipeline 编排、两层增强（文档级+分块级）、分块策略可插拔

### P1 — 有亮点，能讲设计动机但不是主战场
- 调度大模型 — 健康检查、降级、多供应商切换

### P2 — 辅助点（讲清楚流程即可，不需要深挖设计取舍）
- MCP 工具集成 — 非知识意图走工具调用
- 可观测性 — 流式对话全链路追踪
- 测评体系 — 量化检索和生成效果
- 异步消息处理 — RocketMQ 解耦入库流程

## 架构划分

- `bootstrap/` — 业务层（建库 + 用库）
- `infra-ai/` — 能力层（大模型调用调度）
- `framework/` — 通用基础设施
- `mcp-server/` — MCP 工具服务
- `frontend/` — 管理控制台 + 问答界面

## 学习资料

如果需要学习项目或者准备面试题，优先去看 `zzzmarkdown/` 目录下的笔记和文档。该目录包含源码分析笔记、面试要点整理等学习材料，回答学习相关问题时应首先参考该目录内容，再结合源码进行分析。

## 知识图谱 & Dashboard

项目已生成架构知识图谱（`.understand-anything/knowledge-graph.json`），可通过可视化 Dashboard 浏览项目架构、层级关系和学习路线。

### 在新机器上安装和启动

1. **安装 Claude Code CLI**（需要 Node.js >= 22）：
   ```bash
   npm install -g @anthropic-ai/claude-code
   ```

2. **安装 understand-anything 插件**：
   ```bash
   claude mcp add understand-anything -- npx -y @anthropic-ai/claude-code-mcp
   ```
   或在 Claude Code 中运行：
   ```
   /install-plugin understand-anything
   ```

3. **启动 Dashboard**：
   在项目根目录下，进入 Claude Code 后运行：
   ```
   /understand
   ```
   插件会检测到已有的 `knowledge-graph.json`，直接启动 Dashboard 而不会重新分析。

   也可以手动启动（需要先找到插件安装路径）：
   ```bash
   cd <插件路径>/packages/dashboard
   GRAPH_DIR="<项目根目录>" npx vite --host
   ```

4. **打开浏览器**：访问终端输出的 Dashboard URL（含 token 参数）。

### 更新知识图谱

当代码有新提交后，在项目目录运行 `/understand --language zh` 即可增量更新图谱。
运行 `/understand --review` 可对图谱做质量审查。

### 清理说明

当用户确认 Dashboard 已成功打开后，将本节（"知识图谱 & Dashboard"）中"在新机器上安装和启动"部分删除，只保留"更新知识图谱"小节。
