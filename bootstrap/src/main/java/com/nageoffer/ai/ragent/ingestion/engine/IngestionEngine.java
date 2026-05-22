/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nageoffer.ai.ragent.ingestion.engine;

import cn.hutool.core.util.StrUtil;
import com.nageoffer.ai.ragent.framework.exception.ClientException;
import com.nageoffer.ai.ragent.ingestion.domain.context.IngestionContext;
import com.nageoffer.ai.ragent.ingestion.domain.context.NodeLog;
import com.nageoffer.ai.ragent.ingestion.domain.enums.IngestionStatus;
import com.nageoffer.ai.ragent.ingestion.domain.pipeline.NodeConfig;
import com.nageoffer.ai.ragent.ingestion.domain.pipeline.PipelineDefinition;
import com.nageoffer.ai.ragent.ingestion.domain.result.NodeResult;
import com.nageoffer.ai.ragent.ingestion.node.IngestionNode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.*;
import java.util.stream.Collectors;

/**
 * 流水线执行引擎 - 基于节点连线的链式执行
 *
 * 核心职责：接收一个 PipelineDefinition（流水线配置）和 IngestionContext（共享上下文），
 * 按照节点的 nextNodeId 链式关系，依次执行每个节点。
 *
 * 设计要点：
 * 1. 节点自动发现：通过 Spring 注入所有 IngestionNode 实现类，按 nodeType 建立映射
 *    → 新增节点只需实现接口 + @Component，引擎自动识别，无需修改引擎代码
 * 2. 配置驱动执行：节点的执行顺序由 NodeConfig.nextNodeId 决定，形成单链表结构
 * 3. 容错机制：环检测（执行前）、失败中断（执行中）、执行上限保护
 * 4. 可观测性：每个节点执行后记录 NodeLog（耗时、状态、输出）
 */
@Slf4j
@Component
public class IngestionEngine {

    /**
     * 节点类型 → 节点实例的映射
     * key: nodeType（如 "fetcher"、"parser"、"enhancer" 等）
     * value: 对应的 IngestionNode 实现类实例
     * 由 Spring 自动注入所有 IngestionNode 实现，构造时建立映射
     */
    private final Map<String, IngestionNode> nodeMap;

    /**
     * 条件评估器：判断节点是否需要跳过执行
     * 支持 SpEL 表达式、all/any/not 组合逻辑、字段比较（eq/ne/gt/lt/in/contains/regex 等）
     */
    private final ConditionEvaluator conditionEvaluator;

    /**
     * 节点输出提取器：执行完节点后，从 context 中提取该节点的输出信息用于日志记录
     */
    private final NodeOutputExtractor outputExtractor;

    /**
     * 构造函数 - Spring 会自动注入所有 IngestionNode 实现类
     * 这里用 Collectors.toMap 按 nodeType 建立映射，实现"节点自动发现"
     * 好处：新增节点不需要改这里，只要实现 IngestionNode 接口并加 @Component 即可
     */
    public IngestionEngine(
            List<IngestionNode> nodes,
            ConditionEvaluator conditionEvaluator,
            NodeOutputExtractor outputExtractor) {
        this.nodeMap = nodes.stream()
                .collect(Collectors.toMap(IngestionNode::getNodeType, n -> n));
        this.conditionEvaluator = conditionEvaluator;
        this.outputExtractor = outputExtractor;
    }

    /**
     * 执行流水线 - 引擎的核心入口方法
     *
     * 执行流程：
     * 1. 初始化日志列表，设置状态为 RUNNING
     * 2. 将 List<NodeConfig> 转为 Map<nodeId, NodeConfig>，方便按 ID 查找
     * 3. validatePipeline() - 环检测，防止配置错误导致死循环
     * 4. findStartNode() - 找到入度为 0 的节点作为起始节点
     * 5. executeChain() - 从起始节点沿 nextNodeId 链式执行
     * 6. 全部执行完毕后，状态从 RUNNING 变为 COMPLETED
     *
     * @param pipeline 流水线定义（包含节点配置列表）
     * @param context  共享上下文（节点间通过它传递数据）
     * @return 执行完毕的上下文（包含最终结果、日志、状态）
     */
    public IngestionContext execute(PipelineDefinition pipeline, IngestionContext context) {
        if (context.getLogs() == null) {
            context.setLogs(new ArrayList<>());
        }
        context.setStatus(IngestionStatus.RUNNING);

        // Step 1: 构建 nodeId → NodeConfig 的映射，方便后续按 ID 快速查找节点配置
        Map<String, NodeConfig> nodeConfigMap = buildNodeConfigMap(pipeline.getNodes());

        // Step 2: 环检测 - 遍历所有节点链路，发现环则抛异常，防止死循环
        validatePipeline(nodeConfigMap);

        // Step 3: 找起始节点 - 没有被任何节点的 nextNodeId 引用的节点，即入度为 0
        String startNodeId = findStartNode(nodeConfigMap);
        if (StrUtil.isBlank(startNodeId)) {
            throw new ClientException("流水线未找到起始节点");
        }

        log.info("流水线从节点开始执行: {}", startNodeId);

        // Step 4: 从起始节点开始，沿 nextNodeId 链式执行每个节点
        executeChain(startNodeId, nodeConfigMap, context);

        // 如果没有中途失败，标记为完成
        if (context.getStatus() == IngestionStatus.RUNNING) {
            context.setStatus(IngestionStatus.COMPLETED);
        }
        return context;
    }

    /**
     * 构建节点配置映射：List<NodeConfig> → Map<nodeId, NodeConfig>
     * 方便后续通过 nodeId 快速定位节点配置
     */
    private Map<String, NodeConfig> buildNodeConfigMap(List<NodeConfig> nodes) {
        if (nodes == null) {
            return Collections.emptyMap();
        }
        return nodes.stream()
                .collect(Collectors.toMap(NodeConfig::getNodeId, n -> n));
    }

    /**
     * 环检测 - 防止流水线配置出现循环引用导致死循环
     *
     * 算法：对每个未访问的节点，沿 nextNodeId 向前走，用 path 集合记录当前路径。
     * 如果走到一个已经在 path 中的节点，说明存在环，抛异常。
     * 同时验证 nextNodeId 指向的节点确实存在于配置中。
     *
     * 时间复杂度：O(n)，每个节点最多被访问一次（visited 集合去重）
     */
    private void validatePipeline(Map<String, NodeConfig> nodeConfigMap) {
        Set<String> visited = new HashSet<>();

        for (String nodeId : nodeConfigMap.keySet()) {
            if (visited.contains(nodeId)) {
                continue;
            }

            // path 记录当前这条链路上经过的节点，用于检测环
            Set<String> path = new HashSet<>();
            String current = nodeId;

            while (current != null) {
                // 如果当前节点已经在本次路径中出现过，说明有环
                if (path.contains(current)) {
                    throw new ClientException("流水线存在环: " + current);
                }

                path.add(current);
                visited.add(current);

                NodeConfig config = nodeConfigMap.get(current);
                if (config == null) {
                    break;
                }

                String nextId = config.getNextNodeId();
                if (StringUtils.hasText(nextId)) {
                    // 验证 nextNodeId 指向的节点确实存在
                    if (!nodeConfigMap.containsKey(nextId)) {
                        throw new ClientException("找不到下一个节点: " + nextId + "，被节点 " + current + " 引用");
                    }
                    current = nextId;
                } else {
                    break;
                }
            }
        }
    }

    /**
     * 找到起始节点 - 入度为 0 的节点
     *
     * 原理：收集所有被 nextNodeId 引用的节点 ID（即有入边的节点），
     * 然后找到不在这个集合中的节点，就是没有前驱的起始节点。
     *
     * 例如：A→B→C→D，B/C/D 都被引用了，只有 A 没被引用，所以 A 是起始节点
     */
    private String findStartNode(Map<String, NodeConfig> nodeConfigMap) {
        // 收集所有被引用的节点（即作为某个节点的 nextNodeId 出现的）
        Set<String> referencedNodes = nodeConfigMap.values().stream()
                .map(NodeConfig::getNextNodeId)
                .filter(StringUtils::hasText)
                .collect(Collectors.toSet());

        // 找到没有被引用的节点 = 起始节点
        return nodeConfigMap.keySet().stream()
                .filter(nodeId -> !referencedNodes.contains(nodeId))
                .findFirst()
                .orElse(null);
    }

    /**
     * 链式执行节点 - 从起始节点开始，沿 nextNodeId 逐个执行
     *
     * 执行逻辑：
     * 1. while 循环沿 nextNodeId 链路前进
     * 2. 每个节点执行前先做条件检查（可能跳过）
     * 3. 执行节点，记录结果
     * 4. 如果失败 → 设置 FAILED 状态，break 中断整条链路
     * 5. 如果节点返回 shouldContinue=false → 正常停止（不算失败）
     * 6. 否则移动到 nextNodeId 继续
     *
     * 防护：executedCount > maxNodes 防止意外死循环（理论上环检测已排除，这是双重保险）
     */
    private void executeChain(
            String nodeId,
            Map<String, NodeConfig> nodeConfigMap,
            IngestionContext context) {

        String currentNodeId = nodeId;
        int executedCount = 0;
        final int maxNodes = nodeConfigMap.size();

        while (currentNodeId != null) {
            // 双重保险：防止执行节点数超过配置的节点总数（理论上不会触发）
            if (executedCount++ > maxNodes) {
                throw new ClientException("执行节点数超过上限，可能存在死循环");
            }

            NodeConfig config = nodeConfigMap.get(currentNodeId);
            if (config == null) {
                log.warn("未找到节点配置: {}", currentNodeId);
                break;
            }

            log.info("开始执行节点: {}", currentNodeId);
            NodeResult result = executeNode(context, config);

            // 失败中断：任何节点失败，整条流水线停止，状态设为 FAILED
            if (!result.isSuccess()) {
                context.setStatus(IngestionStatus.FAILED);
                context.setError(result.getError());
                log.error("节点 {} 执行失败: {}", currentNodeId, result.getMessage());

                break;
            }

            // 节点主动停止：比如某些场景下节点判断不需要继续（非失败）
            if (!result.isShouldContinue()) {
                log.info("流水线在节点 {} 停止", currentNodeId);
                break;
            }

            // 移动到下一个节点（如果 nextNodeId 为空，循环自然结束）
            currentNodeId = config.getNextNodeId();
        }

        log.info("流水线执行完成，共执行 {} 个节点", executedCount);
    }

    /**
     * 执行单个节点
     *
     * 执行步骤：
     * 1. 根据 nodeType 从 nodeMap 中找到对应的节点实现
     * 2. 条件检查：如果配置了 condition，用 ConditionEvaluator 评估
     *    - 条件不满足 → 跳过该节点（记录日志，返回 skip 结果，继续下一个）
     * 3. 执行节点的 execute() 方法
     * 4. 记录 NodeLog（nodeId、nodeType、耗时、成功/失败、输出）
     * 5. 异常兜底：即使节点抛出未捕获异常，也能记录日志并返回失败结果
     */
    private NodeResult executeNode(IngestionContext context, NodeConfig nodeConfig) {
        String nodeType = nodeConfig.getNodeType();
        String nodeId = nodeConfig.getNodeId();

        // 根据 nodeType 找到对应的节点实现类
        IngestionNode node = nodeMap.get(nodeType);
        if (node == null) {
            return NodeResult.fail(new IllegalStateException("未找到节点类型: " + nodeType));
        }

        // 条件检查：如果配置了 condition 且条件不满足，跳过该节点
        if (nodeConfig.getCondition() != null && !nodeConfig.getCondition().isNull()) {
            if (!conditionEvaluator.evaluate(context, nodeConfig.getCondition())) {
                NodeResult skip = NodeResult.skip("条件未满足");
                context.getLogs().add(NodeLog.builder()
                        .nodeId(nodeId)
                        .nodeType(nodeType)
                        .message(skip.getMessage())
                        .durationMs(0)
                        .success(true)
                        .output(outputExtractor.extract(context, nodeConfig))
                        .build());
                return skip;
            }
        }

        // 执行节点，记录耗时
        long start = System.currentTimeMillis();
        try {
            NodeResult result = node.execute(context, nodeConfig);
            long duration = System.currentTimeMillis() - start;

            // 记录执行日志：成功或业务失败都记录
            context.getLogs().add(NodeLog.builder()
                    .nodeId(nodeId)
                    .nodeType(nodeType)
                    .message(result.getMessage())
                    .durationMs(duration)
                    .success(result.isSuccess())
                    .error(result.getError() == null ? null : result.getError().getMessage())
                    .output(outputExtractor.extract(context, nodeConfig))
                    .build());

            log.info("节点 {} 执行完成，耗时 {}ms: {}", nodeId, duration, result.getMessage());
            return result;
        } catch (Exception e) {
            // 异常兜底：节点抛出未捕获异常时，记录日志并返回失败
            long duration = System.currentTimeMillis() - start;
            context.getLogs().add(NodeLog.builder()
                    .nodeId(nodeId)
                    .nodeType(nodeType)
                    .message(e.getMessage())
                    .durationMs(duration)
                    .success(false)
                    .error(e.getMessage())
                    .output(outputExtractor.extract(context, nodeConfig))
                    .build());
            log.error("节点 {} 执行失败，耗时 {}ms", nodeId, duration, e);
            return NodeResult.fail(e);
        }
    }
}
