import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
    Alert,
    Breadcrumbs,
    Button,
    Card,
    Collapse,
    Elevation,
    Icon,
    Intent,
    TextArea,
    Tag,
    Divider
} from '@blueprintjs/core';
import { useNavigate } from 'react-router-dom';
import ReactMarkdown from 'react-markdown';
import remarkBreaks from 'remark-breaks';
import remarkGfm from 'remark-gfm';
import './DataLogic.css';
import { showAppToast } from '../utils/appToaster';
import { authFetch } from '../config/api';
import DataLogicGraph from '../components/DataLogicGraph';
import { buildOntologyGraphFromSteps as buildOntologyGraphFromStepsAdapter } from './dataLogicGraphAdapter';

const AGENT_API_URL = import.meta.env.VITE_AGENT_API_URL;
const STREAM_URL = `${AGENT_API_URL.replace(/\/+$/, '')}/api/v1/chat/stream_events`;
const HISTORY_URL = (threadId) => `${AGENT_API_URL.replace(/\/+$/, '')}/api/v1/chat/sessions/${encodeURIComponent(threadId)}`;

const STEP_COLORS = ['#5DAEFF', '#10B981', '#F59E0B', '#EF4444', '#8B5CF6', '#EC4899', '#14B8A6', '#F97316'];
const GRAPH_TOOLS = new Set(['hop_search', 'pattern_search', 'shortest_path', 'property_filter', 'get_element_info']);
const TOOL_DISPLAY_NAME_MAP = {
    get_object_types: '实体类型查询',
    get_entity_types: '实体类型查询',
    get_relation_types: '关系类型查询',
    get_nodes_schema: '节点结构查询',
    get_edges_schema: '关系结构查询',
    get_nodes_attr: '节点属性查询',
    get_edges_attr: '关系属性查询',
    list_logic: '业务逻辑查询',
    list_logic_titles: '业务逻辑查询',
    get_logic_scope: '逻辑范围查询',
    get_logic_content: '业务逻辑详情',
    hop_search: '邻域扩展查询',
    pattern_search: '图模式查询',
    shortest_path: '最短路径查询',
    property_filter: '属性筛选',
    get_element_info: '元素详情查询',
    count_search: '统计计数',
    aggregate_search: '聚合分析',
    sorted_search: '排序检索'
};

const CHAT_INPUT_MIN_HEIGHT = 40;
const CHAT_INPUT_MAX_HEIGHT = 220;

const MarkdownBubbleContent = ({ content }) => (
    <ReactMarkdown remarkPlugins={[remarkGfm, remarkBreaks]}>
        {String(content ?? '')}
    </ReactMarkdown>
);

const parseJsonSafe = (value) => {
    if (typeof value !== 'string') return null;
    const text = value.trim();
    if (!text) return null;
    try {
        return JSON.parse(text);
    } catch {
        return null;
    }
};

const isMeaningfulText = (value) => {
    const text = String(value ?? '').trim();
    if (!text) return false;
    const invalid = ['false', 'true', 'null', 'none', 'undefined', 'nan', 'n/a'];
    return !invalid.includes(text.toLowerCase());
};

const getToolDisplayName = (toolName, hideInternal = false) => {
    const raw = String(toolName || '').trim();
    if (!raw) return hideInternal ? '工具步骤' : '工具';
    const mapped = TOOL_DISPLAY_NAME_MAP[raw];
    if (mapped) return mapped;
    return hideInternal ? '工具步骤' : raw;
};

const getNodeProperties = (node) => {
    if (node?.properties && typeof node.properties === 'object' && !Array.isArray(node.properties)) {
        return node.properties;
    }
    return {};
};

const getNodeLabels = (node) => {
    if (Array.isArray(node?.labels)) return node.labels.filter(Boolean).map(String);
    if (isMeaningfulText(node?.entity_type_id)) return [String(node.entity_type_id)];
    return [];
};

const pickEntityDisplayName = (node) => {
    const properties = getNodeProperties(node);
    const labels = getNodeLabels(node);
    const candidates = [
        properties.entity_name,
        properties.name,
        properties.record_title,
        properties.title,
        properties.display_name,
        properties.entity_original_name,
        node?.display_name,
        node?.name,
        properties.record_key
    ];
    const selected = candidates.find(isMeaningfulText);
    if (selected) return String(selected).trim();
    if (labels.length > 0) return labels[0];
    return String(node?.id || '未命名实体');
};

const pickEntityPrimaryLabel = (node) => {
    const labels = getNodeLabels(node);
    const preferred = labels.find((label) => !String(label).startsWith('Workspace_'));
    if (preferred || labels[0]) return preferred || labels[0] || '';
    if (isMeaningfulText(node?.entity_type_id)) return String(node.entity_type_id);
    return '';
};

const buildOntologyGraphFromSteps = (steps, targetStepIndex = null) => buildOntologyGraphFromStepsAdapter(
    steps,
    targetStepIndex,
    {
        graphTools: GRAPH_TOOLS,
        stepColors: STEP_COLORS,
        getNodeProperties,
        getNodeLabels,
        pickEntityDisplayName,
        pickEntityPrimaryLabel,
        isMeaningfulText,
    }
);
const formatTraceTimestamp = (timestamp) => {
    if (!timestamp) return '-';
    const date = new Date(timestamp);
    if (Number.isNaN(date.getTime())) return timestamp;
    return date.toLocaleTimeString('zh-CN', { hour12: false });
};

const prettyJsonText = (value) => {
    if (value === null || value === undefined) return '';
    const text = typeof value === 'string' ? value : JSON.stringify(value, null, 2);
    const parsed = parseJsonSafe(text);
    if (!parsed) return String(text);
    return JSON.stringify(parsed, null, 2);
};

const normalizeToolOutputText = (value) => {
    if (value === null || value === undefined) return '无输出';
    if (typeof value !== 'string') return prettyJsonText(value);
    const level1 = parseJsonSafe(value);
    if (!level1 || typeof level1 !== 'object') return value;
    if (typeof level1.content === 'string') {
        const level2 = parseJsonSafe(level1.content);
        if (level2) return JSON.stringify(level2, null, 2);
    }
    return JSON.stringify(level1, null, 2);
};

const getToolNameFromCalls = (toolCalls = []) => {
    const rawNames = toolCalls
        .map((call) => String(call?.function?.name || '').trim())
        .filter(Boolean);
    return rawNames[0] || '';
};

const formatToolCallInputText = (toolCalls = [], hideInternalToolName = false) => {
    if (!Array.isArray(toolCalls) || toolCalls.length === 0) return '无参数';
    const blocks = toolCalls.map((call, index) => {
        const toolName = getToolDisplayName(call?.function?.name, hideInternalToolName);
        const argsRaw = call?.function?.arguments ?? '';
        const argsText = prettyJsonText(argsRaw || {});
        const title = toolCalls.length > 1 ? `调用 ${index + 1}` : '调用参数';
        return `${title}\n工具：${toolName}\n参数：${argsText || '{}'}`;
    });
    return blocks.join('\n\n');
};

const buildEntityHoverText = (entity) => {
    const lines = [String(entity?.name || entity?.id || '')];
    if (entity?.primaryLabel) lines.push(`标签: ${entity.primaryLabel}`);
    const properties = entity?.properties && typeof entity.properties === 'object' ? entity.properties : {};
    ['entity_name', 'record_title', 'entity_original_name', 'source_table', 'record_key', 'uuid', 'id'].forEach((key) => {
        if (!(key in properties)) return;
        const value = properties[key];
        if (!isMeaningfulText(value)) return;
        lines.push(`${key}: ${String(value)}`);
    });
    return lines.filter(Boolean).join('\n');
};

const buildRelationHoverText = (relation, sourceName, targetName) => {
    const lines = [`${sourceName || relation?.source} -> ${relation?.name || '关系'} -> ${targetName || relation?.target}`];
    lines.push(`关系类型: ${relation?.name || relation?.type || '-'}`);
    const properties = relation?.properties && typeof relation.properties === 'object' ? relation.properties : {};
    Object.keys(properties).slice(0, 6).forEach((key) => {
        const value = properties[key];
        if (!isMeaningfulText(value)) return;
        lines.push(`${key}: ${String(value)}`);
    });
    return lines.join('\n');
};

const DataLogic = () => {
    const navigate = useNavigate();

    const [chatMessages, setChatMessages] = useState([]);
    const [messageInput, setMessageInput] = useState('');
    const [chatSending, setChatSending] = useState(false);
    const [streamingStatus, setStreamingStatus] = useState(null);
    const [chatInputHeight, setChatInputHeight] = useState(CHAT_INPUT_MIN_HEIGHT);
    const [activeTraceStep, setActiveTraceStep] = useState(null);
    const [clearChatConfirmOpen, setClearChatConfirmOpen] = useState(false);
    const [expandedNodes, setExpandedNodes] = useState({});
    const [traceSteps, setTraceSteps] = useState([]);
    const DATA_LOGIC_THREAD_KEY = 'data_logic_thread_id';
    const [threadId, setThreadId] = useState(() => {
        try {
            const saved = localStorage.getItem(DATA_LOGIC_THREAD_KEY);
            if (saved && /^[a-zA-Z0-9._:-]{1,128}$/.test(saved)) return saved;
        } catch (_) { /* ignore */ }
        return `web-${Date.now()}`;
    });
    const chatInputRef = useRef(null);
    const chatScrollRef = useRef(null);

    const toggleNode = (nodeId) => {
        setExpandedNodes(prev => ({
            ...prev,
            [nodeId]: !prev[nodeId]
        }));
    };

    const BREADCRUMBS = [
        { text: 'Home', onClick: () => navigate('/') },
        { text: '数据逻辑', className: 'breadcrumb-current' }
    ];

    const getErrorDetail = async (resp, fallback) => {
        try {
            const data = await resp.json();
            if (typeof data?.detail === 'string' && data.detail.trim()) {
                return data.detail.trim();
            }
        } catch {
            // ignore
        }
        return fallback;
    };

    useEffect(() => {
        try {
            localStorage.setItem(DATA_LOGIC_THREAD_KEY, threadId);
        } catch (_) { /* ignore */ }
    }, [threadId]);

    const loadHistory = useCallback(async (tid) => {
        try {
            const res = await authFetch(HISTORY_URL(tid));
            if (!res.ok) return;
            const data = await res.json();
            if (!data?.exists || !Array.isArray(data.turns) || data.turns.length === 0) {
                setChatMessages([]);
                setTraceSteps([]);
                return;
            }
            const messages = [];
            const steps = [];
            let roundCounter = 0;
            for (const turn of data.turns) {
                roundCounter += 1;
                if (turn.user_text) {
                    messages.push({
                        id: `user-${turn.turn_id}-${turn.turn_index}`,
                        role: 'user',
                        content: turn.user_text,
                        created_at: turn.started_at || new Date().toISOString()
                    });
                }
                const turnTraceSteps = [];
                let assistantSeq = 0;
                if (Array.isArray(turn.trace_events)) {
                    for (const ev of turn.trace_events) {
                        const step = ev.step;
                        if (ev.event_type === 'on_tool_start' && step?.role === 'assistant' && Array.isArray(step.tool_calls)) {
                            for (const tc of step.tool_calls) {
                                const name = tc?.function?.name || ev.tool_name || ev.node || 'tool';
                                const args = (() => { try { return typeof tc?.function?.arguments === 'string' ? JSON.parse(tc.function.arguments) : tc?.function?.arguments ?? {}; } catch { return {}; } })();
                                turnTraceSteps.push({
                                    role: 'assistant',
                                    name,
                                    content: `调用工具: ${name}\n参数: ${JSON.stringify(args, null, 2)}`,
                                    tool_calls: [{ function: { name, arguments: JSON.stringify(args) } }],
                                    timestamp: ev.created_at || new Date().toISOString()
                                });
                            }
                        }
                        if (ev.event_type === 'on_tool_end') {
                            const name = ev.tool_name || ev.node || 'tool';
                            const content = typeof ev.output === 'string' ? ev.output : (step?.content ?? JSON.stringify(ev.data?.output ?? ev.output ?? {}, null, 2));
                            turnTraceSteps.push({
                                role: 'tool',
                                name,
                                content,
                                timestamp: ev.created_at || new Date().toISOString()
                            });
                        }
                        if (step?.role === 'assistant' && step.content && !(Array.isArray(step.tool_calls) && step.tool_calls.length)) {
                            turnTraceSteps.push({
                                role: 'assistant',
                                name: '模型回复',
                                content: typeof step.content === 'string' ? step.content : JSON.stringify(step.content),
                                timestamp: ev.created_at || new Date().toISOString()
                            });
                            assistantSeq += 1;
                            messages.push({
                                id: `ai-${turn.turn_id}-${turn.turn_index}-${assistantSeq}`,
                                role: 'assistant',
                                content: typeof step.content === 'string' ? step.content : JSON.stringify(step.content),
                                created_at: ev.created_at || turn.ended_at || new Date().toISOString()
                            });
                        }
                    }
                }
                if (turn.status === 'failed' && turn.error && assistantSeq === 0) {
                    messages.push({
                        id: `ai-${turn.turn_id}-${turn.turn_index}-fail`,
                        role: 'assistant',
                        content: `[本轮失败]: ${turn.error}`,
                        created_at: turn.ended_at || new Date().toISOString()
                    });
                }
                turnTraceSteps.unshift({
                    role: 'assistant',
                    name: '本轮问题',
                    content: turn.user_text || '',
                    timestamp: turn.started_at || new Date().toISOString()
                });
                steps.push(...turnTraceSteps);
            }
            setChatMessages(messages);
            setTraceSteps(steps);
        } catch (_) {
            setChatMessages([]);
            setTraceSteps([]);
        }
    }, []);

    useEffect(() => {
        loadHistory(threadId);
    }, [threadId, loadHistory]);

    const adjustChatInputHeight = useCallback(() => {
        const input = chatInputRef.current;
        if (!input) return;
        input.style.height = `${CHAT_INPUT_MIN_HEIGHT}px`;
        const nextHeight = Math.min(
            CHAT_INPUT_MAX_HEIGHT,
            Math.max(CHAT_INPUT_MIN_HEIGHT, input.scrollHeight)
        );
        input.style.height = `${nextHeight}px`;
        setChatInputHeight(nextHeight);
    }, []);

    useEffect(() => {
        adjustChatInputHeight();
    }, [messageInput, adjustChatInputHeight]);

    useEffect(() => {
        const el = chatScrollRef.current;
        if (!el) return;
        el.scrollTop = el.scrollHeight;
    }, [chatMessages, chatSending]);

    const ontologyGraph = useMemo(() => {
        const targetStep = activeTraceStep != null && traceSteps[activeTraceStep]?.role === 'tool' && GRAPH_TOOLS.has(traceSteps[activeTraceStep]?.name)
            ? activeTraceStep
            : null;
        return buildOntologyGraphFromSteps(traceSteps, targetStep);
    }, [traceSteps, activeTraceStep]);

    const traceStats = useMemo(() => {
        const rounds = traceSteps.filter((step) => step.name === '本轮问题').length;
        const toolCalls = traceSteps.filter((step) => step.role === 'assistant' && step.tool_calls?.length).length;
        const toolResults = traceSteps.filter((step) => step.role === 'tool').length;
        const graphToolResults = traceSteps.filter((step) => step.role === 'tool' && GRAPH_TOOLS.has(step.name)).length;
        return {
            rounds,
            toolCalls,
            toolResults,
            graphToolResults
        };
    }, [traceSteps]);

    const highlightedGraph = useMemo(() => {
        if (activeTraceStep === null) return ontologyGraph;
        const matchStep = (item) => (Array.isArray(item.stepIndices) ? item.stepIndices.includes(activeTraceStep) : item.stepIndex === activeTraceStep);
        return {
            entities: ontologyGraph.entities.map(e => ({ ...e, opacity: matchStep(e) ? 1 : 0.15 })),
            relations: ontologyGraph.relations.map(r => ({ ...r, opacity: matchStep(r) ? 1 : 0.15 }))
        };
    }, [ontologyGraph, activeTraceStep]);

    const activeGraphTraceStep = useMemo(() => {
        if (activeTraceStep === null) return null;
        const step = traceSteps[activeTraceStep];
        if (!step || step.role !== 'tool' || !GRAPH_TOOLS.has(step.name)) return null;
        return {
            index: activeTraceStep + 1,
            name: getToolDisplayName(step.name)
        };
    }, [activeTraceStep, traceSteps]);

    const graphRendered = ontologyGraph.entities.length > 0 || ontologyGraph.relations.length > 0;

    const formatStepTitle = (step, hideInternalToolName) => {
        if (step?.name === '本轮问题') return '本轮问题';
        if (step?.role === 'tool') {
            return getToolDisplayName(step?.name, hideInternalToolName);
        }
        if (Array.isArray(step?.tool_calls) && step.tool_calls.length > 0) {
            const names = step.tool_calls
                .map((call) => getToolDisplayName(call?.function?.name, hideInternalToolName))
                .filter(Boolean);
            if (names.length > 0) return names.join(' / ');
            return hideInternalToolName ? '工具调用' : '工具调用';
        }
        return step?.name || '推理';
    };

    const formatStepDetail = (step) => step?.content || '无输出';

    const traceStepsWithRound = useMemo(() => {
        let roundCounter = 0;
        return traceSteps.map((step) => {
            if (step.name === '本轮问题') roundCounter += 1;
            return {
                ...step,
                round: roundCounter || 1
            };
        });
    }, [traceSteps]);

    const traceTimelineItems = useMemo(() => {
        const items = [];
        const hideInternalToolName = !graphRendered;

        for (let i = 0; i < traceStepsWithRound.length; i += 1) {
            const step = traceStepsWithRound[i];

            if (Array.isArray(step?.tool_calls) && step.tool_calls.length > 0) {
                const rawToolName = getToolNameFromCalls(step.tool_calls) || step.name;
                const nextStep = traceStepsWithRound[i + 1];
                const hasMergedOutput = !!(
                    nextStep &&
                    nextStep.role === 'tool' &&
                    (
                        !rawToolName ||
                        rawToolName === nextStep.name ||
                        step.tool_calls.some((call) => call?.function?.name === nextStep.name)
                    )
                );
                const outputStep = hasMergedOutput ? nextStep : null;
                const graphStepIndex = outputStep && GRAPH_TOOLS.has(outputStep.name) ? i + 1 : null;

                items.push({
                    key: `step-${i}`,
                    baseIndex: i,
                    round: step.round,
                    showRoundMarker: step.name === '本轮问题',
                    icon: 'wrench',
                    title: getToolDisplayName(rawToolName, hideInternalToolName),
                    timestamp: outputStep?.timestamp || step.timestamp,
                    duration_ms: outputStep?.duration_ms ?? step.duration_ms,
                    typeLabel: '工具调用与输出',
                    isGraphStep: graphStepIndex != null,
                    graphStepIndex,
                    stepColor: graphStepIndex != null ? STEP_COLORS[graphStepIndex % STEP_COLORS.length] : null,
                    detailMode: 'io',
                    inputText: formatToolCallInputText(step.tool_calls, hideInternalToolName),
                    outputText: outputStep ? normalizeToolOutputText(outputStep.content) : '等待工具输出'
                });

                if (hasMergedOutput) i += 1;
                continue;
            }

            const isGraphStep = step.role === 'tool' && GRAPH_TOOLS.has(step.name);
            items.push({
                key: `step-${i}`,
                baseIndex: i,
                round: step.round,
                showRoundMarker: step.name === '本轮问题',
                icon: step.role === 'tool' ? 'database' : step.role === 'assistant' ? 'chat' : 'cog',
                title: formatStepTitle(step, hideInternalToolName),
                timestamp: step.timestamp,
                duration_ms: step.duration_ms,
                typeLabel: step.role === 'tool'
                    ? '工具输出'
                    : step.tool_calls?.length
                        ? '工具调用'
                        : '模型节点',
                isGraphStep,
                graphStepIndex: isGraphStep ? i : null,
                stepColor: isGraphStep ? STEP_COLORS[i % STEP_COLORS.length] : null,
                detailMode: 'single',
                detailText: formatStepDetail(step)
            });
        }

        return items;
    }, [traceStepsWithRound, graphRendered]);

    const handleSendMessage = async () => {
        const message = messageInput.trim();
        if (!message || chatSending) return;

        const previousTraceSteps = [...traceSteps];
        const roundStartTraceIndex = previousTraceSteps.length;
        const userMessageId = `user-${Date.now()}`;
        const roundStartStep = {
            role: 'assistant',
            name: '本轮问题',
            content: message,
            timestamp: new Date().toISOString()
        };
        setChatMessages((prev) => [
            ...prev,
            { id: userMessageId, role: 'user', content: message, created_at: new Date().toISOString() }
        ]);
        setStreamingStatus(null);
        setChatSending(true);
        setMessageInput('');
        setTraceSteps([...previousTraceSteps, roundStartStep]);
        setExpandedNodes((prev) => ({ ...prev, [`step-${roundStartTraceIndex}`]: true }));
        setActiveTraceStep(null);

        try {
            const resp = await authFetch(STREAM_URL, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    thread_id: threadId,
                    message,
                    include_types: ['chat_model', 'tool'],
                    metadata: {}
                })
            });
            if (!resp.ok) throw new Error(await getErrorDetail(resp, '对话请求失败'));
            if (!resp.body) throw new Error('流式响应不可用');

            const reader = resp.body.getReader();
            const decoder = new TextDecoder('utf-8');
            let buffer = '';
            let currentRoundTraceSteps = [roundStartStep];
            let finalAiContent = '';
            let lastCommittedAssistantContent = '';
            let assistantMessageSeq = 0;
            let streamEnded = false;
            let streamFinalized = false;
            let currentEventType = '';

            const appendAssistantMessage = (content) => {
                const normalized = String(content || '').trim();
                if (!normalized) return;
                if (normalized === lastCommittedAssistantContent) return;
                lastCommittedAssistantContent = normalized;
                assistantMessageSeq += 1;
                setChatMessages(prev => [
                    ...prev,
                    {
                        id: `ai-${Date.now()}-${assistantMessageSeq}`,
                        role: 'assistant',
                        content: normalized,
                        created_at: new Date().toISOString()
                    }
                ]);
            };

            const finalizeStream = () => {
                if (streamFinalized) return;
                streamFinalized = true;
                const aiContent = finalAiContent.trim();
                if (aiContent && aiContent !== lastCommittedAssistantContent) appendAssistantMessage(aiContent);
                setStreamingStatus(null);
                setChatSending(false);
            };

            while (!streamEnded) {
                const { done, value } = await reader.read();
                if (done) break;
                buffer += decoder.decode(value, { stream: true });
                const lines = buffer.split('\n');
                buffer = lines.pop() || '';

                for (const raw of lines) {
                    const trimmed = raw.trim();
                    if (!trimmed) {
                        currentEventType = '';
                        continue;
                    }
                    if (trimmed.startsWith('event:')) {
                        currentEventType = trimmed.slice(6).trim();
                        if (currentEventType === 'end') streamEnded = true;
                        if (currentEventType === 'error') streamEnded = true;
                        continue;
                    }
                    if (!trimmed.startsWith('data:')) continue;
                    const dataStr = trimmed.slice(5).trim();
                    if (!dataStr) continue;

                    try {
                        const payload = JSON.parse(dataStr);

                        if (currentEventType === 'error') {
                            throw new Error(payload.message || '流式请求失败');
                        }

                        if (currentEventType === 'data' && payload?.event) {
                            const ev = payload.event;
                            const name = payload.name;
                            const data = payload.data || {};

                            if (ev === 'on_tool_start') {
                                setStreamingStatus('model');
                                const input = data.input ?? {};
                                const toolArgs = typeof input === 'string' ? input : JSON.stringify(input, null, 2);
                                currentRoundTraceSteps.push({
                                    role: 'assistant',
                                    name: name || 'tool',
                                    content: `调用工具: ${name || 'tool'}\n参数: ${toolArgs}`,
                                    tool_calls: [{ function: { name: name || 'tool', arguments: toolArgs } }],
                                    timestamp: new Date().toISOString()
                                });
                                setTraceSteps([...previousTraceSteps, ...currentRoundTraceSteps]);
                            }

                            if (ev === 'on_tool_end') {
                                setStreamingStatus('tools');
                                const output = data.output;
                                const content = typeof output === 'string' ? output : JSON.stringify(output ?? {}, null, 2);
                                currentRoundTraceSteps.push({
                                    role: 'tool',
                                    name: name || 'tool',
                                    content,
                                    timestamp: new Date().toISOString()
                                });
                                setTraceSteps([...previousTraceSteps, ...currentRoundTraceSteps]);
                                if (GRAPH_TOOLS.has(name)) {
                                    setActiveTraceStep(previousTraceSteps.length + currentRoundTraceSteps.length - 1);
                                }
                            }

                            if (ev === 'on_chat_model_stream') {
                                setStreamingStatus('model');
                                const chunk = data.chunk?.content ?? '';
                                if (chunk) {
                                    finalAiContent += chunk;
                                    appendAssistantMessage(finalAiContent);
                                }
                            }

                            if (ev === 'on_chat_model_end') {
                                setStreamingStatus('model');
                                const outContent = data.output?.content ?? '';
                                if (outContent) {
                                    finalAiContent = outContent;
                                    appendAssistantMessage(finalAiContent);
                                }
                                // 与 sessions 一致：将 on_chat_model_end 映射为 Trace 上的「模型回复」节点
                                const rawContent = outContent || finalAiContent || '';
                                const stepContent = typeof rawContent === 'string' ? rawContent : JSON.stringify(rawContent ?? {});
                                if (stepContent.trim()) {
                                    currentRoundTraceSteps.push({
                                        role: 'assistant',
                                        name: '模型回复',
                                        content: stepContent,
                                        timestamp: new Date().toISOString()
                                    });
                                    setTraceSteps([...previousTraceSteps, ...currentRoundTraceSteps]);
                                }
                            }
                        }
                    } catch (parseErr) {
                        if (parseErr?.message && (parseErr.message.includes('流式') || parseErr.message.includes('请求'))) throw parseErr;
                    }
                }
                if (streamEnded) {
                    finalizeStream();
                    break;
                }
            }
            finalizeStream();
        } catch (error) {
            showAppToast({ message: error?.message || '对话请求失败', intent: Intent.DANGER, icon: 'error' });
            // Clear streaming state on error
            setStreamingStatus(null);
            setChatSending(false);
        }
    };

    const handleClearChatHistory = async () => {
        if (chatSending || chatMessages.length === 0) return;
        setChatMessages([]);
        setMessageInput('');
        setTraceSteps([]);
        setExpandedNodes({});
        setActiveTraceStep(null);
        setThreadId(`web-${Date.now()}`);
        showAppToast({ message: '已清空对话', intent: Intent.SUCCESS, icon: 'tick' });
    };

    const openClearChatConfirm = () => {
        if (chatSending || chatMessages.length === 0) return;
        setClearChatConfirmOpen(true);
    };

    const confirmClearChatHistory = async () => {
        setClearChatConfirmOpen(false);
        await handleClearChatHistory();
    };

    const handleExportTrace = useCallback(() => {
        if (!traceSteps.length) {
            showAppToast({ message: '暂无 Trace 数据可导出', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        const payload = {
            exported_at: new Date().toISOString(),
            thread_id: threadId,
            rounds: traceStats.rounds,
            steps: traceSteps.length,
            trace_steps: traceSteps
        };
        const blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = `trace-${new Date().toISOString().slice(0, 19).replace(/[-:T]/g, '')}.json`;
        a.click();
        URL.revokeObjectURL(url);
        showAppToast({ message: 'Trace 已导出', intent: Intent.SUCCESS, icon: 'tick' });
    }, [traceSteps, threadId, traceStats.rounds]);

    return (
        <div className="page-container data-logic-page">
            <div style={{ marginBottom: 10 }}>
                <Breadcrumbs
                    items={BREADCRUMBS}
                    className="bp5-small"
                    breadcrumbRenderer={({ text, onClick, className }) => (
                        <span
                            onClick={onClick}
                            style={{
                                color: 'var(--text)',
                                fontWeight: className === 'breadcrumb-current' ? 600 : 400,
                                cursor: onClick ? 'pointer' : 'default'
                            }}
                        >
                            {text}
                        </span>
                    )}
                />
            </div>

            <Card elevation={Elevation.TWO} className="page-card data-logic-card">
                <div className="data-logic-grid">
                    <Card elevation={Elevation.ONE} className="chat-card">
                        <div className="card-title-row">
                            <div className="card-title-main">
                                <Icon icon="chat" color="var(--accent-strong)" />
                                <h4 className="bp5-heading">AI 对话</h4>
                            </div>
                            <Button
                                small
                                outlined
                                intent={Intent.PRIMARY}
                                icon="clean"
                                onClick={openClearChatConfirm}
                                disabled={chatSending || chatMessages.length === 0}
                            >
                                清空对话
                            </Button>
                        </div>

                        <div className="chat-scroll" ref={chatScrollRef}>
                            {chatMessages.length === 0 && !chatSending ? (
                                <div className="chat-empty">还没有对话，开始输入你的问题吧。</div>
                            ) : (
                                <>
                                    {chatMessages.filter(msg => msg.role === 'user' || (msg.role === 'assistant' && msg.content)).map((msg) => (
                                        <div key={msg.id} className={`chat-bubble ${msg.role === 'user' ? 'user' : 'assistant'}`}>
                                            <div className="chat-role">{msg.role === 'user' ? '你' : 'AI 助手'}</div>
                                            <div className="chat-content">
                                                <MarkdownBubbleContent content={msg.content} />
                                            </div>
                                        </div>
                                    ))}
                                    {chatSending && (
                                        <div className="chat-bubble assistant typing">
                                            <div className="chat-role">AI 助手</div>
                                            {streamingStatus === 'tools' ? (
                                                <div className="chat-status-text">正在调用工具...</div>
                                            ) : streamingStatus === 'model' ? (
                                                <div className="chat-status-text">推理中...</div>
                                            ) : (
                                                <div className="typing-dots" aria-label="LLM 正在输入">
                                                    <span />
                                                    <span />
                                                    <span />
                                                </div>
                                            )}
                                        </div>
                                    )}
                                </>
                            )}
                        </div>

                        <div className="chat-input-row">
                            <TextArea
                                className="chat-input-field"
                                inputRef={chatInputRef}
                                fill
                                growVertically={false}
                                rows={1}
                                style={{
                                    height: `${chatInputHeight}px`,
                                    overflowY: chatInputHeight >= CHAT_INPUT_MAX_HEIGHT ? 'auto' : 'hidden'
                                }}
                                placeholder="输入你的问题..."
                                value={messageInput}
                                disabled={chatSending}
                                onChange={(e) => setMessageInput(e.target.value)}
                                onKeyDown={(e) => {
                                    if (e.key === 'Enter' && !e.shiftKey) {
                                        e.preventDefault();
                                        handleSendMessage();
                                    }
                                }}
                            />
                            <Button
                                className="chat-send-btn"
                                intent={Intent.PRIMARY}
                                icon="send-message"
                                disabled={!messageInput.trim() || chatSending}
                                style={{ height: `${chatInputHeight}px` }}
                                onClick={handleSendMessage}
                            >
                                {chatSending ? '发送中...' : '发送'}
                            </Button>
                        </div>
                    </Card>

                    <Card elevation={Elevation.ONE} className="trace-card">
                        <div className="card-title-row">
                            <div className="card-title-main">
                                <Icon icon="timeline-line-chart" color="var(--accent-strong)" />
                                <h4 className="bp5-heading">Trace</h4>
                            </div>
                            <div className="card-tag-row">
                                <Tag minimal intent={Intent.PRIMARY}>轮次 {traceStats.rounds}</Tag>
                                <Tag minimal>步骤 {traceTimelineItems.length}</Tag>
                                <Tag minimal intent={Intent.NONE}>调用 {traceStats.toolCalls}</Tag>
                                <Tag minimal intent={Intent.WARNING}>返回 {traceStats.toolResults}</Tag>
                                <Button
                                    small
                                    outlined
                                    intent={Intent.PRIMARY}
                                    icon="export"
                                    onClick={handleExportTrace}
                                    disabled={traceSteps.length === 0 || chatSending}
                                    title="导出 Trace 为 JSON 文件"
                                >
                                    导出
                                </Button>
                            </div>
                        </div>

                        <div className="trace-hint">
                            工具调用与工具输出已合并展示；点击“定位图谱”可在右侧图谱卡片高亮。
                        </div>

                        <div className="trace-content">
                            {traceTimelineItems.length === 0 ? (
                                <div className="logic-diagram-empty trace-empty">暂无 Trace 数据</div>
                            ) : (
                                <div className="trace-timeline">
                                    {traceTimelineItems.map((item, idx) => {
                                        const nodeId = `step-${item.baseIndex}`;
                                        const durationLabel = item.duration_ms != null ? `${(item.duration_ms / 1000).toFixed(1)}s` : null;
                                        const isActive = item.graphStepIndex != null && activeTraceStep === item.graphStepIndex;

                                        return (
                                            <React.Fragment key={item.key}>
                                                {item.showRoundMarker && (
                                                    <div className="trace-round-marker">
                                                        <Tag minimal intent={Intent.PRIMARY}>Round {item.round}</Tag>
                                                        <div className="trace-round-line" />
                                                    </div>
                                                )}
                                                {idx > 0 && <div className="trace-connector"><div className="trace-line" /></div>}
                                                <Card
                                                    elevation={Elevation.ONE}
                                                    className={`trace-node-card${isActive ? ' trace-node-active' : ''}`}
                                                    style={item.isGraphStep ? { borderLeftColor: item.stepColor } : undefined}
                                                >
                                                    <div className="trace-node-header" onClick={() => toggleNode(nodeId)}>
                                                        <div className="trace-node-leading">
                                                            <Icon icon={expandedNodes[nodeId] ? 'chevron-down' : 'chevron-right'} size={14} />
                                                            <Icon icon={item.icon} size={16} intent={item.icon === 'database' ? Intent.WARNING : Intent.PRIMARY} />
                                                        </div>
                                                        <div className="trace-node-info">
                                                            <div className="trace-node-title-row">
                                                                <div className="trace-node-title">{item.title}</div>
                                                                <div className="trace-node-time">{formatTraceTimestamp(item.timestamp)}</div>
                                                            </div>
                                                            <div className="trace-node-meta-row">
                                                                <Tag minimal>{item.typeLabel}</Tag>
                                                                {item.isGraphStep && <Tag minimal style={{ color: item.stepColor }}>图谱联动</Tag>}
                                                                {durationLabel && <Tag minimal intent={Intent.NONE}>{durationLabel}</Tag>}
                                                            </div>
                                                        </div>
                                                        <div className="trace-node-actions">
                                                            {item.isGraphStep && (
                                                                <Button
                                                                    small
                                                                    minimal
                                                                    icon="target"
                                                                    intent={isActive ? Intent.PRIMARY : Intent.NONE}
                                                                    onClick={(e) => {
                                                                        e.stopPropagation();
                                                                        setActiveTraceStep(isActive ? null : item.graphStepIndex);
                                                                    }}
                                                                >
                                                                    定位图谱
                                                                </Button>
                                                            )}
                                                        </div>
                                                    </div>
                                                    <Collapse isOpen={expandedNodes[nodeId]}>
                                                        <Divider style={{ margin: '0 10px 8px' }} />
                                                        <div className="trace-node-body">
                                                            {item.detailMode === 'io' ? (
                                                                <div className="trace-io-grid">
                                                                    <div className="trace-io-block">
                                                                        <div className="trace-io-title">输入参数</div>
                                                                        <div className="trace-node-value trace-io-value" style={{ whiteSpace: 'pre-wrap' }}>{item.inputText}</div>
                                                                    </div>
                                                                    <div className="trace-io-block">
                                                                        <div className="trace-io-title">工具输出</div>
                                                                        <div className="trace-node-value trace-io-value" style={{ whiteSpace: 'pre-wrap' }}>{item.outputText}</div>
                                                                    </div>
                                                                </div>
                                                            ) : (
                                                                <div className="trace-node-value" style={{ whiteSpace: 'pre-wrap' }}>{item.detailText}</div>
                                                            )}
                                                        </div>
                                                    </Collapse>
                                                </Card>
                                            </React.Fragment>
                                        );
                                    })}
                                </div>
                            )}
                        </div>
                    </Card>

                    <Card elevation={Elevation.ONE} className="graph-card">
                        <div className="card-title-row">
                            <div className="card-title-main">
                                <Icon icon="git-branch" color="var(--accent-strong)" />
                                <h4 className="bp5-heading">本体图谱</h4>
                            </div>
                            <div className="card-tag-row">
                                <Tag minimal intent={Intent.SUCCESS}>图谱步骤 {traceStats.graphToolResults}</Tag>
                                <Tag minimal>实体 {ontologyGraph.entities.length}</Tag>
                                <Tag minimal>关系 {ontologyGraph.relations.length}</Tag>
                                {activeGraphTraceStep && (
                                    <Tag minimal intent={Intent.PRIMARY}>
                                        高亮 #{activeGraphTraceStep.index} · {activeGraphTraceStep.name}
                                    </Tag>
                                )}
                            </div>
                        </div>

                        <div className="logic-diagram-content">
                            {ontologyGraph.entities.length === 0 ? (
                                <div className="logic-diagram-empty">
                                    <div className="empty-title">等待图谱渲染数据</div>
                                    <div className="empty-subtitle">
                                        当 Trace 中出现可视化图谱节点与关系后，这里会自动渲染。
                                    </div>
                                </div>
                            ) : (
                                <>
                                    <DataLogicGraph
                                        key={`graph-${activeTraceStep ?? 'default'}-${ontologyGraph.entities.length}-${ontologyGraph.relations.length}`}
                                        entities={highlightedGraph.entities}
                                        relations={highlightedGraph.relations}
                                    />
                                    <div className="graph-legend">
                                        <div className="legend-title">交互提示</div>
                                        <div className="legend-item">
                                            <Icon icon="move" size={14} />
                                            <span>拖拽节点移动</span>
                                        </div>
                                        <div className="legend-item">
                                            <Icon icon="hand" size={14} />
                                            <span>拖拽空白平移</span>
                                        </div>
                                        <div className="legend-item">
                                            <Icon icon="zoom-in" size={14} />
                                            <span>滚轮缩放</span>
                                        </div>
                                        <div className="legend-item">
                                            <Icon icon="eye-open" size={14} />
                                            <span>悬浮节点查看实体详情</span>
                                        </div>
                                    </div>
                                </>
                            )}
                        </div>

                        <div className="graph-compact-lists">
                            <div className="compact-list-block">
                                <div className="graph-data-title">实体</div>
                                <div className="entity-type-items">
                                    {ontologyGraph.entities.length === 0 ? (
                                        <div className="graph-data-empty">暂无实体数据</div>
                                    ) : ontologyGraph.entities.slice(0, 24).map((entity) => (
                                        <div key={entity.id} className="entity-type-item" title={buildEntityHoverText(entity)}>
                                            <span className="entity-type-dot" style={{ backgroundColor: entity.color }} />
                                            <span className="entity-type-name">{entity.name}</span>
                                            {entity.primaryLabel && <Tag minimal className="entity-type-label-tag">{entity.primaryLabel}</Tag>}
                                        </div>
                                    ))}
                                </div>
                            </div>
                            <div className="compact-list-block">
                                <div className="graph-data-title">关系</div>
                                <div className="relation-items">
                                    {ontologyGraph.relations.length === 0 ? (
                                        <div className="graph-data-empty">暂无关系数据</div>
                                    ) : ontologyGraph.relations.slice(0, 24).map((rel) => {
                                        const source = ontologyGraph.entities.find((e) => e.id === rel.source);
                                        const target = ontologyGraph.entities.find((e) => e.id === rel.target);
                                        return (
                                            <div
                                                key={rel.id}
                                                className="relation-item"
                                                title={buildRelationHoverText(rel, source?.name || rel.source, target?.name || rel.target)}
                                            >
                                                <span className="relation-source">{source?.name || rel.source}</span>
                                                <span className="relation-arrow">→</span>
                                                <span className="relation-type">{rel.name}</span>
                                                <span className="relation-arrow">→</span>
                                                <span className="relation-target">{target?.name || rel.target}</span>
                                            </div>
                                        );
                                    })}
                                </div>
                            </div>
                        </div>
                    </Card>
                </div>
            </Card>
            <Alert
                isOpen={clearChatConfirmOpen}
                icon="warning-sign"
                intent={Intent.DANGER}
                cancelButtonText="取消"
                confirmButtonText="确认清空"
                canEscapeKeyCancel
                canOutsideClickCancel
                onCancel={() => setClearChatConfirmOpen(false)}
                onConfirm={confirmClearChatHistory}
            >
                <p style={{ marginBottom: 0 }}>
                    确定清空当前 AI 对话吗？此操作不可恢复。
                </p>
            </Alert>
        </div>
    );
};

export default DataLogic;
