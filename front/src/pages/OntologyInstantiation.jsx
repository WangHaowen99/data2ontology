import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import * as THREE from 'three';
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js';
import {
    Breadcrumbs,
    Button,
    Card,
    Elevation,
    Icon,
    Intent,
    Spinner,
    Tag,
} from '@blueprintjs/core';
import { useNavigate } from 'react-router-dom';
import { API_BASE_URL, authFetch } from '../config/api';
import { showAppToast } from '../utils/appToaster';
import './OntologyInstantiation.css';

const FORCE_LAYOUT_PARAMS = {
    repulsion: 52000,
    attraction: 0.0038,
    damping: 0.86,
    idealLength: 220,
    centerGravity: 0.0011,
    maxVelocity: 13,
};
const FORCE_WARMUP_PARAMS = {
    repulsion: 52000,
    attraction: 0.0038,
    damping: 0.84,
    idealLength: 220,
    centerGravity: 0.0011,
    maxVelocity: 11,
};
const FORCE_LAYOUT_MIN_DISTANCE = 72;
const FORCE_LAYOUT_MIN_SPAN_BASE = 420;
const FORCE_LAYOUT_MIN_SPAN_FACTOR = 210;
const COMPONENT_SPIRAL_GAP_BASE = 420;
const COMPONENT_SPACING_PADDING = 130;
const GRAPH_FIT_PADDING = 220;
const GRAPH_MIN_ZOOM_FLOOR = 0.04;
const GRAPH_DEFAULT_MIN_ZOOM = 0.16;
const GRID_SIZE = 50000;
const GRID_DIVISIONS = 840;
const GRID_Z_OFFSET = -12;
const INSTANTIATION_LABEL_PRESET = {
    nodeFontSize: 56,
    nodeWorldScale: 0.36,
    nodeOffset: 14,
    relationFontSize: 20,
    relationWorldScale: 0.31,
};

const hashHue = (value = '') => {
    let hash = 0;
    const text = String(value || '');
    for (let i = 0; i < text.length; i += 1) {
        hash = ((hash << 5) - hash) + text.charCodeAt(i);
        hash |= 0;
    }
    return Math.abs(hash % 360);
};

const fallbackNodeColor = (value = '') => `hsl(${hashHue(value)} 66% 60%)`;

const normalizeLegacyInstanceTitle = (value = '') => {
    const text = String(value || '').trim();
    if (!text) return '';
    return text.replace(/_对象ID[:：]\{/g, '_实例ID：{');
};

const makeNodeLabel = (node = {}) => {
    const name = normalizeLegacyInstanceTitle(node?.name);
    return name || String(node?.id || '').trim() || '实体类型';
};

const makeNodeInstanceLabel = (node = {}) => {
    const classKind = String(
        node?.properties?.class_kind
        || node?.class_kind
        || '',
    ).trim().toLowerCase();
    const entityName = String(
        node?.properties?.entity_name
        || node?.entity_name
        || node?.properties?.label
        || '',
    ).trim();
    const recordTitle = normalizeLegacyInstanceTitle(node?.properties?.record_title);
    if (recordTitle) return recordTitle;
    const instanceName = String(node?.properties?.instance_name || '').trim();
    if (instanceName) return instanceName;
    const recordPk = String(node?.properties?.record_pk || node?.record_pk || '').trim();
    const recordKey = String(node?.properties?.record_key || '').trim() || recordPk;
    if (entityName && ['action', 'event'].includes(classKind) && recordKey) {
        return `${entityName}_${recordKey}`;
    }
    const displayObjectId = String(
        node?.properties?.id ?? node?.properties?.ID ?? '',
    ).trim() || recordPk;
    if (entityName && displayObjectId) return `${entityName}_\u5b9e\u4f8bID\uff1a{${displayObjectId}}`;
    return makeNodeLabel(node);
};

const spreadStatesIfTooCompact = (states = []) => {
    if (!Array.isArray(states) || states.length <= 1) return states.map((state) => ({ ...state }));

    const xs = states.map((state) => Number(state.x) || 0);
    const ys = states.map((state) => Number(state.y) || 0);
    const width = Math.max(...xs) - Math.min(...xs);
    const height = Math.max(...ys) - Math.min(...ys);

    let minDistance = Infinity;
    for (let i = 0; i < states.length; i += 1) {
        for (let j = i + 1; j < states.length; j += 1) {
            const dx = (Number(states[i].x) || 0) - (Number(states[j].x) || 0);
            const dy = (Number(states[i].y) || 0) - (Number(states[j].y) || 0);
            const dist = Math.sqrt(dx * dx + dy * dy);
            if (dist < minDistance) minDistance = dist;
        }
    }
    if (!Number.isFinite(minDistance)) minDistance = 0;

    const targetSpan = Math.min(
        1800,
        Math.max(FORCE_LAYOUT_MIN_SPAN_BASE, Math.sqrt(states.length) * FORCE_LAYOUT_MIN_SPAN_FACTOR),
    );
    const dominantSpan = Math.max(width, height, 1);
    const scaleFromSpan = targetSpan / dominantSpan;
    const scaleFromDistance = FORCE_LAYOUT_MIN_DISTANCE / Math.max(1, minDistance);
    const scale = Math.min(3.2, Math.max(1, scaleFromSpan, scaleFromDistance));

    let expanded = states.map((state) => ({ ...state }));
    if (scale > 1.06) {
        expanded = expanded.map((state) => ({
            ...state,
            x: (Number(state.x) || 0) * scale,
            y: (Number(state.y) || 0) * scale,
            vx: 0,
            vy: 0,
        }));
    }

    const expandedXs = expanded.map((state) => Number(state.x) || 0);
    const expandedYs = expanded.map((state) => Number(state.y) || 0);
    const expandedWidth = Math.max(...expandedXs) - Math.min(...expandedXs);
    const expandedHeight = Math.max(...expandedYs) - Math.min(...expandedYs);
    const isHorizontalLine = expandedHeight > 0 && expandedWidth / Math.max(1, expandedHeight) > 4.6;
    const isVerticalLine = expandedWidth > 0 && expandedHeight / Math.max(1, expandedWidth) > 4.6;

    if (!isHorizontalLine && !isVerticalLine) return expanded;

    const lineJitter = Math.min(Math.max(expandedWidth, expandedHeight) * 0.22, 240);
    return expanded.map((state, idx) => ({
        ...state,
        x: (Number(state.x) || 0) + (isVerticalLine ? Math.cos(idx * 1.618) * lineJitter : 0),
        y: (Number(state.y) || 0) + (isHorizontalLine ? Math.sin(idx * 1.618) * lineJitter : 0),
        vx: 0,
        vy: 0,
    }));
};

const buildConnectedComponents = (nodes = [], edges = []) => {
    const nodeIds = nodes.map((node) => String(node?.id || '')).filter(Boolean);
    const adjacency = new Map(nodeIds.map((id) => [id, new Set()]));

    edges.forEach((edge) => {
        const source = String(edge?.source || '');
        const target = String(edge?.target || '');
        if (!source || !target || source === target) return;
        if (!adjacency.has(source) || !adjacency.has(target)) return;
        adjacency.get(source)?.add(target);
        adjacency.get(target)?.add(source);
    });

    const visited = new Set();
    const components = [];
    nodeIds.forEach((startId) => {
        if (visited.has(startId)) return;
        const queue = [startId];
        const component = [];
        visited.add(startId);
        while (queue.length > 0) {
            const current = queue.shift();
            if (!current) continue;
            component.push(current);
            adjacency.get(current)?.forEach((neighbor) => {
                if (visited.has(neighbor)) return;
                visited.add(neighbor);
                queue.push(neighbor);
            });
        }
        if (component.length > 0) components.push(component);
    });

    components.sort((left, right) => right.length - left.length);
    const componentByNode = new Map();
    components.forEach((component, idx) => {
        const componentId = `c${idx + 1}`;
        component.forEach((nodeId) => {
            componentByNode.set(nodeId, componentId);
        });
    });
    return { components, componentByNode };
};

const separateDisconnectedStates = (states = [], edges = []) => {
    if (!Array.isArray(states) || states.length <= 1) return states.map((state) => ({ ...state }));
    const pseudoNodes = states.map((state) => ({ id: String(state?.id || '') })).filter((node) => node.id);
    const { components } = buildConnectedComponents(pseudoNodes, edges);
    if (components.length <= 1) return states.map((state) => ({ ...state }));

    const stateById = new Map(states.map((state) => [String(state?.id || ''), { ...state }]));
    const componentCenters = [];
    const componentRadii = [];
    const componentMembers = [];

    components.forEach((component) => {
        const members = component
            .map((nodeId) => stateById.get(nodeId))
            .filter(Boolean);
        if (members.length === 0) {
            componentMembers.push([]);
            componentCenters.push({ x: 0, y: 0 });
            componentRadii.push(40);
            return;
        }
        const center = members.reduce(
            (acc, item) => {
                acc.x += Number(item.x) || 0;
                acc.y += Number(item.y) || 0;
                return acc;
            },
            { x: 0, y: 0 },
        );
        center.x /= members.length;
        center.y /= members.length;
        let radius = 40;
        members.forEach((item) => {
            const dx = (Number(item.x) || 0) - center.x;
            const dy = (Number(item.y) || 0) - center.y;
            radius = Math.max(radius, Math.sqrt(dx * dx + dy * dy) + 44);
        });
        componentMembers.push(members);
        componentCenters.push(center);
        componentRadii.push(radius);
    });

    const spiralGap = Math.max(COMPONENT_SPIRAL_GAP_BASE, Math.sqrt(states.length) * 130);
    const goldenAngle = Math.PI * (3 - Math.sqrt(5));
    const offsets = componentCenters.map(() => ({ x: 0, y: 0 }));
    componentCenters.forEach((center, idx) => {
        if (idx === 0) return;
        const ringScale = Math.max(1, Math.sqrt(idx));
        const anchorRadius = spiralGap * ringScale;
        const anchorAngle = idx * goldenAngle;
        const anchor = {
            x: Math.cos(anchorAngle) * anchorRadius,
            y: Math.sin(anchorAngle) * anchorRadius,
        };
        offsets[idx].x = anchor.x - center.x;
        offsets[idx].y = anchor.y - center.y;
    });

    for (let iter = 0; iter < 20; iter += 1) {
        for (let i = 0; i < componentCenters.length; i += 1) {
            for (let j = i + 1; j < componentCenters.length; j += 1) {
                const centerI = {
                    x: componentCenters[i].x + offsets[i].x,
                    y: componentCenters[i].y + offsets[i].y,
                };
                const centerJ = {
                    x: componentCenters[j].x + offsets[j].x,
                    y: componentCenters[j].y + offsets[j].y,
                };
                let dx = centerJ.x - centerI.x;
                let dy = centerJ.y - centerI.y;
                let distance = Math.sqrt((dx * dx) + (dy * dy));
                if (distance < 1e-4) {
                    const seed = ((i + 1) * 37 + (j + 1) * 61) * (Math.PI / 180);
                    dx = Math.cos(seed);
                    dy = Math.sin(seed);
                    distance = 1;
                }
                const targetDistance = componentRadii[i] + componentRadii[j] + COMPONENT_SPACING_PADDING;
                if (distance >= targetDistance) continue;
                const push = (targetDistance - distance) * 0.5;
                const ux = dx / distance;
                const uy = dy / distance;
                offsets[i].x -= ux * push;
                offsets[i].y -= uy * push;
                offsets[j].x += ux * push;
                offsets[j].y += uy * push;
            }
        }
    }

    componentMembers.forEach((members, idx) => {
        members.forEach((item) => {
            item.x = (Number(item.x) || 0) + offsets[idx].x;
            item.y = (Number(item.y) || 0) + offsets[idx].y;
            item.vx = 0;
            item.vy = 0;
        });
    });

    return states.map((state) => stateById.get(String(state?.id || '')) || { ...state });
};

const warmupLayoutStates = (states = [], edges = []) => {
    if (!Array.isArray(states) || states.length === 0) return [];
    const nodes = states.map((state) => ({
        ...state,
        x: Number.isFinite(Number(state?.x)) ? Number(state.x) : 0,
        y: Number.isFinite(Number(state?.y)) ? Number(state.y) : 0,
        vx: Number.isFinite(Number(state?.vx)) ? Number(state.vx) : 0,
        vy: Number.isFinite(Number(state?.vy)) ? Number(state.vy) : 0,
    }));
    if (nodes.length <= 1) return nodes;

    const nodeById = new Map(nodes.map((node) => [String(node.id), node]));
    const neighborsById = new Map(nodes.map((node) => [String(node.id), []]));
    edges.forEach((edge) => {
        const source = nodeById.get(String(edge?.source));
        const target = nodeById.get(String(edge?.target));
        if (!source || !target) return;
        neighborsById.get(String(source.id))?.push(target);
        neighborsById.get(String(target.id))?.push(source);
    });

    const params = FORCE_WARMUP_PARAMS;
    const steps = nodes.length > 220 ? 48 : (nodes.length > 120 ? 64 : 90);
    const settleThreshold = 0.018;
    for (let step = 0; step < steps; step += 1) {
        const cooling = 1 - (step / steps) * 0.72;
        let totalMotion = 0;

        for (let i = 0; i < nodes.length; i += 1) {
            const node = nodes[i];
            let fx = 0;
            let fy = 0;

            for (let j = 0; j < nodes.length; j += 1) {
                if (i === j) continue;
                const other = nodes[j];
                const dx = node.x - other.x;
                const dy = node.y - other.y;
                const distance = Math.sqrt(dx * dx + dy * dy) || 1;
                const force = (params.repulsion * cooling) / (distance * distance);
                fx += (dx / distance) * force;
                fy += (dy / distance) * force;

                if (distance < FORCE_LAYOUT_MIN_DISTANCE) {
                    const overlap = (FORCE_LAYOUT_MIN_DISTANCE - distance) / FORCE_LAYOUT_MIN_DISTANCE;
                    const collisionBoost = 72 * overlap * cooling;
                    fx += (dx / distance) * collisionBoost;
                    fy += (dy / distance) * collisionBoost;
                }
            }

            const neighbors = neighborsById.get(String(node.id)) || [];
            for (let k = 0; k < neighbors.length; k += 1) {
                const other = neighbors[k];
                const dx = other.x - node.x;
                const dy = other.y - node.y;
                const distance = Math.sqrt(dx * dx + dy * dy) || 1;
                const displacement = distance - params.idealLength;
                const force = (params.attraction * cooling) * displacement;
                fx += (dx / distance) * force;
                fy += (dy / distance) * force;
            }

            fx -= node.x * params.centerGravity;
            fy -= node.y * params.centerGravity;

            node.vx = (node.vx + fx) * params.damping;
            node.vy = (node.vy + fy) * params.damping;

            const speed = Math.sqrt(node.vx * node.vx + node.vy * node.vy);
            if (speed > params.maxVelocity) {
                node.vx = (node.vx / speed) * params.maxVelocity;
                node.vy = (node.vy / speed) * params.maxVelocity;
            }

            node.x += node.vx;
            node.y += node.vy;
            totalMotion += Math.abs(node.vx) + Math.abs(node.vy);
        }

        const avgMotion = totalMotion / Math.max(1, nodes.length);
        if (step >= Math.floor(steps * 0.45) && avgMotion < settleThreshold) {
            break;
        }
    }

    const center = nodes.reduce(
        (acc, node) => {
            acc.x += node.x;
            acc.y += node.y;
            return acc;
        },
        { x: 0, y: 0 },
    );
    const inv = 1 / Math.max(1, nodes.length);
    const centerX = center.x * inv;
    const centerY = center.y * inv;
    const centered = nodes.map((node) => ({
        ...node,
        x: node.x - centerX,
        y: node.y - centerY,
        vx: 0,
        vy: 0,
    }));
    return spreadStatesIfTooCompact(centered);
};

const createInitialLayout = (nodes = [], edges = []) => {
    const positions = new Map();
    const count = nodes.length;
    if (!count) return positions;
    if (count === 1) {
        positions.set(nodes[0].id, {
            id: nodes[0].id,
            x: 0,
            y: 0,
            vx: 0,
            vy: 0,
            dragging: false,
            dragTargetX: 0,
            dragTargetY: 0,
        });
        return positions;
    }

    const goldenAngle = Math.PI * (3 - Math.sqrt(5));
    const baseRadius = Math.max(260, Math.sqrt(count) * 140);
    const seededStates = nodes.map((node, idx) => {
        const ratio = count === 1 ? 1 : Math.sqrt((idx + 1) / count);
        const radius = baseRadius * ratio;
        const angle = idx * goldenAngle;
        const jitter = ((idx % 9) - 4) * 5.2;
        const wave = Math.sin(idx * 1.73) * 18;
        return {
            id: node.id,
            x: Math.cos(angle) * radius + jitter + wave,
            y: Math.sin(angle) * radius - jitter - wave * 0.85,
            vx: 0,
            vy: 0,
            dragging: false,
        };
    });

    const spreadStates = spreadStatesIfTooCompact(seededStates);
    const warmedStates = warmupLayoutStates(spreadStates, edges);
    const separatedStates = separateDisconnectedStates(warmedStates, edges);
    separatedStates.forEach((state) => {
        positions.set(state.id, {
            ...state,
            dragging: false,
            dragTargetX: Number(state.x) || 0,
            dragTargetY: Number(state.y) || 0,
        });
    });
    return positions;
};

const createTextSprite = (text, options = {}) => {
    const value = String(text || '').trim();
    if (!value) return null;
    const fontSize = options.fontSize || 20;
    const worldScale = options.worldScale || 0.22;
    const canvas = document.createElement('canvas');
    const ctx = canvas.getContext('2d');
    if (!ctx) return null;

    const fontFamily = '"Source Han Sans SC", "PingFang SC", "Microsoft YaHei", "Noto Sans CJK SC", sans-serif';
    ctx.font = `600 ${fontSize}px ${fontFamily}`;
    const textWidth = Math.ceil(ctx.measureText(value).width);
    const widthPx = Math.max(38, textWidth + 16);
    const heightPx = Math.max(24, Math.ceil(fontSize + 10));
    canvas.width = widthPx;
    canvas.height = heightPx;

    ctx.font = `600 ${fontSize}px ${fontFamily}`;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillStyle = 'rgba(255, 255, 255, 0.95)';
    ctx.strokeStyle = 'rgba(186, 201, 224, 0.96)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') {
        ctx.roundRect(0.5, 0.5, widthPx - 1, heightPx - 1, 8);
    } else {
        const r = 8;
        ctx.moveTo(r, 0.5);
        ctx.lineTo(widthPx - r, 0.5);
        ctx.quadraticCurveTo(widthPx - 0.5, 0.5, widthPx - 0.5, r);
        ctx.lineTo(widthPx - 0.5, heightPx - r);
        ctx.quadraticCurveTo(widthPx - 0.5, heightPx - 0.5, widthPx - r, heightPx - 0.5);
        ctx.lineTo(r, heightPx - 0.5);
        ctx.quadraticCurveTo(0.5, heightPx - 0.5, 0.5, heightPx - r);
        ctx.lineTo(0.5, r);
        ctx.quadraticCurveTo(0.5, 0.5, r, 0.5);
    }
    ctx.fill();
    ctx.stroke();
    ctx.fillStyle = '#1f2f49';
    ctx.fillText(value, widthPx / 2, heightPx / 2 + 0.5);

    const texture = new THREE.CanvasTexture(canvas);
    texture.needsUpdate = true;
    texture.minFilter = THREE.LinearFilter;
    texture.magFilter = THREE.LinearFilter;
    const material = new THREE.SpriteMaterial({
        map: texture,
        transparent: true,
        depthTest: false,
        depthWrite: false,
    });
    const sprite = new THREE.Sprite(material);
    sprite.renderOrder = 10;
    sprite.scale.set(widthPx * worldScale, heightPx * worldScale, 1);
    return sprite;
};

const disposeSprite = (sprite) => {
    if (!sprite) return;
    const material = sprite.material;
    if (material?.map) material.map.dispose();
    material?.dispose?.();
};

const OntologyInstantiation = () => {
    const navigate = useNavigate();
    const mountRef = useRef(null);
    const selectedNodeIdRef = useRef('');
    const selectedEdgeIdRef = useRef('');
    const [loading, setLoading] = useState(false);
    const [questions, setQuestions] = useState([]);
    const [selectedQuestionId, setSelectedQuestionId] = useState('');
    const [kHop, setKHop] = useState('1');
    const [graphData, setGraphData] = useState({ nodes: [], edges: [], summary: {} });
    const [selectedNodeId, setSelectedNodeId] = useState('');
    const [selectedEdgeId, setSelectedEdgeId] = useState('');
    const selectedQuestion = useMemo(
        () => questions.find((item) => String(item.id) === String(selectedQuestionId)) || null,
        [questions, selectedQuestionId],
    );
    const selectedNode = useMemo(
        () => graphData.nodes.find((item) => String(item.id) === String(selectedNodeId)) || null,
        [graphData.nodes, selectedNodeId],
    );
    const selectedEdge = useMemo(
        () => graphData.edges.find((item) => String(item.id) === String(selectedEdgeId)) || null,
        [graphData.edges, selectedEdgeId],
    );
    const selectedEdgeSourceNode = useMemo(
        () => graphData.nodes.find((item) => String(item.id) === String(selectedEdge?.source || '')) || null,
        [graphData.nodes, selectedEdge],
    );
    const selectedEdgeTargetNode = useMemo(
        () => graphData.nodes.find((item) => String(item.id) === String(selectedEdge?.target || '')) || null,
        [graphData.nodes, selectedEdge],
    );

    useEffect(() => {
        selectedNodeIdRef.current = String(selectedNodeId || '').trim();
    }, [selectedNodeId]);

    useEffect(() => {
        selectedEdgeIdRef.current = String(selectedEdgeId || '').trim();
    }, [selectedEdgeId]);

    const loadQuestions = useCallback(async (options = {}) => {
        const silent = Boolean(options?.silent);
        const keepId = String(options?.keepId || '').trim();
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions`);
            if (!resp.ok) throw new Error('load competency questions failed');
            const data = await resp.json();
            const nextQuestions = Array.isArray(data?.questions) ? data.questions : [];
            setQuestions(nextQuestions);

            const fallbackId = nextQuestions[0]?.id ? String(nextQuestions[0].id) : '';
            const nextId = keepId && nextQuestions.some((item) => String(item.id) === keepId)
                ? keepId
                : fallbackId;
            setSelectedQuestionId(nextId);

            if (!silent) {
                showAppToast({
                    message: `已加载胜任力问题：${nextQuestions.length} 条`,
                    intent: Intent.SUCCESS,
                    icon: 'list',
                });
            }
            return nextId;
        } catch {
            if (!silent) {
                showAppToast({ message: '加载胜任力问题失败', intent: Intent.DANGER, icon: 'error' });
            }
            setQuestions([]);
            setSelectedQuestionId('');
            setGraphData({ nodes: [], edges: [], summary: {} });
            setSelectedNodeId('');
            setSelectedEdgeId('');
            return '';
        }
    }, []);

    const loadGraph = useCallback(async (questionId, options = {}) => {
        const silent = Boolean(options?.silent);
        const targetQuestionId = String(questionId || '').trim();
        const parsedHop = Number.parseInt(String(options?.kHop || kHop), 10);
        const targetHop = Number.isFinite(parsedHop) ? Math.max(1, Math.min(3, parsedHop)) : 1;

        if (!targetQuestionId) {
            setGraphData({ nodes: [], edges: [], summary: {} });
            setSelectedNodeId('');
            setSelectedEdgeId('');
            return;
        }

        setLoading(true);
        try {
            const params = new URLSearchParams();
            params.set('question_id', targetQuestionId);
            params.set('k_hop', String(targetHop));
            const query = params.toString();
            const url = query
                ? `${API_BASE_URL}/api/ontology/instantiation/graph?${query}`
                : `${API_BASE_URL}/api/ontology/instantiation/graph`;
            const resp = await authFetch(url);
            if (!resp.ok) throw new Error('load graph failed');
            const data = await resp.json();
            const nextNodes = Array.isArray(data?.nodes) ? data.nodes : [];
            const nextEdges = Array.isArray(data?.edges) ? data.edges : [];
            const nextSummary = data?.summary || {};
            const focusNodeId = String(nextSummary?.instance_key || '').trim();
            const rootEntityId = String(nextSummary?.root_entity_id || '').trim();

            setGraphData({ nodes: nextNodes, edges: nextEdges, summary: nextSummary });

            if (nextNodes.length > 0) {
                const hit = nextNodes.find((item) => String(item.id) === focusNodeId)
                    || nextNodes.find((item) => String(item.id) === rootEntityId);
                setSelectedNodeId(String(hit?.id || nextNodes[0].id));
            } else {
                setSelectedNodeId('');
            }
            setSelectedEdgeId('');
            if (!silent) {
                showAppToast({
                    message: `已加载K-Hop实例图：${nextNodes.length} 个实体，${nextEdges.length} 条关系`,
                    intent: Intent.SUCCESS,
                    icon: 'graph',
                });
            }
        } catch {
            if (!silent) {
                showAppToast({ message: '按胜任力问题加载实例图失败', intent: Intent.DANGER, icon: 'error' });
            }
            setGraphData({ nodes: [], edges: [], summary: {} });
            setSelectedNodeId('');
            setSelectedEdgeId('');
        } finally {
            setLoading(false);
        }
    }, [kHop]);

    useEffect(() => {
        loadQuestions({ silent: true });
    }, [loadQuestions]);

    useEffect(() => {
        loadGraph(selectedQuestionId, { silent: true, kHop });
    }, [loadGraph, selectedQuestionId, kHop]);

    useEffect(() => {
        const mountEl = mountRef.current;
        if (!mountEl) return undefined;

        while (mountEl.firstChild) mountEl.removeChild(mountEl.firstChild);
        const width = Math.max(320, mountEl.clientWidth || 960);
        const height = Math.max(320, mountEl.clientHeight || 640);

        const scene = new THREE.Scene();
        scene.background = new THREE.Color('#ffffff');

        const camera = new THREE.OrthographicCamera(-width / 2, width / 2, height / 2, -height / 2, 0.1, 5000);
        camera.position.set(0, 0, 1200);
        camera.lookAt(0, 0, 0);

        const renderer = new THREE.WebGLRenderer({ antialias: true });
        renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
        renderer.setSize(width, height);
        renderer.outputColorSpace = THREE.SRGBColorSpace;
        mountEl.appendChild(renderer.domElement);

        const controls = new OrbitControls(camera, renderer.domElement);
        controls.enableRotate = false;
        controls.enableDamping = true;
        controls.dampingFactor = 0.09;
        controls.zoomSpeed = 0.9;
        controls.panSpeed = 0.94;
        controls.minZoom = GRAPH_DEFAULT_MIN_ZOOM;
        controls.maxZoom = 4;
        controls.mouseButtons.LEFT = THREE.MOUSE.PAN;
        controls.mouseButtons.RIGHT = THREE.MOUSE.PAN;
        controls.mouseButtons.MIDDLE = THREE.MOUSE.DOLLY;
        renderer.domElement.style.cursor = 'grab';

        const grid = new THREE.GridHelper(GRID_SIZE, GRID_DIVISIONS, 0xdee7f5, 0xf0f4fb);
        const gridCellSize = GRID_SIZE / GRID_DIVISIONS;
        grid.rotation.x = Math.PI / 2;
        grid.position.z = GRID_Z_OFFSET;
        scene.add(grid);

        const updateGridAnchor = () => {
            // Snap grid origin to current viewport center to avoid exposing grid edges when panning/zooming.
            const snap = (value) => Math.round((Number(value) || 0) / gridCellSize) * gridCellSize;
            grid.position.x = snap(controls.target.x);
            grid.position.y = snap(controls.target.y);
        };

        const graphGroup = new THREE.Group();
        scene.add(graphGroup);

        const layout = createInitialLayout(graphData.nodes, graphData.edges);
        const { componentByNode } = buildConnectedComponents(graphData.nodes, graphData.edges);
        const componentAnchorById = new Map();
        layout.forEach((state, nodeId) => {
            const componentId = componentByNode.get(String(nodeId)) || 'c1';
            state.componentId = componentId;
            const center = componentAnchorById.get(componentId) || { x: 0, y: 0, count: 0 };
            center.x += Number(state.x) || 0;
            center.y += Number(state.y) || 0;
            center.count += 1;
            componentAnchorById.set(componentId, center);
        });
        componentAnchorById.forEach((item, componentId) => {
            const count = Math.max(1, Number(item.count) || 1);
            componentAnchorById.set(componentId, {
                x: (Number(item.x) || 0) / count,
                y: (Number(item.y) || 0) / count,
                count: 0,
            });
        });
        const nodeMap = new Map();
        const nodeMeshes = [];
        const nodeGeometry = new THREE.CircleGeometry(16, 36);
        const nodeBorderGeometry = new THREE.EdgesGeometry(nodeGeometry);
        const nodeFocusGeometry = new THREE.RingGeometry(18.5, 21, 46);
        const edgeFocusGeometry = new THREE.PlaneGeometry(1, 1);
        const activeNodeColor = new THREE.Color('#238bff');
        const activeNodeFill = new THREE.Color('#eef5ff');
        const activeEdgeColor = new THREE.Color('#238bff');

        graphData.nodes.forEach((node) => {
            const state = layout.get(node.id) || {
                x: 0,
                y: 0,
                vx: 0,
                vy: 0,
                dragging: false,
                dragTargetX: 0,
                dragTargetY: 0,
                componentId: componentByNode.get(String(node.id)) || 'c1',
            };
            if (!state.componentId) {
                state.componentId = componentByNode.get(String(node.id)) || 'c1';
            }
            const colorText = String(node?.color || '').trim() || fallbackNodeColor(node.entity_name || node.name);
            const baseColor = new THREE.Color(colorText);
            const fillColor = baseColor.clone().lerp(new THREE.Color('#ffffff'), 0.7);
            const group = new THREE.Group();
            group.position.set(state.x, state.y, 0);

            const circle = new THREE.Mesh(nodeGeometry, new THREE.MeshBasicMaterial({ color: fillColor }));
            const border = new THREE.LineLoop(
                nodeBorderGeometry,
                new THREE.LineBasicMaterial({ color: baseColor }),
            );
            border.position.z = 1;
            const focus = new THREE.Mesh(
                nodeFocusGeometry,
                new THREE.MeshBasicMaterial({
                    color: activeNodeColor,
                    transparent: true,
                    opacity: 0.38,
                    depthWrite: false,
                }),
            );
            focus.position.z = 1.25;
            focus.visible = false;
            group.add(circle);
            group.add(border);
            group.add(focus);

            const label = createTextSprite(makeNodeInstanceLabel(node), {
                fontSize: INSTANTIATION_LABEL_PRESET.nodeFontSize,
                worldScale: INSTANTIATION_LABEL_PRESET.nodeWorldScale,
            });
            if (label) {
                label.position.set(0, 16 + INSTANTIATION_LABEL_PRESET.nodeOffset, 2);
                group.add(label);
            }
            circle.userData.nodeId = node.id;
            border.userData.nodeId = node.id;
            nodeMeshes.push(circle);
            nodeMeshes.push(border);
            nodeMap.set(node.id, {
                node,
                state,
                group,
                circle,
                border,
                focus,
                label,
                baseColor,
                fillColor,
            });
            graphGroup.add(group);
        });

        const edgeOffset = 18;
        const edgeViews = [];
        const edgePickMeshes = [];
        const edgeLabelEnabled = graphData.edges.length <= 600;
        graphData.edges.forEach((edge) => {
            const source = nodeMap.get(edge.source);
            const target = nodeMap.get(edge.target);
            if (!source || !target) return;
            const color = new THREE.Color(String(edge?.color || '').trim() || '#93b7e3');
            const focusStrip = new THREE.Mesh(
                edgeFocusGeometry,
                new THREE.MeshBasicMaterial({
                    color: '#9acbff',
                    transparent: true,
                    opacity: 0,
                    depthWrite: false,
                }),
            );
            focusStrip.position.set(0, 0, -2);
            focusStrip.visible = false;
            graphGroup.add(focusStrip);
            const line = new THREE.Line(
                new THREE.BufferGeometry().setFromPoints([
                    new THREE.Vector3(0, 0, -1.2),
                    new THREE.Vector3(0, 0, -1.2),
                ]),
                new THREE.LineBasicMaterial({ color, transparent: true, opacity: 0.86 }),
            );
            line.userData.edgeId = edge.id;
            graphGroup.add(line);

            const arrow = new THREE.ArrowHelper(
                new THREE.Vector3(1, 0, 0),
                new THREE.Vector3(0, 0, -1.2),
                10,
                color.getHex(),
                9,
                5,
            );
            if (arrow.line?.material) {
                arrow.line.material.transparent = true;
                arrow.line.material.opacity = 0.76;
            }
            if (arrow.cone?.material) {
                arrow.cone.material.transparent = true;
                arrow.cone.material.opacity = 0.9;
            }
            if (arrow.line) arrow.line.userData.edgeId = edge.id;
            if (arrow.cone) arrow.cone.userData.edgeId = edge.id;
            graphGroup.add(arrow);

            let label = null;
            if (edgeLabelEnabled) {
                label = createTextSprite(edge.name || edge.relation_type || '关联', {
                    fontSize: INSTANTIATION_LABEL_PRESET.relationFontSize,
                    worldScale: INSTANTIATION_LABEL_PRESET.relationWorldScale,
                });
                if (label) {
                    graphGroup.add(label);
                }
            }

            edgePickMeshes.push(line);
            if (arrow.cone) edgePickMeshes.push(arrow.cone);

            edgeViews.push({ edge, line, arrow, label, color, focusStrip });
        });

        const edgeForcePairs = graphData.edges
            .map((edge) => {
                const sourceState = nodeMap.get(edge.source)?.state;
                const targetState = nodeMap.get(edge.target)?.state;
                if (!sourceState || !targetState) return null;
                return {
                    sourceId: edge.source,
                    targetId: edge.target,
                    sourceState,
                    targetState,
                };
            })
            .filter(Boolean);

        const raycaster = new THREE.Raycaster();
        raycaster.params.Line.threshold = 9;
        const pointer = new THREE.Vector2();
        const dragPlane = new THREE.Plane(new THREE.Vector3(0, 0, 1), 0);
        const dragPoint = new THREE.Vector3();
        let draggingNodeId = '';
        let draggingPointerId = null;
        let draggingOffset = { x: 0, y: 0 };
        let draggingVelocity = { vx: 0, vy: 0 };
        let draggingLastSample = null;

        const updateEdgeView = (view) => {
            const source = nodeMap.get(view.edge.source);
            const target = nodeMap.get(view.edge.target);
            if (!source || !target) {
                view.line.visible = false;
                view.arrow.visible = false;
                if (view.label) view.label.visible = false;
                return;
            }
            const from = source.group.position;
            const to = target.group.position;
            const dir = new THREE.Vector3(to.x - from.x, to.y - from.y, 0);
            const len = dir.length();
            if (len < 1e-4) {
                view.line.visible = false;
                view.arrow.visible = false;
                if (view.label) view.label.visible = false;
                return;
            }
            dir.normalize();

            const isSelected = String(view.edge.id) === selectedEdgeIdRef.current;
            const start = new THREE.Vector3(from.x + (dir.x * edgeOffset), from.y + (dir.y * edgeOffset), -1.2);
            const end = new THREE.Vector3(to.x - (dir.x * edgeOffset), to.y - (dir.y * edgeOffset), -1.2);
            const linePos = view.line.geometry.attributes.position.array;
            linePos[0] = start.x;
            linePos[1] = start.y;
            linePos[2] = start.z;
            linePos[3] = end.x;
            linePos[4] = end.y;
            linePos[5] = end.z;
            view.line.geometry.attributes.position.needsUpdate = true;
            view.line.visible = true;
            view.line.material.color.copy(isSelected ? activeEdgeColor : view.color);
            view.line.material.opacity = isSelected ? 1 : 0.86;

            view.arrow.visible = true;
            view.arrow.position.copy(start);
            view.arrow.setDirection(dir);
            view.arrow.setLength(
                Math.max(8, len - (edgeOffset * 2)),
                isSelected ? 11 : 9,
                isSelected ? 6 : 5,
            );
            view.arrow.setColor(isSelected ? activeEdgeColor : view.color);
            if (view.arrow.line?.material) {
                view.arrow.line.material.opacity = isSelected ? 1 : 0.76;
            }
            if (view.arrow.cone?.material) {
                view.arrow.cone.material.opacity = isSelected ? 1 : 0.9;
            }

            view.focusStrip.visible = isSelected;
            if (isSelected) {
                const midX = (start.x + end.x) / 2;
                const midY = (start.y + end.y) / 2;
                const edgeAngle = Math.atan2(end.y - start.y, end.x - start.x);
                view.focusStrip.position.set(midX, midY, -2);
                view.focusStrip.rotation.z = edgeAngle;
                view.focusStrip.scale.set(Math.max(16, len - (edgeOffset * 2)), 9.5, 1);
                view.focusStrip.material.opacity = 0.43;
            }

            if (view.label) {
                view.label.visible = true;
                view.label.position.set((start.x + end.x) / 2, (start.y + end.y) / 2, 1.6);
                view.label.material.opacity = isSelected ? 1 : 0.94;
            }
        };

        const updateGraphVisuals = () => {
            nodeMap.forEach((nodeView) => {
                nodeView.group.position.set(nodeView.state.x, nodeView.state.y, 0);
                const isSelected = String(nodeView.node.id) === selectedNodeIdRef.current;
                nodeView.focus.visible = isSelected;
                nodeView.group.scale.set(isSelected ? 1.08 : 1, isSelected ? 1.08 : 1, 1);
                nodeView.circle.material.color.copy(isSelected ? activeNodeFill : nodeView.fillColor);
                nodeView.border.material.color.copy(isSelected ? activeNodeColor : nodeView.baseColor);
            });
            edgeViews.forEach(updateEdgeView);
        };

        const calcGraphBounds = () => {
            const nodeViews = Array.from(nodeMap.values());
            if (nodeViews.length === 0) return null;
            let minX = Infinity;
            let maxX = -Infinity;
            let minY = Infinity;
            let maxY = -Infinity;

            nodeViews.forEach((nodeView) => {
                const x = Number(nodeView.state.x) || 0;
                const y = Number(nodeView.state.y) || 0;
                minX = Math.min(minX, x);
                maxX = Math.max(maxX, x);
                minY = Math.min(minY, y);
                maxY = Math.max(maxY, y);
            });
            if (!Number.isFinite(minX) || !Number.isFinite(maxX) || !Number.isFinite(minY) || !Number.isFinite(maxY)) {
                return null;
            }

            return {
                minX,
                maxX,
                minY,
                maxY,
                centerX: (minX + maxX) / 2,
                centerY: (minY + maxY) / 2,
                width: Math.max(120, maxX - minX + GRAPH_FIT_PADDING),
                height: Math.max(120, maxY - minY + GRAPH_FIT_PADDING),
            };
        };

        const refreshZoomLimits = (options = {}) => {
            const forceFit = Boolean(options?.forceFit);
            const bounds = calcGraphBounds();
            if (!bounds) {
                controls.minZoom = GRAPH_DEFAULT_MIN_ZOOM;
                return;
            }

            const viewWidth = Math.max(1, camera.right - camera.left);
            const viewHeight = Math.max(1, camera.top - camera.bottom);
            const fitZoom = Math.min(viewWidth / bounds.width, viewHeight / bounds.height);
            const boundedFitZoom = Math.max(GRAPH_MIN_ZOOM_FLOOR, Math.min(controls.maxZoom, fitZoom));
            const adaptiveMinZoom = Math.max(
                GRAPH_MIN_ZOOM_FLOOR,
                Math.min(GRAPH_DEFAULT_MIN_ZOOM, boundedFitZoom),
            );
            controls.minZoom = adaptiveMinZoom;

            if (forceFit) {
                controls.target.set(bounds.centerX, bounds.centerY, 0);
                camera.position.x = bounds.centerX;
                camera.position.y = bounds.centerY;
                camera.zoom = Math.max(adaptiveMinZoom, boundedFitZoom * 0.98);
                camera.updateProjectionMatrix();
                controls.update();
            }
        };

        const applyForceLayout = () => {
            const nodeViews = Array.from(nodeMap.values());
            if (nodeViews.length <= 1) return;

            const params = FORCE_LAYOUT_PARAMS;
            const forceMap = new Map(nodeViews.map((view) => [view.node.id, { fx: 0, fy: 0 }]));
            for (let i = 0; i < nodeViews.length; i += 1) {
                const left = nodeViews[i];
                const p1 = left.state;
                for (let j = i + 1; j < nodeViews.length; j += 1) {
                    const right = nodeViews[j];
                    const p2 = right.state;
                    let dx = p1.x - p2.x;
                    let dy = p1.y - p2.y;
                    let distance = Math.sqrt((dx * dx) + (dy * dy));
                    if (distance < 1e-4) {
                        const seed = (((i + 1) * 97) + ((j + 1) * 53)) * (Math.PI / 180);
                        dx = Math.cos(seed) * 0.1;
                        dy = Math.sin(seed) * 0.1;
                        distance = Math.sqrt((dx * dx) + (dy * dy));
                    }

                    const safeDistance = Math.max(1, distance);
                    const repulsion = params.repulsion / (safeDistance * safeDistance);
                    let fx = (dx / safeDistance) * repulsion;
                    let fy = (dy / safeDistance) * repulsion;

                    if (safeDistance < FORCE_LAYOUT_MIN_DISTANCE) {
                        const overlap = (FORCE_LAYOUT_MIN_DISTANCE - safeDistance) / FORCE_LAYOUT_MIN_DISTANCE;
                        const collisionBoost = 64 * overlap;
                        fx += (dx / safeDistance) * collisionBoost;
                        fy += (dy / safeDistance) * collisionBoost;
                    }

                    forceMap.get(left.node.id).fx += fx;
                    forceMap.get(left.node.id).fy += fy;
                    forceMap.get(right.node.id).fx -= fx;
                    forceMap.get(right.node.id).fy -= fy;
                }
            }

            edgeForcePairs.forEach(({ sourceId, targetId, sourceState, targetState }) => {
                const dx = targetState.x - sourceState.x;
                const dy = targetState.y - sourceState.y;
                const distance = Math.sqrt((dx * dx) + (dy * dy)) || 1;
                const displacement = distance - params.idealLength;
                const attraction = params.attraction * displacement;
                const fx = (dx / distance) * attraction;
                const fy = (dy / distance) * attraction;
                forceMap.get(sourceId).fx += fx;
                forceMap.get(sourceId).fy += fy;
                forceMap.get(targetId).fx -= fx;
                forceMap.get(targetId).fy -= fy;
            });

            nodeViews.forEach((view) => {
                const state = view.state;
                if (state.dragging) {
                    const targetX = Number.isFinite(state.dragTargetX) ? state.dragTargetX : state.x;
                    const targetY = Number.isFinite(state.dragTargetY) ? state.dragTargetY : state.y;
                    const dx = targetX - state.x;
                    const dy = targetY - state.y;
                    state.vx = (state.vx * 0.5) + (dx * 0.35);
                    state.vy = (state.vy * 0.5) + (dy * 0.35);
                    state.x += dx * 0.45;
                    state.y += dy * 0.45;
                    return;
                }

                const force = forceMap.get(view.node.id);
                if (!force) return;
                const anchor = componentAnchorById.get(String(state.componentId || 'c1')) || { x: 0, y: 0 };
                force.fx -= (state.x - (Number(anchor.x) || 0)) * params.centerGravity;
                force.fy -= (state.y - (Number(anchor.y) || 0)) * params.centerGravity;
                state.vx = (state.vx + force.fx) * params.damping;
                state.vy = (state.vy + force.fy) * params.damping;

                const speed = Math.sqrt((state.vx * state.vx) + (state.vy * state.vy));
                if (speed > params.maxVelocity) {
                    state.vx = (state.vx / speed) * params.maxVelocity;
                    state.vy = (state.vy / speed) * params.maxVelocity;
                }

                state.x += state.vx;
                state.y += state.vy;
            });
        };

        const updatePointer = (event) => {
            const rect = renderer.domElement.getBoundingClientRect();
            pointer.x = ((event.clientX - rect.left) / rect.width) * 2 - 1;
            pointer.y = -(((event.clientY - rect.top) / rect.height) * 2 - 1);
            raycaster.setFromCamera(pointer, camera);
        };

        const readPointerOnPlane = (event) => {
            updatePointer(event);
            const hit = raycaster.ray.intersectPlane(dragPlane, dragPoint);
            if (!hit) return null;
            return hit.clone();
        };

        const onPointerDown = (event) => {
            updatePointer(event);
            const intersections = raycaster.intersectObjects(nodeMeshes, false);
            if (intersections.length > 0) {
                const hitNodeId = String(intersections[0].object?.userData?.nodeId || '');
                if (hitNodeId) {
                    setSelectedNodeId(hitNodeId);
                    setSelectedEdgeId('');
                    draggingNodeId = hitNodeId;
                    draggingPointerId = event.pointerId;
                    const state = nodeMap.get(hitNodeId)?.state;
                    if (state) {
                        state.dragging = true;
                        const point = readPointerOnPlane(event);
                        if (point) {
                            draggingOffset = {
                                x: state.x - point.x,
                                y: state.y - point.y,
                            };
                            state.dragTargetX = point.x + draggingOffset.x;
                            state.dragTargetY = point.y + draggingOffset.y;
                        } else {
                            draggingOffset = { x: 0, y: 0 };
                            state.dragTargetX = state.x;
                            state.dragTargetY = state.y;
                        }
                        draggingVelocity = { vx: 0, vy: 0 };
                        draggingLastSample = {
                            x: state.dragTargetX,
                            y: state.dragTargetY,
                            time: performance.now(),
                        };
                        state.vx = 0;
                        state.vy = 0;
                    }
                    controls.enabled = false;
                    renderer.domElement.style.cursor = 'grabbing';
                    try {
                        renderer.domElement.setPointerCapture(event.pointerId);
                    } catch {
                        // ignore capture failures
                    }
                    event.preventDefault();
                }
                return;
            }
            const edgeIntersections = raycaster.intersectObjects(edgePickMeshes, false);
            if (edgeIntersections.length > 0) {
                const hitEdgeId = String(edgeIntersections[0].object?.userData?.edgeId || '');
                if (hitEdgeId) {
                    setSelectedEdgeId(hitEdgeId);
                    setSelectedNodeId('');
                    event.preventDefault();
                    return;
                }
            }
            setSelectedNodeId('');
            setSelectedEdgeId('');
            renderer.domElement.style.cursor = 'grabbing';
        };

        const onPointerMove = (event) => {
            if (draggingNodeId && draggingPointerId === event.pointerId) {
                const state = nodeMap.get(draggingNodeId)?.state;
                if (state) {
                    const point = readPointerOnPlane(event);
                    if (point) {
                        const targetX = point.x + draggingOffset.x;
                        const targetY = point.y + draggingOffset.y;
                        state.dragTargetX = targetX;
                        state.dragTargetY = targetY;
                        const now = performance.now();
                        if (draggingLastSample) {
                            const dt = Math.max(1, now - draggingLastSample.time);
                            const instVx = ((targetX - draggingLastSample.x) / dt) * 16;
                            const instVy = ((targetY - draggingLastSample.y) / dt) * 16;
                            const alpha = 0.35;
                            draggingVelocity.vx = (draggingVelocity.vx * (1 - alpha)) + (instVx * alpha);
                            draggingVelocity.vy = (draggingVelocity.vy * (1 - alpha)) + (instVy * alpha);
                        }
                        draggingLastSample = { x: targetX, y: targetY, time: now };
                        state.x += (targetX - state.x) * 0.42;
                        state.y += (targetY - state.y) * 0.42;
                    }
                    state.vx = draggingVelocity.vx * 0.6;
                    state.vy = draggingVelocity.vy * 0.6;
                }
                return;
            }

            updatePointer(event);
            const nodeIntersections = raycaster.intersectObjects(nodeMeshes, false);
            if (nodeIntersections.length > 0) {
                renderer.domElement.style.cursor = 'pointer';
                return;
            }
            const edgeIntersections = raycaster.intersectObjects(edgePickMeshes, false);
            renderer.domElement.style.cursor = edgeIntersections.length > 0 ? 'pointer' : 'grab';
        };

        const onPointerUp = (event) => {
            if (draggingPointerId != null && event.pointerId !== draggingPointerId) return;
            if (draggingNodeId) {
                const state = nodeMap.get(draggingNodeId)?.state;
                if (state) {
                    state.dragging = false;
                    state.dragTargetX = state.x;
                    state.dragTargetY = state.y;
                    let releaseVx = draggingVelocity.vx;
                    let releaseVy = draggingVelocity.vy;
                    const speed = Math.sqrt((releaseVx * releaseVx) + (releaseVy * releaseVy));
                    const maxReleaseSpeed = FORCE_LAYOUT_PARAMS.maxVelocity * 0.92;
                    if (speed > maxReleaseSpeed && speed > 1e-6) {
                        const ratio = maxReleaseSpeed / speed;
                        releaseVx *= ratio;
                        releaseVy *= ratio;
                    }
                    state.vx = releaseVx;
                    state.vy = releaseVy;
                }
            }
            draggingNodeId = '';
            draggingPointerId = null;
            draggingOffset = { x: 0, y: 0 };
            draggingVelocity = { vx: 0, vy: 0 };
            draggingLastSample = null;
            controls.enabled = true;
            renderer.domElement.style.cursor = 'grab';
            try {
                renderer.domElement.releasePointerCapture(event.pointerId);
            } catch {
                // ignore release failures
            }
        };

        const onPointerLeave = () => {
            if (!draggingNodeId) renderer.domElement.style.cursor = 'grab';
        };

        const onControlStart = () => {
            if (!draggingNodeId) renderer.domElement.style.cursor = 'grabbing';
        };

        const onControlEnd = () => {
            if (!draggingNodeId) renderer.domElement.style.cursor = 'grab';
        };

        renderer.domElement.addEventListener('pointerdown', onPointerDown);
        renderer.domElement.addEventListener('pointermove', onPointerMove);
        renderer.domElement.addEventListener('pointerup', onPointerUp);
        renderer.domElement.addEventListener('pointercancel', onPointerUp);
        renderer.domElement.addEventListener('pointerleave', onPointerLeave);
        controls.addEventListener('start', onControlStart);
        controls.addEventListener('end', onControlEnd);

        const onResize = () => {
            const w = Math.max(320, mountEl.clientWidth || 960);
            const h = Math.max(320, mountEl.clientHeight || 640);
            camera.left = -w / 2;
            camera.right = w / 2;
            camera.top = h / 2;
            camera.bottom = -h / 2;
            camera.updateProjectionMatrix();
            renderer.setSize(w, h);
            refreshZoomLimits();
        };
        window.addEventListener('resize', onResize);

        updateGraphVisuals();
        let frameId = 0;
        let zoomFitTick = 0;
        refreshZoomLimits({ forceFit: true });
        const animate = () => {
            frameId = requestAnimationFrame(animate);
            applyForceLayout();
            updateGraphVisuals();
            zoomFitTick += 1;
            if (zoomFitTick % 12 === 0) {
                refreshZoomLimits();
            }
            controls.update();
            updateGridAnchor();
            renderer.render(scene, camera);
        };
        animate();

        return () => {
            cancelAnimationFrame(frameId);
            window.removeEventListener('resize', onResize);
            renderer.domElement.removeEventListener('pointerdown', onPointerDown);
            renderer.domElement.removeEventListener('pointermove', onPointerMove);
            renderer.domElement.removeEventListener('pointerup', onPointerUp);
            renderer.domElement.removeEventListener('pointercancel', onPointerUp);
            renderer.domElement.removeEventListener('pointerleave', onPointerLeave);
            controls.removeEventListener('start', onControlStart);
            controls.removeEventListener('end', onControlEnd);
            controls.dispose();
            nodeMap.forEach((view) => {
                view.circle.material.dispose();
                view.border.material.dispose();
                view.focus.material.dispose();
                disposeSprite(view.label);
            });
            edgeViews.forEach((view) => {
                view.focusStrip.material.dispose();
                view.line.geometry.dispose();
                view.line.material.dispose();
                view.arrow.line.geometry.dispose();
                view.arrow.line.material.dispose();
                view.arrow.cone.geometry.dispose();
                view.arrow.cone.material.dispose();
                disposeSprite(view.label);
            });
            nodeGeometry.dispose();
            nodeBorderGeometry.dispose();
            nodeFocusGeometry.dispose();
            edgeFocusGeometry.dispose();
            grid.geometry.dispose();
            if (Array.isArray(grid.material)) {
                grid.material.forEach((mat) => mat.dispose());
            } else {
                grid.material.dispose();
            }
            renderer.dispose();
            while (mountEl.firstChild) mountEl.removeChild(mountEl.firstChild);
        };
    }, [graphData]);

    const BREADCRUMBS = [
        { icon: 'home', text: 'Home', onClick: () => navigate('/') },
        { icon: 'th', text: '本体实例化' },
    ];

    const summary = graphData.summary || {};
    const nodeProps = selectedNode?.properties || {};
    const edgeProps = selectedEdge?.properties || {};
    const visibleProperties = Object.entries(nodeProps)
        .filter(([key]) => ![
            'workspace_id',
            'version_id',
            'entity_color',
            'entity_id',
            'entity_name',
            'entity_original_name',
            'source_table',
            'record_key',
            'record_pk',
            'record_pk_column',
            'record_title',
            'schema_entity_id',
            'schema_entity_name',
            'schema_source_table',
            'instance_key',
            'instance_name',
            'instance_bound',
        ].includes(key))
        .slice(0, 14);
    const visibleEdgeProperties = Object.entries(edgeProps)
        .filter(([key]) => ![
            'workspace_id',
            'relation_id',
            'relation_key',
            'relation_name',
            'relation_type',
            'relation_color',
            'schema_relation_id',
            'schema_source_entity_id',
            'schema_target_entity_id',
            'instance_active',
            'instance_source_key',
            'instance_target_key',
        ].includes(key))
        .slice(0, 14);
    const matchedEntityCount = Number(summary.matched_entity_count || 0);
    const matchedEntityNames = Array.isArray(summary.matched_entity_names) ? summary.matched_entity_names : [];
    const seedInstanceCount = Number(summary.seed_instance_count || summary.instance_total || 0);
    const currentQuestionText = String(selectedQuestion?.question || summary.question_text || '').trim();
    const activeHop = Number(summary.k_hop || Number.parseInt(kHop, 10) || 0);

    const handleRefresh = async () => {
        const currentQuestion = selectedQuestionId;
        const nextQuestion = await loadQuestions({ silent: true, keepId: selectedQuestionId });
        if (nextQuestion && nextQuestion === currentQuestion) {
            await loadGraph(nextQuestion, { kHop });
        }
    };

    return (
        <div className="page-container ontology-instantiation">
            <div style={{ marginBottom: 10 }}>
                <Breadcrumbs items={BREADCRUMBS} className="bp5-small" />
            </div>
            <Card elevation={Elevation.TWO} className="page-card instantiation-card">
                <div className="instantiation-toolbar">
                    <div className="inst-toolbar-left">
                        <div className="inst-query-controls">
                            <div className="bp5-html-select inst-question-select">
                                <select
                                    value={selectedQuestionId}
                                    onChange={(event) => setSelectedQuestionId(String(event.target.value || ''))}
                                    disabled={questions.length === 0}
                                >
                                    {questions.length === 0 && (
                                        <option value="">暂无胜任力问题</option>
                                    )}
                                    {questions.map((item, index) => (
                                        <option key={item.id} value={item.id}>
                                            {`${index + 1}. ${item.question || `问题 #${item.id}`}`}
                                        </option>
                                    ))}
                                </select>
                            </div>
                            <div className="bp5-html-select inst-hop-select">
                                <select
                                    value={kHop}
                                    onChange={(event) => setKHop(String(event.target.value || '1'))}
                                >
                                    <option value="1">1-Hop</option>
                                    <option value="2">2-Hop</option>
                                    <option value="3">3-Hop</option>
                                </select>
                            </div>
                        </div>
                        <Button icon="refresh" onClick={handleRefresh}>刷新画布</Button>
                    </div>
                    <div className="inst-toolbar-meta">
                        <Tag icon="database" className="inst-tag">版本：{summary.version_name || '未部署'}</Tag>
                        <Tag icon="help" className="inst-tag inst-tag-question" title={currentQuestionText || '未选择'}>
                            胜任力问题：{currentQuestionText || '未选择'}
                        </Tag>
                        <Tag icon="search" className="inst-tag">K-Hop：{activeHop || '-'}</Tag>
                        <Tag icon="git-branch" className="inst-tag">命中实体类型：{matchedEntityCount}</Tag>
                        <Tag icon="cube" className="inst-tag">种子对象：{seedInstanceCount}</Tag>
                        {matchedEntityNames.length > 0 && (
                            <Tag icon="applications" className="inst-tag inst-tag-question" title={matchedEntityNames.join('、')}>
                                实体类型：{matchedEntityNames.join('、')}
                            </Tag>
                        )}
                        <Tag icon="diagram-tree" className="inst-tag">实例节点：{Number(summary.node_count || graphData.nodes.length)}</Tag>
                        <Tag icon="flows" className="inst-tag">实例关系：{Number(summary.edge_count || graphData.edges.length)}</Tag>
                    </div>
                </div>

                <div className="instantiation-content">
                    <div className="instantiation-canvas-wrap">
                        <div ref={mountRef} className="instantiation-canvas" />
                        {loading && (
                            <div className="inst-loading-mask">
                                <Spinner size={32} />
                                <span>正在根据胜任力问题执行 K-Hop 检索...</span>
                            </div>
                        )}
                        {!loading && graphData.nodes.length === 0 && (
                            <div className="inst-empty">
                                <Icon icon="graph-remove" size={36} />
                                <span>未检索到实例关系，请切换胜任力问题或调整 K-Hop 层数</span>
                            </div>
                        )}
                    </div>
                    <aside className="instantiation-side-panel">
                        <h4 className="bp5-heading">
                            <Icon icon={selectedEdge ? 'flows' : 'properties'} /> {selectedEdge ? '关系属性' : '节点属性'}
                        </h4>
                        {!selectedNode && !selectedEdge ? (
                            <div className="inst-side-empty">点击画布中的实体类型或关系查看详情</div>
                        ) : selectedEdge ? (
                            <div className="inst-side-content">
                                <Tag large className="inst-side-tag">{selectedEdge.name || selectedEdge.relation_type || '-'}</Tag>
                                <div className="inst-side-kv">
                                    <span>关系类型</span>
                                    <strong>{selectedEdge.relation_type || selectedEdge.name || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>源实体类型</span>
                                    <strong>{selectedEdgeSourceNode?.entity_name || selectedEdgeSourceNode?.name || selectedEdge.source || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>目标实体类型</span>
                                    <strong>{selectedEdgeTargetNode?.entity_name || selectedEdgeTargetNode?.name || selectedEdge.target || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>实例关系</span>
                                    <strong>{edgeProps.instance_active ? '已绑定' : '未绑定'}</strong>
                                </div>
                                <div className="inst-side-list">
                                    {visibleEdgeProperties.map(([key, value]) => (
                                        <div key={key} className="inst-side-item">
                                            <span>{key}</span>
                                            <strong>{String(value ?? '-')}</strong>
                                        </div>
                                    ))}
                                </div>
                            </div>
                        ) : (
                            <div className="inst-side-content">
                                <Tag large className="inst-side-tag">{makeNodeInstanceLabel(selectedNode)}</Tag>
                                <div className="inst-side-kv">
                                    <span>实体类型</span>
                                    <strong>{selectedNode.entity_name || selectedNode.name || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>绑定实例</span>
                                    <strong>{makeNodeInstanceLabel(selectedNode) || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>实例主键值</span>
                                    <strong>{selectedNode.record_pk || '-'}</strong>
                                </div>
                                <div className="inst-side-kv">
                                    <span>源表</span>
                                    <strong>{selectedNode.source_table || String(nodeProps.schema_source_table || '-') || '-'}</strong>
                                </div>
                                <div className="inst-side-list">
                                    {visibleProperties.map(([key, value]) => (
                                        <div key={key} className="inst-side-item">
                                            <span>{key}</span>
                                            <strong>{String(value ?? '-')}</strong>
                                        </div>
                                    ))}
                                </div>
                            </div>
                        )}
                    </aside>
                </div>
            </Card>
        </div>
    );
};

export default OntologyInstantiation;
