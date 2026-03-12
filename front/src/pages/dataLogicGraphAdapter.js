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

const isPlainObject = (value) => Boolean(value) && typeof value === 'object' && !Array.isArray(value);

const toIdText = (value) => String(value || '').trim();

const parseGraphCandidates = (raw) => {
    if (!raw) return [];
    const queue = [raw];
    const candidates = [];
    const seen = new Set();

    while (queue.length > 0 && candidates.length < 24) {
        const current = queue.shift();
        const parsed = typeof current === 'string' ? parseJsonSafe(current) : current;
        if (!parsed || typeof parsed !== 'object') continue;
        if (seen.has(parsed)) continue;
        seen.add(parsed);
        candidates.push(parsed);

        const nextFields = ['content', 'result', 'graph', 'graph_view', 'preview', 'output', 'data'];
        nextFields.forEach((field) => {
            const value = parsed?.[field];
            if (!value) return;
            if (typeof value === 'string' || (typeof value === 'object' && value !== null)) {
                queue.push(value);
            }
        });
    }

    return candidates;
};

export const getGraphView = (payload) =>
    payload?.graph_view ??
    payload?.result?.graph_view ??
    payload?.graph?.graph_view ??
    payload?.preview?.graph_view ??
    null;

export const getGraphNodes = (payload) => {
    const graphView = getGraphView(payload);
    if (Array.isArray(graphView?.nodes)) return graphView.nodes;
    return payload?.nodes ?? payload?.result?.nodes ?? payload?.graph?.nodes ?? [];
};

export const getGraphEdges = (payload) => {
    const graphView = getGraphView(payload);
    if (Array.isArray(graphView?.edges)) return graphView.edges;
    return payload?.edges ?? payload?.result?.edges ?? payload?.graph?.edges ?? [];
};

export const getGraphItems = (payload) =>
    payload?.items ?? payload?.result?.items ?? payload?.graph?.items ?? payload?.preview?.items ?? [];

export const getGraphPaths = (payload) =>
    payload?.paths ?? payload?.result?.paths ?? payload?.graph?.paths ?? [];

const isNodeLikeRecord = (value) => {
    if (!isPlainObject(value)) return false;
    const nodeId = toIdText(
        value?.entity_instance_id ??
        value?.entityInstanceId ??
        value?.id ??
        value?.uuid
    );
    if (!nodeId) return false;
    const source = toIdText(value?.source ?? value?.start_node ?? value?.source_entity_instance_id ?? value?.from);
    const target = toIdText(value?.target ?? value?.end_node ?? value?.target_entity_instance_id ?? value?.to);
    return !(source && target);
};

const isEdgeLikeRecord = (value) => {
    if (!isPlainObject(value)) return false;
    const source = toIdText(
        value?.source ??
        value?.start_node ??
        value?.source_entity_instance_id ??
        value?.from ??
        value?.src
    );
    const target = toIdText(
        value?.target ??
        value?.end_node ??
        value?.target_entity_instance_id ??
        value?.to ??
        value?.dst
    );
    if (!source || !target) return false;
    const edgeId = toIdText(value?.relation_instance_id ?? value?.id ?? value?.edge_id ?? value?.relation_id);
    const relType = toIdText(value?.relation_type ?? value?.name ?? value?.type ?? value?.relation_physical_type);
    return Boolean(edgeId || relType);
};

const extractPathGraph = (path) => {
    const nodes = [];
    const edges = [];
    if (!isPlainObject(path)) return { nodes, edges };

    if (Array.isArray(path?.nodes)) nodes.push(...path.nodes);
    if (Array.isArray(path?.edges)) edges.push(...path.edges);

    Object.values(path).forEach((value) => {
        if (isEdgeLikeRecord(value)) {
            edges.push(value);
            return;
        }
        if (isNodeLikeRecord(value)) {
            nodes.push(value);
        }
    });

    return { nodes, edges };
};

export const hasGraphData = (payload) => {
    const nodes = getGraphNodes(payload);
    const edges = getGraphEdges(payload);
    const items = getGraphItems(payload);
    const paths = getGraphPaths(payload);
    const hasPathGraph = Array.isArray(paths) && paths.some((path) => {
        const graph = extractPathGraph(path);
        return graph.nodes.length > 0 || graph.edges.length > 0;
    });
    return Boolean(
        (Array.isArray(nodes) && nodes.length > 0) ||
        (Array.isArray(edges) && edges.length > 0) ||
        (Array.isArray(items) && items.length > 0) ||
        hasPathGraph ||
        (payload?.id && Array.isArray(payload?.labels) && payload.labels.length > 0)
    );
};

export const parseGraphPayload = (raw) => {
    const candidates = parseGraphCandidates(raw);
    if (candidates.length === 0) return null;
    const hit = candidates.find(hasGraphData);
    return hit || candidates[0];
};

const resolveNodeId = (node) => {
    const raw = node?.id ?? node?.entity_instance_id ?? node?.entityInstanceId ?? node?.uuid ?? '';
    return String(raw || '').trim();
};

const resolveEdgeEndpoint = (edge, side) => {
    const raw = side === 'source'
        ? (
            edge?.source ??
            edge?.start_node ??
            edge?.source_entity_instance_id ??
            edge?.sourceEntityInstanceId ??
            edge?.from ??
            edge?.src ??
            ''
        )
        : (
            edge?.target ??
            edge?.end_node ??
            edge?.target_entity_instance_id ??
            edge?.targetEntityInstanceId ??
            edge?.to ??
            edge?.dst ??
            ''
        );
    return String(raw || '').trim();
};

const isGraphTool = (graphTools, toolName) => {
    if (graphTools instanceof Set) return graphTools.has(toolName);
    if (Array.isArray(graphTools)) return graphTools.includes(toolName);
    return false;
};

export const buildOntologyGraphFromSteps = (
    steps,
    targetStepIndex = null,
    {
        graphTools,
        stepColors,
        getNodeProperties,
        getNodeLabels,
        pickEntityDisplayName,
        pickEntityPrimaryLabel,
        isMeaningfulText,
    }
) => {
    const nodeMap = new Map();
    const edgeMap = new Map();

    const graphStepIndices = [];
    for (let i = 0; i < steps.length; i += 1) {
        if (steps[i].role === 'tool' && isGraphTool(graphTools, steps[i].name)) graphStepIndices.push(i);
    }
    if (graphStepIndices.length === 0) {
        return { entities: [], relations: [] };
    }

    let chosenIdx = -1;
    let parsed = null;
    if (targetStepIndex != null && graphStepIndices.includes(targetStepIndex)) {
        const step = steps[targetStepIndex];
        try {
            const p = parseGraphPayload(step?.content);
            if (p && hasGraphData(p)) {
                chosenIdx = targetStepIndex;
                parsed = p;
            }
        } catch (_) {
            // ignore
        }
    }

    if (chosenIdx < 0 || !parsed) {
        for (let k = graphStepIndices.length - 1; k >= 0; k -= 1) {
            const idx = graphStepIndices[k];
            const step = steps[idx];
            try {
                const p = parseGraphPayload(step?.content);
                if (!p || !hasGraphData(p)) continue;
                chosenIdx = idx;
                parsed = p;
                break;
            } catch (_) {
                // ignore
            }
        }
    }

    if (chosenIdx < 0 || !parsed) {
        return { entities: [], relations: [] };
    }

    const idx = chosenIdx;
    const color = Array.isArray(stepColors) && stepColors.length > 0
        ? stepColors[idx % stepColors.length]
        : '#5DAEFF';

    const addNode = (node) => {
        const nodeId = resolveNodeId(node);
        if (!nodeId) return;
        const existing = nodeMap.get(nodeId);
        if (existing && !existing.isStub) return;

        const properties = getNodeProperties(node);
        const labels = getNodeLabels(node);
        const label0 = (labels[0] != null && String(labels[0]).trim()) ? String(labels[0]).trim() : '';
        const preferredName = pickEntityDisplayName(node);
        const name = isMeaningfulText(preferredName)
            ? preferredName
            : (label0 ? `${label0} ${nodeId}` : nodeId);
        const primaryLabel = pickEntityPrimaryLabel(node);
        nodeMap.set(nodeId, {
            id: nodeId,
            name,
            labels,
            primaryLabel,
            properties,
            color,
            stepIndex: idx,
            stepIndices: [idx],
            x: 0,
            y: 0,
            isStub: false,
        });
    };

    const ensureStubNode = (nodeId) => {
        if (!nodeId || nodeMap.has(nodeId)) return;
        nodeMap.set(nodeId, {
            id: nodeId,
            name: nodeId,
            labels: [],
            primaryLabel: '',
            properties: {},
            color,
            stepIndex: idx,
            stepIndices: [idx],
            x: 0,
            y: 0,
            isStub: true,
        });
    };

    const addEdge = (edge) => {
        const source = resolveEdgeEndpoint(edge, 'source');
        const target = resolveEdgeEndpoint(edge, 'target');
        if (!source || !target) return;
        ensureStubNode(source);
        ensureStubNode(target);

        const relType = String(
            edge?.display_name ||
            edge?.relation_type ||
            edge?.name ||
            edge?.type ||
            edge?.relation_type_id ||
            edge?.relation_physical_type ||
            edge?.properties?.relation_name ||
            edge?.properties?.name ||
            '关联'
        ).trim();
        const edgeId = String(edge?.id || edge?.relation_instance_id || `${source}-${relType}-${target}`).trim();
        if (edgeMap.has(edgeId)) return;

        edgeMap.set(edgeId, {
            id: edgeId,
            source,
            target,
            name: relType,
            type: edge?.relation_type || edge?.type || edge?.relation_physical_type || edge?.name || '',
            properties: edge?.properties && typeof edge.properties === 'object' ? edge.properties : {},
            color,
            stepIndex: idx,
            stepIndices: [idx],
        });
    };

    const nodes = getGraphNodes(parsed);
    const edges = getGraphEdges(parsed);
    const items = getGraphItems(parsed);
    const paths = getGraphPaths(parsed);

    (nodes || []).forEach(addNode);
    (edges || []).forEach(addEdge);
    (items || []).forEach(addNode);
    (paths || []).forEach((path) => {
        const graph = extractPathGraph(path);
        graph.nodes.forEach(addNode);
        graph.edges.forEach(addEdge);
    });
    if (parsed.id && parsed.labels) addNode(parsed);

    return {
        entities: Array.from(nodeMap.values()),
        relations: Array.from(edgeMap.values()),
    };
};
