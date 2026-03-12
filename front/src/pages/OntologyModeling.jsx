import React, { useRef, useEffect, useState, useCallback, useMemo } from 'react';
import * as THREE from 'three';
import {
    Card,
    Elevation,
    Breadcrumbs,
    Button,
    Dialog,
    DialogBody,
    DialogFooter,
    FormGroup,
    InputGroup,
    TextArea,
    Intent,
    ButtonGroup,
    Spinner,
    Divider,
    Tag,
    Tooltip,
    Switch,
    Icon,
    MenuItem
} from '@blueprintjs/core';
import { MultiSelect, Select } from '@blueprintjs/select';
import '@blueprintjs/select/lib/css/blueprint-select.css';
import { useNavigate } from 'react-router-dom';
import './OntologyModeling.css';
import { showAppToast } from '../utils/appToaster';
import { handleModelApiConfigError } from '../utils/modelApiConfigGuard';
import { API_BASE_URL, authFetch } from '../config/api';

const initialEntities = [];
const initialRelations = [];
const VERSION_NAME_MAX_LEN = 50;
const VERSION_NAME_REGEX = /^[\u4e00-\u9fa5A-Za-z0-9][\u4e00-\u9fa5A-Za-z0-9 _-]{0,49}$/;
const LABEL_SCALE_PRESETS = {
    small: {
        nodeFontSize: 18,
        nodeWorldScale: 0.24,
        nodeOffset: 12,
        nodeMinZoom: 0.42,
        relationFontSize: 16,
        relationWorldScale: 0.22,
        relationPaddingX: 9,
        relationPaddingY: 5,
        relationMinZoom: 0.34
    },
    medium: {
        nodeFontSize: 20,
        nodeWorldScale: 0.3,
        nodeOffset: 13,
        nodeMinZoom: 0.36,
        relationFontSize: 18,
        relationWorldScale: 0.26,
        relationPaddingX: 10,
        relationPaddingY: 6,
        relationMinZoom: 0.3
    },
    large: {
        nodeFontSize: 24,
        nodeWorldScale: 0.36,
        nodeOffset: 14,
        nodeMinZoom: 0.3,
        relationFontSize: 22,
        relationWorldScale: 0.31,
        relationPaddingX: 12,
        relationPaddingY: 7,
        relationMinZoom: 0.26
    }
};
const FIXED_LABEL_PRESET = LABEL_SCALE_PRESETS.large;
const RELATION_EDGE_COLOR = '#3E8EDE';
const RELATION_EDGE_ACTIVE_COLOR = '#57A9FF';
const GRAPH_NODE_VISUAL_RADIUS = 16;
const GRAPH_EDGE_START_PADDING = 2;
const GRAPH_ARROW_LENGTH = 14;
const GRAPH_ARROW_HEAD_LENGTH = 8;
const GRAPH_RELATION_LABEL_OFFSET = 11;
const LABEL_FONT_FAMILY = '"Source Han Sans SC", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans CJK SC", "IBM Plex Sans", sans-serif';
const FORCE_WARMUP_PARAMS = {
    repulsion: 52000,
    attraction: 0.0038,
    damping: 0.84,
    idealLength: 220,
    centerGravity: 0.0011,
    maxVelocity: 11
};
const FORCE_LAYOUT_MIN_DISTANCE = 72;
const FORCE_LAYOUT_MIN_SPAN_BASE = 420;
const FORCE_LAYOUT_MIN_SPAN_FACTOR = 210;
const GENERIC_ENTITY_LABEL_SET = new Set(['实体类型', '实体类别', '实体', '类型']);
const GENERIC_ENTITY_LABEL_RE = /^\u5b9e\u4f53\u7c7b\u578b\s*[\(\uFF08][^()\uFF08\uFF09]+[\)\uFF09]\s*$/;
const hasChinese = (value = '') => /[\u4e00-\u9fa5]/.test(String(value || ''));

const isGenericEntityLabel = (value = '') => {
    const text = String(value || '').trim();
    if (!text) return false;
    return GENERIC_ENTITY_LABEL_SET.has(text) || GENERIC_ENTITY_LABEL_RE.test(text);
};

const resolveEntityZhDisplayName = ({
    displayName = '',
    sourceTable = '',
    originalName = '',
    rawName = '',
    fallback = ''
} = {}) => {
    const directCandidates = [displayName, rawName, originalName];
    for (let i = 0; i < directCandidates.length; i += 1) {
        const item = String(directCandidates[i] || '').trim();
        if (item && !isGenericEntityLabel(item)) {
            return item;
        }
    }

    const fallbackText = String(fallback || '').trim();
    if (fallbackText && !isGenericEntityLabel(fallbackText)) return fallbackText;

    const rawTable = String(sourceTable || '').trim();
    if (rawTable) return rawTable;
    return String(rawName || '').trim() || '\u672A\u547D\u540D\u5B9E\u4F53';
};

const normalizeEntityDisplaySuffix = (displayName = '', technicalName = '', classKind = '') => {
    const displayText = String(displayName || '').trim();
    const technicalText = String(technicalName || '').trim();
    const kind = String(classKind || '').trim().toLowerCase();
    if (!displayText) return displayText;

    const suffixByKind = {
        action: { canonical: 'Action', aliases: ['Action', '动作', '行为'] },
        event: { canonical: 'Event', aliases: ['Event', '事件'] },
        logic: { canonical: 'Logic', aliases: ['Logic', 'Rule', '逻辑', '规则'] },
    };
    const config = suffixByKind[kind];
    if (!config) return displayText;

    const hasKnownSuffix = config.aliases.some((suffix) => technicalText.endsWith(suffix) || displayText.endsWith(suffix));
    if (displayText.endsWith(config.canonical)) return displayText;
    if (!hasKnownSuffix) return displayText;
    return `${displayText}${config.canonical}`.trim();
};

const getEntityPrimaryLabel = (entity = {}) => {
    return String(
        entity?.display_name_zh
        || entity?.name
        || entity?.original_name
        || entity?.source_table
        || ''
    ).trim();
};

const ACTION_ROLE_RELATION_TYPES = new Set([
    'has_actor',
    'has_target',
    'has_buyer',
    'has_seller',
    'has_product',
    'has_participant',
    'happens_at',
    'happens_on'
]);

const normalizeRelationType = (value = '') => {
    const text = String(value || '').trim();
    if (!text) return '';
    return text
        .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
        .replace(/[\s\-]+/g, '_')
        .replace(/^_+|_+$/g, '')
        .toLowerCase();
};

const RELATION_DISPLAY_TRANSLATION_MAP = [
    ['通过渠道销售', 'sold_through_channel'],
    ['发生时间', 'happens_at'],
    ['发生日期', 'happens_on'],
    ['分配给', 'allocated_to'],
    ['预留给', 'reserved_for'],
    ['参与者', 'participant'],
    ['关联', 'related_to'],
    ['属于', 'belongs_to'],
    ['拥有', 'has'],
    ['包含', 'contains'],
    ['使用', 'uses'],
    ['依赖', 'depends_on'],
    ['连接', 'connects_to'],
    ['映射', 'maps_to'],
    ['作用于', 'acts_on'],
    ['指向', 'points_to'],
    ['记录', 'records'],
    ['生成', 'generates'],
    ['导致', 'causes'],
    ['来自', 'from'],
    ['支付', 'payment'],
    ['交易', 'transaction'],
    ['订单', 'order'],
    ['用户', 'user'],
    ['客户', 'customer'],
    ['渠道', 'channel'],
    ['库存', 'stock'],
    ['仓库', 'warehouse'],
    ['商品', 'product'],
    ['退款', 'refund'],
    ['日志', 'log'],
    ['配置', 'config'],
    ['时间', 'time'],
    ['日期', 'date'],
    ['地点', 'location'],
    ['角色', 'role'],
    ['目标', 'target'],
    ['实体', 'entity'],
    ['文档', 'document'],
    ['数据', 'data'],
];

const normalizeAsciiIdentifier = (value = '') => {
    return String(value || '')
        .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
        .replace(/[^A-Za-z0-9]+/g, '_')
        .replace(/^_+|_+$/g, '')
        .replace(/_+/g, '_')
        .toLowerCase();
};

const ensureRelationTypeFormat = (value = '', fallback = 'related_to') => {
    const normalized = normalizeAsciiIdentifier(value) || normalizeAsciiIdentifier(fallback) || 'related_to';
    const safe = /^\d/.test(normalized) ? `rel_${normalized}` : normalized;
    return safe.includes('_') ? safe : `${safe}_relation`;
};

const translateRelationDisplayNameToRelationType = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return 'related_to';
    if (!/[\u4e00-\u9fff]/.test(raw)) {
        return ensureRelationTypeFormat(raw, 'related_to');
    }
    let translated = raw;
    RELATION_DISPLAY_TRANSLATION_MAP.forEach(([zh, en]) => {
        translated = translated.split(zh).join(` ${en} `);
    });
    return ensureRelationTypeFormat(translated, 'related_to');
};

const normalizeRelationSemantics = (value = '') => {
    const text = String(value || '').trim().toLowerCase();
    if (!text) return '';
    if (['action', 'dynamic', '动作', '行为'].includes(text)) return 'action';
    if (['role', 'participant_role', 'participant', '角色'].includes(text)) return 'role';
    if (['static', 'structural', '静态'].includes(text)) return 'static';
    return '';
};

const inferRelationSemantics = (relation = {}) => {
    const provided = normalizeRelationSemantics(relation?.relation_semantics);
    if (provided === 'role') return 'role';
    if (provided === 'static') return 'static';
    if (provided === 'action') return 'static';
    if (relation?.is_action === true) return 'static';

    const relationType = normalizeRelationType(
        relation?.relation_type || relation?.original_name || relation?.name || ''
    );
    if (relationType && ACTION_ROLE_RELATION_TYPES.has(relationType)) {
        return 'role';
    }
    return 'static';
};

const getRelationDisplayName = (relation = {}) => {
    const base = String(
        relation?.name || relation?.relation_type || relation?.original_name || '关联'
    ).trim() || '关联';
    return base;
};

const getRelationColor = (relation = {}) => {
    return RELATION_EDGE_COLOR;
};

const buildEntityBindingDraft = (tables = []) => ({
    name: '',
    source_kind: 'structured',
    source_table: String((tables && tables[0]) || '').trim(),
    source_doc_ids: [],
    attributes: [],
    attribute_descriptions: {},
});

const buildRelationCreateDraft = (source = '', target = '') => ({
    source: String(source || '').trim(),
    target: String(target || '').trim(),
    name: '',
});

const OntologyModeling = () => {
    const navigate = useNavigate();
    const canvasRef = useRef(null);
    const containerRef = useRef(null);
    const threeContainerRef = useRef(null);
    const animationRef = useRef(null);
    const timeRef = useRef(0);
    const importInputRef = useRef(null);
    const entityPlacementPreviewRef = useRef(null);

    // 娴ｈ法鏁?ref 鐎涙ê鍋嶇€圭偘缍嬮弫鐗堝祦娴犮儲褰佹妯诲珛閹疯姤鈧嗗厴
    const entitiesRef = useRef(initialEntities.map(e => ({ ...e })));
    const relationsRef = useRef(initialRelations.map(r => ({ ...r })));
    const draggedEntityRef = useRef(null);
    const isPanningRef = useRef(false);
    const lastMousePosRef = useRef({ x: 0, y: 0 });
    const previewScreenRef = useRef(null);
    const hoverEntityRef = useRef(null);
    const labelMeasureCanvasRef = useRef(null);
    const labelMeasureCacheRef = useRef(new Map());

    const [modelLoaded, setModelLoaded] = useState(false);
    const [entities, setEntities] = useState(initialEntities);
    const [relations, setRelations] = useState(initialRelations);
    const [selectedEntity, setSelectedEntity] = useState(null);
    const [selectedRelation, setSelectedRelation] = useState(null);
    const [editDialogOpen, setEditDialogOpen] = useState(false);
    const [editType, setEditType] = useState('entity');
    const [editData, setEditData] = useState({});
    const [zoom, setZoom] = useState(1);
    const [pan, setPan] = useState({ x: 0, y: 0 });
    const [autoLayout, setAutoLayout] = useState(true);
    const [addMode, setAddMode] = useState(null);
    const [relationSource, setRelationSource] = useState(null);
    const [relationCreateDialogOpen, setRelationCreateDialogOpen] = useState(false);
    const [relationCreateDraft, setRelationCreateDraft] = useState(buildRelationCreateDraft());
    const [relationCreateSubmitting, setRelationCreateSubmitting] = useState(false);
    const [versions, setVersions] = useState([]);
    const [versionName, setVersionName] = useState('');
    const [versionNameError, setVersionNameError] = useState('');
    const [selectedVersionId, setSelectedVersionId] = useState('');
    const [publishingVersion, setPublishingVersion] = useState(false);
    const [deletingVersion, setDeletingVersion] = useState(false);
    const [importingModel, setImportingModel] = useState(false);
    const [exportingModel, setExportingModel] = useState(false);
    const [importDialogOpen, setImportDialogOpen] = useState(false);
    const [importFormat, setImportFormat] = useState('ttl');
    const [llmProcessing, setLlmProcessing] = useState(false);
    const llmAbortControllerRef = useRef(null);
    const [deployDialogOpen, setDeployDialogOpen] = useState(false);
    const [deploySearchKeyword, setDeploySearchKeyword] = useState('');
    const [deployVersionId, setDeployVersionId] = useState('');
    const [deployingOntology, setDeployingOntology] = useState(false);
    const [entityExtractDialogOpen, setEntityExtractDialogOpen] = useState(false);
    const [entityExtractEntityName, setEntityExtractEntityName] = useState('');
    const [entityExtractDocNames, setEntityExtractDocNames] = useState([]);
    const [entityExtractAttributes, setEntityExtractAttributes] = useState([]);
    const [entityExtractStartedAt, setEntityExtractStartedAt] = useState(0);
    const [entityExtractElapsedSeconds, setEntityExtractElapsedSeconds] = useState(0);
    const [entityBindingDialogOpen, setEntityBindingDialogOpen] = useState(false);
    const [entityBindingOptions, setEntityBindingOptions] = useState({ tables: [], markdown_docs: [] });
    const [entityBindingOptionsLoading, setEntityBindingOptionsLoading] = useState(false);
    const [entityBindingSubmitting, setEntityBindingSubmitting] = useState(false);
    const [entityBindingDraft, setEntityBindingDraft] = useState(buildEntityBindingDraft([]));
    const [entityPendingPosition, setEntityPendingPosition] = useState(null);
    const [entityBindingTableQuery, setEntityBindingTableQuery] = useState('');
    const [entityBindingTableColumns, setEntityBindingTableColumns] = useState([]);
    const [entityBindingColumnsLoading, setEntityBindingColumnsLoading] = useState(false);
    const [entityBindingSelectedColumns, setEntityBindingSelectedColumns] = useState([]);
    const [entityBindingColumnQuery, setEntityBindingColumnQuery] = useState('');
    const [entityBindingDocQuery, setEntityBindingDocQuery] = useState('');
    const [entityBindingAttributeInput, setEntityBindingAttributeInput] = useState('');
    const [entityBindingAttributeDescriptionInput, setEntityBindingAttributeDescriptionInput] = useState('');
    const [pageLoading, setPageLoading] = useState(true);
    const [pageLoadingText, setPageLoadingText] = useState('正在加载本体管理数据...');

    const zoomRef = useRef(zoom);
    const panRef = useRef(pan);
    const selectedEntityRef = useRef(selectedEntity);
    const selectedRelationRef = useRef(selectedRelation);
    const addModeRef = useRef(addMode);
    const relationSourceRef = useRef(relationSource);

    useEffect(() => { zoomRef.current = zoom; }, [zoom]);
    useEffect(() => { panRef.current = pan; }, [pan]);
    useEffect(() => { selectedEntityRef.current = selectedEntity; }, [selectedEntity]);
    useEffect(() => { selectedRelationRef.current = selectedRelation; }, [selectedRelation]);
    useEffect(() => { addModeRef.current = addMode; }, [addMode]);
    useEffect(() => { relationSourceRef.current = relationSource; }, [relationSource]);
    useEffect(() => { entitiesRef.current = entities.map(e => ({ ...e })); }, [entities]);
    useEffect(() => { relationsRef.current = relations.map(r => ({ ...r })); }, [relations]);

    const entityTypeNameMaps = useMemo(() => {
        const aliasToLabel = new Map();
        const aliasToDb = new Map();
        const registerAlias = (aliasRaw, labelRaw, dbRaw) => {
            const alias = String(aliasRaw || '').trim();
            const label = String(labelRaw || '').trim();
            const db = String(dbRaw || '').trim();
            if (!alias) return;
            const aliasKey = alias.toLowerCase();
            if (label && !aliasToLabel.has(aliasKey)) aliasToLabel.set(aliasKey, label);
            if (db && !aliasToDb.has(aliasKey)) aliasToDb.set(aliasKey, db);
        };

        entities
            .filter((item) => normalizeEntityKind(item?.class_kind) === 'entity')
            .forEach((item) => {
                const label = String(item?.name || item?.display_name_zh || '').trim();
                const dbName = String(item?.source_table || item?.original_name || label).trim();
                [
                    label,
                    item?.display_name_zh,
                    item?.name,
                    item?.source_table,
                    item?.original_name,
                ].forEach((alias) => registerAlias(alias, label || dbName, dbName || label));
            });

        return { aliasToLabel, aliasToDb };
    }, [entities]);

    const toEntityTypeLabel = useCallback((rawValue) => {
        const value = String(rawValue || '').trim();
        if (!value) return '';
        return entityTypeNameMaps.aliasToLabel.get(value.toLowerCase()) || value;
    }, [entityTypeNameMaps]);

    const toEntityTypeDbName = useCallback((rawValue) => {
        const value = String(rawValue || '').trim();
        if (!value) return '';
        return entityTypeNameMaps.aliasToDb.get(value.toLowerCase()) || value;
    }, [entityTypeNameMaps]);

    const normalizeEntityTypeLabelArray = useCallback((rawValue) => {
        let values = [];
        if (Array.isArray(rawValue)) {
            values = rawValue;
        } else if (typeof rawValue === 'string') {
            const text = rawValue.trim();
            if (text.startsWith('[') && text.endsWith(']')) {
                try {
                    const parsed = JSON.parse(text);
                    values = Array.isArray(parsed) ? parsed : text.split(/[\n,;；]+/);
                } catch {
                    values = text.split(/[\n,;；]+/);
                }
            } else if (text) {
                values = text.split(/[\n,;；]+/);
            }
        } else if (rawValue && typeof rawValue === 'object') {
            values = Object.values(rawValue);
        }
        const mapped = values
            .map((item) => toEntityTypeLabel(item))
            .filter(Boolean);
        return Array.from(new Set(mapped.map((item) => String(item || '').trim()).filter(Boolean)));
    }, [toEntityTypeLabel]);

    const structuredTableOptions = Array.isArray(entityBindingOptions?.tables)
        ? entityBindingOptions.tables
            .map((item) => String(item || '').trim())
            .filter(Boolean)
        : [];
    const markdownDocOptions = Array.isArray(entityBindingOptions?.markdown_docs)
        ? entityBindingOptions.markdown_docs
            .map((item) => ({
                id: Number(item?.id),
                name: String(item?.name || '').trim(),
            }))
            .filter((item) => Number.isFinite(item.id) && item.id > 0 && item.name)
        : [];
    const filteredMarkdownDocOptions = (() => {
        const keyword = String(entityBindingDocQuery || '').trim().toLowerCase();
        if (!keyword) return markdownDocOptions;
        return markdownDocOptions.filter((item) => String(item?.name || '').toLowerCase().includes(keyword));
    })();
    const filteredEntityBindingTableColumns = (() => {
        const keyword = String(entityBindingColumnQuery || '').trim().toLowerCase();
        if (!keyword) return entityBindingTableColumns;
        return entityBindingTableColumns.filter((column) => String(column || '').toLowerCase().includes(keyword));
    })();
    const hasEntityBindingAttributes = Array.isArray(entityBindingDraft?.attributes)
        && entityBindingDraft.attributes.some((item) => Boolean(String(item || '').trim()));
    const formatExtractElapsed = (seconds) => {
        const total = Math.max(0, Number(seconds) || 0);
        const minute = Math.floor(total / 60);
        const second = total % 60;
        return `${String(minute).padStart(2, '0')}:${String(second).padStart(2, '0')}`;
    };
    const stopEntityExtractDialog = useCallback(() => {
        setEntityExtractDialogOpen(false);
        setEntityExtractStartedAt(0);
        setEntityExtractElapsedSeconds(0);
        setEntityExtractEntityName('');
        setEntityExtractDocNames([]);
        setEntityExtractAttributes([]);
    }, []);

    useEffect(() => {
        if (!entityExtractDialogOpen || !entityExtractStartedAt) {
            setEntityExtractElapsedSeconds(0);
            return undefined;
        }
        const tick = () => {
            const elapsed = Math.floor((Date.now() - entityExtractStartedAt) / 1000);
            setEntityExtractElapsedSeconds(elapsed > 0 ? elapsed : 0);
        };
        tick();
        const timer = window.setInterval(tick, 1000);
        return () => window.clearInterval(timer);
    }, [entityExtractDialogOpen, entityExtractStartedAt]);

    const filterEntityBindingTableByPrefix = useCallback((query, tableName) => {
        const q = String(query || '').trim().toLowerCase();
        const table = String(tableName || '').trim().toLowerCase();
        if (!q) return true;
        return table.startsWith(q);
    }, []);

    const renderEntityBindingTableItem = useCallback((tableName, { handleClick, modifiers }) => {
        if (!modifiers.matchesPredicate) return null;
        return (
            <MenuItem
                key={tableName}
                text={tableName}
                active={Boolean(modifiers.active)}
                onClick={handleClick}
            />
        );
    }, []);

    const hideEntityPlacementPreview = useCallback(() => {
        const previewEl = entityPlacementPreviewRef.current;
        if (!previewEl) return;
        previewEl.style.opacity = '0';
        previewEl.style.left = '-9999px';
        previewEl.style.top = '-9999px';
    }, []);

    const moveEntityPlacementPreview = useCallback((clientX, clientY) => {
        const previewEl = entityPlacementPreviewRef.current;
        const graphEl = containerRef.current;
        if (!previewEl || !graphEl) return;
        const rect = graphEl.getBoundingClientRect();
        const x = clientX - rect.left;
        const y = clientY - rect.top;
        previewEl.style.left = `${x}px`;
        previewEl.style.top = `${y}px`;
        previewEl.style.opacity = '1';
    }, []);

    useEffect(() => {
        if (addMode !== 'entity') {
            previewScreenRef.current = null;
            hideEntityPlacementPreview();
            return;
        }
        const graphEl = containerRef.current;
        if (!graphEl) return;
        const rect = graphEl.getBoundingClientRect();
        moveEntityPlacementPreview(rect.left + rect.width / 2, rect.top + rect.height / 2);
    }, [addMode, hideEntityPlacementPreview, moveEntityPlacementPreview]);

    useEffect(() => {
        const mountEl = threeContainerRef.current;
        if (!mountEl) return undefined;

        while (mountEl.firstChild) {
            mountEl.removeChild(mountEl.firstChild);
        }

        const width = Math.max(320, mountEl.clientWidth || 1200);
        const height = Math.max(320, mountEl.clientHeight || 720);

        const scene = new THREE.Scene();
        scene.background = new THREE.Color('#FFFFFF');

        const camera = new THREE.OrthographicCamera(
            -width / 2,
            width / 2,
            height / 2,
            -height / 2,
            0.1,
            5000
        );
        camera.position.set(0, 0, 1200);
        camera.lookAt(0, 0, 0);

        const renderer = new THREE.WebGLRenderer({ antialias: true, alpha: false });
        renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
        renderer.setSize(width, height);
        renderer.outputColorSpace = THREE.SRGBColorSpace;
        mountEl.appendChild(renderer.domElement);

        const worldGroup = new THREE.Group();
        scene.add(worldGroup);

        const gridGroup = new THREE.Group();
        worldGroup.add(gridGroup);

        const graphGroup = new THREE.Group();
        worldGroup.add(graphGroup);

        const GRID_STEP = 40;
        const GRID_EXTENT = 4000;
        const majorStep = GRID_STEP * 5;
        const minorPoints = [];
        const majorPoints = [];
        for (let value = -GRID_EXTENT; value <= GRID_EXTENT; value += GRID_STEP) {
            const target = Math.abs(value % majorStep) < 1e-6 ? majorPoints : minorPoints;
            target.push(
                new THREE.Vector3(value, -GRID_EXTENT, -10),
                new THREE.Vector3(value, GRID_EXTENT, -10),
                new THREE.Vector3(-GRID_EXTENT, value, -10),
                new THREE.Vector3(GRID_EXTENT, value, -10)
            );
        }

        const minorGeometry = new THREE.BufferGeometry().setFromPoints(minorPoints);
        const majorGeometry = new THREE.BufferGeometry().setFromPoints(majorPoints);
        const minorGrid = new THREE.LineSegments(
            minorGeometry,
            new THREE.LineBasicMaterial({ color: '#E7EDF6', transparent: true, opacity: 0.9 })
        );
        const majorGrid = new THREE.LineSegments(
            majorGeometry,
            new THREE.LineBasicMaterial({ color: '#D4DEEC', transparent: true, opacity: 0.96 })
        );
        gridGroup.add(minorGrid);
        gridGroup.add(majorGrid);

        const NODE_VISUAL_RADIUS = GRAPH_NODE_VISUAL_RADIUS;
        const EDGE_BASE_COLOR = new THREE.Color(RELATION_EDGE_COLOR);
        const EDGE_ACTIVE_COLOR = new THREE.Color(RELATION_EDGE_ACTIVE_COLOR);
        const ARROW_LENGTH = GRAPH_ARROW_LENGTH;
        const ARROW_HEAD_LENGTH = GRAPH_ARROW_HEAD_LENGTH;
        const ARROW_HEAD_WIDTH = 5;

        const createCircleOutline = (radius, segments = 40) => {
            const points = [];
            for (let i = 0; i < segments; i += 1) {
                const angle = (i / segments) * Math.PI * 2;
                points.push(new THREE.Vector3(Math.cos(angle) * radius, Math.sin(angle) * radius, 0));
            }
            return new THREE.BufferGeometry().setFromPoints(points);
        };

        const drawCanvasRoundedRect = (ctx, x, y, w, h, r) => {
            ctx.beginPath();
            ctx.moveTo(x + r, y);
            ctx.lineTo(x + w - r, y);
            ctx.quadraticCurveTo(x + w, y, x + w, y + r);
            ctx.lineTo(x + w, y + h - r);
            ctx.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
            ctx.lineTo(x + r, y + h);
            ctx.quadraticCurveTo(x, y + h, x, y + h - r);
            ctx.lineTo(x, y + r);
            ctx.quadraticCurveTo(x, y, x + r, y);
            ctx.closePath();
        };

        const createTextSprite = (text, options = {}) => {
            const safeText = String(text || '');
            const fontSize = options.fontSize || 24;
            const fontWeight = options.fontWeight || 600;
            const paddingX = options.paddingX ?? 10;
            const paddingY = options.paddingY ?? 6;
            const backgroundColor = options.backgroundColor || null;
            const borderColor = options.borderColor || null;
            const borderRadius = options.borderRadius ?? 7;
            const textColor = options.textColor || '#1F2937';
            const worldScale = options.worldScale || 0.24;
            const shadowColor = options.shadowColor || 'transparent';
            const shadowBlur = options.shadowBlur || 0;
            const shadowOffsetY = options.shadowOffsetY || 0;
            const textStrokeColor = options.textStrokeColor || '';
            const textStrokeWidth = options.textStrokeWidth || 0;
            const fontFamily = options.fontFamily || LABEL_FONT_FAMILY;

            const canvas = document.createElement('canvas');
            const ctx = canvas.getContext('2d');
            if (!ctx) return null;

            ctx.font = `${fontWeight} ${fontSize}px ${fontFamily}`;
            const textWidth = Math.ceil(ctx.measureText(safeText).width);
            const widthPx = Math.max(36, textWidth + paddingX * 2);
            const heightPx = Math.max(24, Math.ceil(fontSize + paddingY * 2));
            canvas.width = widthPx;
            canvas.height = heightPx;

            ctx.font = `${fontWeight} ${fontSize}px ${fontFamily}`;
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            ctx.clearRect(0, 0, widthPx, heightPx);

            if (backgroundColor) {
                if (shadowBlur > 0) {
                    ctx.shadowColor = shadowColor;
                    ctx.shadowBlur = shadowBlur;
                    ctx.shadowOffsetY = shadowOffsetY;
                }
                drawCanvasRoundedRect(ctx, 0.5, 0.5, widthPx - 1, heightPx - 1, borderRadius);
                ctx.fillStyle = backgroundColor;
                ctx.fill();
                if (borderColor) {
                    ctx.strokeStyle = borderColor;
                    ctx.lineWidth = 1;
                    ctx.stroke();
                }
                if (shadowBlur > 0) {
                    ctx.shadowColor = 'transparent';
                    ctx.shadowBlur = 0;
                    ctx.shadowOffsetY = 0;
                }
            }

            if (textStrokeColor && textStrokeWidth > 0) {
                ctx.strokeStyle = textStrokeColor;
                ctx.lineWidth = textStrokeWidth;
                ctx.lineJoin = 'round';
                ctx.lineCap = 'round';
                ctx.strokeText(safeText, widthPx / 2, heightPx / 2 + 0.5);
            }

            ctx.fillStyle = textColor;
            ctx.fillText(safeText, widthPx / 2, heightPx / 2 + 0.5);

            const texture = new THREE.CanvasTexture(canvas);
            texture.needsUpdate = true;
            texture.minFilter = THREE.LinearFilter;
            texture.magFilter = THREE.LinearFilter;

            const material = new THREE.SpriteMaterial({
                map: texture,
                transparent: true,
                depthTest: false,
                depthWrite: false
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

        const nodeGeometry = new THREE.CircleGeometry(NODE_VISUAL_RADIUS, 40);
        const nodeBorderGeometry = createCircleOutline(NODE_VISUAL_RADIUS);
        const nodeFocusGeometry = createCircleOutline(NODE_VISUAL_RADIUS + 4.5);
        const relationFocusGeometry = new THREE.PlaneGeometry(1, 1);

        const nodeViews = new Map();
        const relationViews = new Map();

        const removeNodeView = (entityId) => {
            const view = nodeViews.get(entityId);
            if (!view) return;
            disposeSprite(view.label);
            view.fill.material?.dispose?.();
            view.border.material?.dispose?.();
            view.focus.material?.dispose?.();
            graphGroup.remove(view.group);
            nodeViews.delete(entityId);
        };

        const removeRelationView = (relationId) => {
            const view = relationViews.get(relationId);
            if (!view) return;
            disposeSprite(view.label);
            view.focusStrip.material?.dispose?.();
            view.line.geometry?.dispose?.();
            view.line.material?.dispose?.();
            if (view.arrow?.line?.material) view.arrow.line.material.dispose();
            if (view.arrow?.cone?.material) view.arrow.cone.material.dispose();
            graphGroup.remove(view.focusStrip);
            graphGroup.remove(view.line);
            graphGroup.remove(view.arrow);
            graphGroup.remove(view.label);
            relationViews.delete(relationId);
        };

        const ensureNodeView = (entity, preset) => {
            const existing = nodeViews.get(entity.id);
            if (existing) return existing;

            const group = new THREE.Group();
            const baseColor = new THREE.Color(entity?.color || '#5DAEFF');
            const fillColor = baseColor.clone().lerp(new THREE.Color('#FFFFFF'), 0.84);
            const fill = new THREE.Mesh(
                nodeGeometry,
                new THREE.MeshBasicMaterial({ color: fillColor })
            );
            fill.position.set(0, 0, 0);
            group.add(fill);

            const border = new THREE.LineLoop(
                nodeBorderGeometry,
                new THREE.LineBasicMaterial({ color: baseColor })
            );
            border.position.set(0, 0, 1);
            group.add(border);

            const focus = new THREE.LineLoop(
                nodeFocusGeometry,
                new THREE.LineBasicMaterial({ color: '#3E9AFE', transparent: true, opacity: 1 })
            );
            focus.visible = false;
            focus.position.set(0, 0, 2);
            group.add(focus);

            const label = createTextSprite(entity?.name || '', {
                fontSize: preset.nodeFontSize,
                fontWeight: 600,
                textColor: '#111111',
                textStrokeColor: 'rgba(255,255,255,0.92)',
                textStrokeWidth: 4,
                worldScale: preset.nodeWorldScale
            });
            if (label) {
                label.position.set(0, NODE_VISUAL_RADIUS + preset.nodeOffset, 4);
                group.add(label);
            }

            graphGroup.add(group);
            const view = {
                group,
                fill,
                border,
                focus,
                label,
                labelText: String(entity?.name || '')
            };
            nodeViews.set(entity.id, view);
            return view;
        };

        const ensureRelationView = (relation, preset) => {
            const existing = relationViews.get(relation.id);
            if (existing) return existing;

            const focusStrip = new THREE.Mesh(
                relationFocusGeometry,
                new THREE.MeshBasicMaterial({
                    color: '#9ACBFF',
                    transparent: true,
                    opacity: 0,
                    depthWrite: false
                })
            );
            focusStrip.position.set(0, 0, -3.35);
            focusStrip.renderOrder = 1;
            focusStrip.visible = false;

            const geometry = new THREE.BufferGeometry();
            geometry.setAttribute('position', new THREE.Float32BufferAttribute([0, 0, 0, 0, 0, 0], 3));
            const line = new THREE.Line(
                geometry,
                new THREE.LineBasicMaterial({ color: EDGE_BASE_COLOR, transparent: true, opacity: 0.9 })
            );
            line.position.set(0, 0, -3);
            line.renderOrder = 2;

            const arrow = new THREE.ArrowHelper(
                new THREE.Vector3(1, 0, 0),
                new THREE.Vector3(0, 0, -3),
                14,
                EDGE_BASE_COLOR.getHex(),
                8,
                5
            );
            if (arrow.line?.material) {
                arrow.line.material.transparent = true;
                arrow.line.material.opacity = 0.75;
            }
            if (arrow.cone?.material) {
                arrow.cone.material.transparent = true;
                arrow.cone.material.opacity = 0.9;
            }

            const relationLabel = getRelationDisplayName(relation);
            const label = createTextSprite(relationLabel || '关系', {
                fontSize: preset.relationFontSize,
                fontWeight: 650,
                textColor: '#111111',
                backgroundColor: '#FFFFFF',
                borderColor: '#5F9FDF',
                borderRadius: 8,
                paddingX: preset.relationPaddingX,
                paddingY: preset.relationPaddingY,
                worldScale: preset.relationWorldScale,
                shadowColor: 'rgba(13, 38, 66, 0.22)',
                shadowBlur: 5,
                shadowOffsetY: 1
            });
            if (label) {
                label.position.set(0, 0, 5);
            }

            graphGroup.add(focusStrip);
            graphGroup.add(line);
            graphGroup.add(arrow);
            if (label) graphGroup.add(label);

            const view = {
                focusStrip,
                line,
                arrow,
                label,
                labelText: String(relationLabel || '')
            };
            relationViews.set(relation.id, view);
            return view;
        };

        const syncGraph = () => {
            const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
            const selectedEntityId = selectedEntityRef.current;
            const selectedRelationId = selectedRelationRef.current;
            const currentAddMode = addModeRef.current;
            const currentRelationSourceId = relationSourceRef.current;
            const preset = FIXED_LABEL_PRESET;
            const entityList = entitiesRef.current || [];
            const relationList = relationsRef.current || [];
            const entityMap = new Map(entityList.map((item) => [item.id, item]));

            const latestEntityIds = new Set(entityMap.keys());
            Array.from(nodeViews.keys()).forEach((id) => {
                if (!latestEntityIds.has(id)) removeNodeView(id);
            });

            entityList.forEach((entity) => {
                const view = ensureNodeView(entity, preset);
                const baseColor = new THREE.Color(entity?.color || '#5DAEFF');
                const fillColor = baseColor.clone().lerp(new THREE.Color('#FFFFFF'), 0.84);
                const x = Number.isFinite(entity?.x) ? Number(entity.x) : 0;
                const y = Number.isFinite(entity?.y) ? -Number(entity.y) : 0;

                view.group.position.set(x, y, 0);
                view.fill.material.color.copy(fillColor);
                view.border.material.color.copy(baseColor);
                view.group.scale.set(1, 1, 1);

                const isSelected = selectedEntityId === entity.id;
                const isRelationSource = currentAddMode === 'relation' && currentRelationSourceId === entity.id;
                view.focus.visible = isSelected || isRelationSource;
                if (isRelationSource) {
                    view.focus.material.color.copy(new THREE.Color('#F59E0B'));
                    view.focus.material.opacity = 0.98;
                    view.border.material.color.copy(new THREE.Color('#D97706'));
                    view.fill.material.color.copy(baseColor.clone().lerp(new THREE.Color('#FFF5E6'), 0.62));
                    view.group.scale.set(1.08, 1.08, 1);
                } else if (isSelected) {
                    view.focus.material.color.copy(new THREE.Color('#238BFF'));
                    view.focus.material.opacity = 1;
                    view.border.material.color.copy(new THREE.Color('#238BFF'));
                }

                const nextLabel = String(entity?.name || '');
                if (view.labelText !== nextLabel) {
                    if (view.label) {
                        view.group.remove(view.label);
                        disposeSprite(view.label);
                    }
                    view.label = createTextSprite(nextLabel, {
                        fontSize: preset.nodeFontSize,
                        fontWeight: 600,
                        textColor: '#111111',
                        textStrokeColor: 'rgba(255,255,255,0.92)',
                        textStrokeWidth: 4,
                        worldScale: preset.nodeWorldScale
                    });
                    if (view.label) {
                        view.label.position.set(0, NODE_VISUAL_RADIUS + preset.nodeOffset, 4);
                        view.group.add(view.label);
                    }
                    view.labelText = nextLabel;
                }

                if (view.label) {
                    view.label.visible = currentZoom >= preset.nodeMinZoom;
                }
            });

            const latestRelationIds = new Set();
            relationList.forEach((relation) => {
                if (entityMap.has(relation.source) && entityMap.has(relation.target)) {
                    latestRelationIds.add(relation.id);
                }
            });
            Array.from(relationViews.keys()).forEach((id) => {
                if (!latestRelationIds.has(id)) removeRelationView(id);
            });

            relationList.forEach((relation) => {
                const source = entityMap.get(relation.source);
                const target = entityMap.get(relation.target);
                if (!source || !target) return;

                const view = ensureRelationView(relation, preset);
                const sx = Number.isFinite(source?.x) ? Number(source.x) : 0;
                const sy = Number.isFinite(source?.y) ? -Number(source.y) : 0;
                const tx = Number.isFinite(target?.x) ? Number(target.x) : 0;
                const ty = Number.isFinite(target?.y) ? -Number(target.y) : 0;

                const dx = tx - sx;
                const dy = ty - sy;
                const distance = Math.sqrt(dx * dx + dy * dy) || 1;
                const dirX = dx / distance;
                const dirY = dy / distance;
                const startX = sx + dirX * (NODE_VISUAL_RADIUS + GRAPH_EDGE_START_PADDING);
                const startY = sy + dirY * (NODE_VISUAL_RADIUS + GRAPH_EDGE_START_PADDING);
                const targetTipX = tx - dirX * NODE_VISUAL_RADIUS;
                const targetTipY = ty - dirY * NODE_VISUAL_RADIUS;
                const isSelected = selectedRelationId === relation.id;
                const arrowLength = isSelected ? (ARROW_LENGTH + 1.5) : ARROW_LENGTH;
                const arrowHeadLength = isSelected ? (ARROW_HEAD_LENGTH + 1.2) : ARROW_HEAD_LENGTH;
                const arrowHeadWidth = isSelected ? (ARROW_HEAD_WIDTH + 1.0) : ARROW_HEAD_WIDTH;
                const endX = targetTipX - dirX * arrowHeadLength;
                const endY = targetTipY - dirY * arrowHeadLength;

                const pos = view.line.geometry.attributes.position.array;
                pos[0] = startX;
                pos[1] = startY;
                pos[2] = 0;
                pos[3] = endX;
                pos[4] = endY;
                pos[5] = 0;
                view.line.geometry.attributes.position.needsUpdate = true;
                view.line.geometry.computeBoundingSphere();

                const baseEdgeColor = new THREE.Color(RELATION_EDGE_COLOR);
                const edgeColor = isSelected ? EDGE_ACTIVE_COLOR : baseEdgeColor;
                view.line.material.color.copy(edgeColor);
                view.line.material.opacity = isSelected ? 1 : 0.86;
                view.arrow.setColor(edgeColor);

                const midX = (startX + endX) / 2;
                const midY = (startY + endY) / 2;
                const edgeAngle = Math.atan2(endY - startY, endX - startX);
                view.focusStrip.visible = isSelected;
                if (isSelected) {
                    view.focusStrip.position.set(midX, midY, -3.35);
                    view.focusStrip.rotation.z = edgeAngle;
                    view.focusStrip.scale.set(Math.max(22, distance - NODE_VISUAL_RADIUS * 2), 9.5, 1);
                    view.focusStrip.material.opacity = 0.42;
                }

                if (view.arrow.line?.material) {
                    view.arrow.line.material.opacity = isSelected ? 1 : 0.75;
                }
                if (view.arrow.cone?.material) {
                    view.arrow.cone.material.opacity = isSelected ? 1 : 0.9;
                }

                view.arrow.position.set(targetTipX - dirX * arrowLength, targetTipY - dirY * arrowLength, -3);
                view.arrow.setDirection(new THREE.Vector3(dirX, dirY, 0));
                view.arrow.setLength(arrowLength, arrowHeadLength, arrowHeadWidth);

                const normalX = -dirY;
                const normalY = dirX;
                const labelOffset = GRAPH_RELATION_LABEL_OFFSET;
                if (view.label) {
                    view.label.position.set(
                        midX + normalX * labelOffset,
                        midY + normalY * labelOffset,
                        5
                    );
                    view.label.material.opacity = isSelected ? 1 : 0.95;
                }

                const nextLabel = String(getRelationDisplayName(relation) || '关系');
                if (view.labelText !== nextLabel) {
                    if (view.label) {
                        graphGroup.remove(view.label);
                        disposeSprite(view.label);
                    }
                    view.label = createTextSprite(nextLabel, {
                        fontSize: preset.relationFontSize,
                        fontWeight: 650,
                        textColor: '#111111',
                        backgroundColor: '#FFFFFF',
                        borderColor: '#5F9FDF',
                        borderRadius: 8,
                        paddingX: preset.relationPaddingX,
                        paddingY: preset.relationPaddingY,
                        worldScale: preset.relationWorldScale,
                        shadowColor: 'rgba(13, 38, 66, 0.22)',
                        shadowBlur: 5,
                        shadowOffsetY: 1
                    });
                    if (view.label) {
                        view.label.position.set(
                            midX + normalX * labelOffset,
                            midY + normalY * labelOffset,
                            5
                        );
                        graphGroup.add(view.label);
                    }
                    view.labelText = nextLabel;
                }

                const shouldShowLabel = currentZoom >= preset.relationMinZoom && distance >= NODE_VISUAL_RADIUS * 3.5;
                if (view.label) view.label.visible = shouldShowLabel;
            });
        };

        const onResize = () => {
            if (!threeContainerRef.current) return;
            const w = Math.max(320, threeContainerRef.current.clientWidth || 1200);
            const h = Math.max(320, threeContainerRef.current.clientHeight || 720);
            camera.left = -w / 2;
            camera.right = w / 2;
            camera.top = h / 2;
            camera.bottom = -h / 2;
            camera.updateProjectionMatrix();
            renderer.setSize(w, h);
        };
        window.addEventListener('resize', onResize);

        let frameId = 0;
        const animate = () => {
            frameId = requestAnimationFrame(animate);
            syncGraph();

            const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
            const currentPan = panRef.current || { x: 0, y: 0 };
            worldGroup.scale.set(currentZoom, currentZoom, 1);
            worldGroup.position.set((currentPan.x || 0) * currentZoom, -(currentPan.y || 0) * currentZoom, 0);
            renderer.render(scene, camera);
        };
        animate();

        return () => {
            cancelAnimationFrame(frameId);
            window.removeEventListener('resize', onResize);

            Array.from(relationViews.keys()).forEach(removeRelationView);
            Array.from(nodeViews.keys()).forEach(removeNodeView);
            nodeGeometry.dispose();
            nodeBorderGeometry.dispose();
            nodeFocusGeometry.dispose();
            relationFocusGeometry.dispose();
            minorGeometry.dispose();
            majorGeometry.dispose();
            minorGrid.material.dispose();
            majorGrid.material.dispose();

            renderer.dispose();
            while (mountEl.firstChild) {
                mountEl.removeChild(mountEl.firstChild);
            }
        };
    }, []);

    const showToast = (message, intent = Intent.SUCCESS) => {
        showAppToast({ message, intent, icon: intent === Intent.SUCCESS ? "tick" : "error" });
    };

    const closeRelationCreateDialog = useCallback(() => {
        setRelationCreateDialogOpen(false);
        setRelationCreateDraft(buildRelationCreateDraft());
        setRelationCreateSubmitting(false);
    }, []);

    const openRelationCreateDialog = useCallback((sourceId, targetId) => {
        const source = String(sourceId || '').trim();
        const target = String(targetId || '').trim();
        if (!source || !target || source === target) return;
        setRelationCreateDraft(buildRelationCreateDraft(source, target));
        setRelationCreateSubmitting(false);
        setRelationCreateDialogOpen(true);
    }, []);

    const extractRelationTypeFromLlmOutput = useCallback((rawContent, fallbackDisplayName = '') => {
        let content = String(rawContent || '').trim();
        if (!content) {
            return translateRelationDisplayNameToRelationType(fallbackDisplayName);
        }
        content = content
            .replace(/^```(?:json|text)?\s*/i, '')
            .replace(/```$/i, '')
            .trim();

        let candidate = content;
        try {
            const parsed = JSON.parse(content);
            if (Array.isArray(parsed)) {
                candidate = parsed.find((item) => typeof item === 'string' && item.trim()) || '';
            } else if (parsed && typeof parsed === 'object') {
                candidate = parsed.relation_type || parsed.relationType || parsed.binding_name || parsed.name || '';
            }
        } catch {
            // ignore JSON parse error
        }

        candidate = String(candidate || '').trim();
        if (candidate.includes('\n')) {
            candidate = candidate.split('\n').map((line) => line.trim()).find(Boolean) || '';
        }
        const normalized = ensureRelationTypeFormat(
            candidate,
            translateRelationDisplayNameToRelationType(fallbackDisplayName)
        );
        return normalized || 'related_to';
    }, []);

    const requestRelationTypeByLlm = useCallback(async (displayName) => {
        const systemPrompt = [
            '你是知识图谱建模助手。',
            '任务：把“关系显示名称”翻译成英文绑定关系名称。',
            '要求：',
            '1) 只输出 JSON，不要额外解释。',
            '2) JSON 格式固定为 {"relation_type":"xx_xx"}。',
            '3) relation_type 必须是小写英文 snake_case，格式如 xx_xx。',
            '4) 只允许包含 a-z 和下划线。'
        ].join('\n');
        const userPrompt = `关系显示名称：${String(displayName || '').trim()}`;
        const resp = await authFetch(`${API_BASE_URL}/api/ai/optimize`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                messages: [
                    { role: 'system', content: systemPrompt },
                    { role: 'user', content: userPrompt }
                ],
                temperature: 0,
                max_tokens: 120,
                stream: false
            })
        });
        if (!resp.ok) {
            let detail = '';
            try {
                detail = await resp.text();
            } catch {
                // ignore
            }
            throw new Error(detail || `LLM 翻译请求失败(${resp.status})`);
        }
        const data = await resp.json();
        const content = String(data?.choices?.[0]?.message?.content || '').trim();
        if (!content) {
            throw new Error('LLM 未返回翻译结果');
        }
        return extractRelationTypeFromLlmOutput(content, displayName);
    }, [extractRelationTypeFromLlmOutput]);

    const handleConfirmRelationCreate = async () => {
        if (relationCreateSubmitting) return;
        const source = String(relationCreateDraft?.source || '').trim();
        const target = String(relationCreateDraft?.target || '').trim();
        const displayName = String(relationCreateDraft?.name || '').trim();
        if (!source || !target || source === target) {
            showToast('请选择有效的源实体和目标实体', Intent.DANGER);
            return;
        }
        if (!displayName) {
            showToast('关系显示名称不能为空', Intent.DANGER);
            return;
        }
        const entityIdSet = new Set((entitiesRef.current || []).map((item) => String(item?.id || '').trim()));
        if (!entityIdSet.has(source) || !entityIdSet.has(target)) {
            showToast('源实体或目标实体不存在，请重新选择', Intent.DANGER);
            closeRelationCreateDialog();
            return;
        }
        let relationType = '';
        setRelationCreateSubmitting(true);
        try {
            relationType = await requestRelationTypeByLlm(displayName);
        } catch (error) {
            relationType = translateRelationDisplayNameToRelationType(displayName);
            showAppToast({
                message: `LLM 翻译失败，已回退为 ${relationType}`,
                intent: Intent.WARNING,
                icon: 'warning-sign'
            });
        } finally {
            setRelationCreateSubmitting(false);
        }
        const newRelation = {
            id: `r${Date.now()}`,
            name: displayName,
            source,
            target,
            color: RELATION_EDGE_COLOR,
            relation_type: relationType,
            original_name: relationType,
            relation_family: 'owl:ObjectProperty',
            relation_semantics: 'static',
            is_action: false,
            action: ''
        };
        setRelations((prev) => [...prev, newRelation]);
        setSelectedRelation(newRelation.id);
        setSelectedEntity(null);
        closeRelationCreateDialog();
        showToast('关系已创建', Intent.SUCCESS);
    };

    const validateVersionName = (rawName) => {
        const name = (rawName || '').trim();
        if (!name) return '版本名称是必填项';
        if (name.length > VERSION_NAME_MAX_LEN) return `版本名称长度不能超过${VERSION_NAME_MAX_LEN}个字符`;
        if (!VERSION_NAME_REGEX.test(name)) {
            return '版本名称仅支持中文、英文、数字、空格、下划线(_)和短横线(-)，且必须以中文/英文/数字开头';
        }
        return '';
    };

    const getErrorDetail = useCallback(async (resp, fallback) => {
        try {
            const data = await resp.json();
            if (typeof data?.detail === 'string' && data.detail.trim()) {
                return data.detail.trim();
            }
        } catch {
            // ignore
        }
        return fallback;
    }, []);

    const fetchEntityCoreDetail = useCallback(async ({ kind, entityId = '', entityName = '' } = {}) => {
        const rawKind = String(kind || '').trim().toLowerCase();
        const normalizedKind = rawKind === 'action'
            ? 'action'
            : (rawKind === 'event'
                ? 'event'
                : (rawKind === 'logic' || rawKind === 'rule' ? 'logic' : ''));
        if (!normalizedKind) return null;

        const normalizedEntityId = String(entityId || '').trim();
        const normalizedEntityName = String(entityName || '').trim();
        if (!normalizedEntityId && !normalizedEntityName) return null;

        const params = new URLSearchParams();
        params.set('kind', normalizedKind);
        if (normalizedEntityId) params.set('entity_id', normalizedEntityId);
        if (normalizedEntityName) params.set('entity_name', normalizedEntityName);

        const resp = await authFetch(`${API_BASE_URL}/api/ontology/entity-core/detail?${params.toString()}`);
        if (resp.status === 404) return null;
        if (!resp.ok) {
            throw new Error(await getErrorDetail(resp, '读取核心记录失败'));
        }
        const payload = await resp.json();
        const data = payload?.data;
        if (!data || typeof data !== 'object') return null;
        return data;
    }, [getErrorDetail]);

    const loadEntityBindingOptions = useCallback(async (options = {}) => {
        const silent = Boolean(options?.silent);
        setEntityBindingOptionsLoading(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/entity-binding/options`);
            if (!resp.ok) {
                if (!silent) {
                    showToast(await getErrorDetail(resp, '加载实体绑定选项失败'), Intent.DANGER);
                }
                return;
            }
            const data = await resp.json();
            const tables = Array.isArray(data?.tables)
                ? data.tables.map((item) => String(item || '').trim()).filter(Boolean)
                : [];
            const markdownDocs = Array.isArray(data?.markdown_docs)
                ? data.markdown_docs
                    .map((item) => ({
                        id: Number(item?.id),
                        name: String(item?.name || '').trim(),
                    }))
                    .filter((item) => Number.isFinite(item.id) && item.id > 0 && item.name)
                : [];
            setEntityBindingOptions({
                tables,
                markdown_docs: markdownDocs,
            });
            setEntityBindingDraft((prev) => {
                if (String(prev?.source_table || '').trim() || tables.length === 0) return prev;
                return { ...prev, source_table: tables[0] };
            });
        } catch {
            if (!silent) {
                showToast('加载实体绑定选项失败', Intent.DANGER);
            }
        } finally {
            setEntityBindingOptionsLoading(false);
        }
    }, [getErrorDetail]);

    const fetchEntityBindingTableColumns = useCallback(async (tableName) => {
        const normalizedTable = String(tableName || '').trim();
        if (!normalizedTable) return [];
        const resp = await authFetch(`${API_BASE_URL}/api/tables/${encodeURIComponent(normalizedTable)}/preview`);
        if (!resp.ok) {
            throw new Error(await getErrorDetail(resp, '读取数据库表字段失败'));
        }
        const data = await resp.json();
        return normalizeProperties(Array.isArray(data?.columns) ? data.columns : []);
    }, [getErrorDetail]);

    const loadEntityBindingTableColumns = useCallback(async (tableName, options = {}) => {
        const normalizedTable = String(tableName || '').trim();
        const silent = Boolean(options?.silent);
        const keepSelection = Boolean(options?.keepSelection);
        if (!normalizedTable) {
            setEntityBindingTableColumns([]);
            setEntityBindingSelectedColumns([]);
            return [];
        }
        setEntityBindingColumnsLoading(true);
        try {
            const columns = await fetchEntityBindingTableColumns(normalizedTable);
            setEntityBindingTableColumns(columns);
            setEntityBindingSelectedColumns((prev) => {
                if (!keepSelection || prev.length === 0) return columns;
                const columnSet = new Set(columns.map((item) => String(item).toLowerCase()));
                const remained = prev.filter((item) => columnSet.has(String(item || '').toLowerCase()));
                return remained.length > 0 ? remained : columns;
            });
            return columns;
        } catch (error) {
            setEntityBindingTableColumns([]);
            setEntityBindingSelectedColumns([]);
            if (!silent) {
                const message = error instanceof Error ? error.message : '读取数据库表字段失败';
                showToast(message, Intent.DANGER);
            }
            return [];
        } finally {
            setEntityBindingColumnsLoading(false);
        }
    }, [fetchEntityBindingTableColumns]);

    useEffect(() => {
        loadEntityBindingOptions({ silent: true });
    }, [loadEntityBindingOptions]);

    useEffect(() => {
        if (!entityBindingDialogOpen) return;
        const sourceKind = String(entityBindingDraft?.source_kind || '').trim().toLowerCase();
        const sourceTable = String(entityBindingDraft?.source_table || '').trim();
        if (sourceKind !== 'structured') {
            setEntityBindingTableColumns([]);
            setEntityBindingSelectedColumns([]);
            return;
        }
        if (!sourceTable) {
            setEntityBindingTableColumns([]);
            setEntityBindingSelectedColumns([]);
            return;
        }
        loadEntityBindingTableColumns(sourceTable, { silent: true, keepSelection: true });
    }, [
        entityBindingDialogOpen,
        entityBindingDraft?.source_kind,
        entityBindingDraft?.source_table,
        loadEntityBindingTableColumns,
    ]);

    const closeEntityBindingDialog = useCallback(() => {
        if (entityBindingSubmitting) return;
        setEntityBindingDialogOpen(false);
        setEntityPendingPosition(null);
        setEntityBindingTableQuery('');
        setEntityBindingColumnQuery('');
        setEntityBindingTableColumns([]);
        setEntityBindingSelectedColumns([]);
        setEntityBindingDocQuery('');
        setEntityBindingAttributeInput('');
        setEntityBindingAttributeDescriptionInput('');
        setEntityBindingDraft(buildEntityBindingDraft(structuredTableOptions));
    }, [entityBindingSubmitting, structuredTableOptions]);

    const openEntityBindingDialog = useCallback((worldPos) => {
        const currentTables = structuredTableOptions;
        setEntityPendingPosition({
            x: Number(worldPos?.x) || 0,
            y: Number(worldPos?.y) || 0,
        });
        setEntityBindingTableQuery('');
        setEntityBindingColumnQuery('');
        setEntityBindingTableColumns([]);
        setEntityBindingSelectedColumns([]);
        setEntityBindingDocQuery('');
        setEntityBindingAttributeInput('');
        setEntityBindingAttributeDescriptionInput('');
        setEntityBindingDraft(buildEntityBindingDraft(currentTables));
        setEntityBindingDialogOpen(true);
        if (!entityBindingOptionsLoading) {
            loadEntityBindingOptions({ silent: false });
        }
    }, [structuredTableOptions, loadEntityBindingOptions, entityBindingOptionsLoading]);

    const toggleEntityBindingDoc = (docId) => {
        const normalizedDocId = Number(docId);
        if (!Number.isFinite(normalizedDocId) || normalizedDocId <= 0) return;
        setEntityBindingDraft((prev) => {
            const selected = Array.isArray(prev?.source_doc_ids)
                ? prev.source_doc_ids.map((item) => Number(item)).filter((item) => Number.isFinite(item) && item > 0)
                : [];
            const hasSelected = selected.includes(normalizedDocId);
            const nextDocIds = hasSelected
                ? selected.filter((item) => item !== normalizedDocId)
                : [...selected, normalizedDocId];
            return {
                ...prev,
                source_doc_ids: nextDocIds,
            };
        });
    };

    const toggleEntityBindingColumn = useCallback((columnName) => {
        const normalized = String(columnName || '').trim();
        if (!normalized) return;
        setEntityBindingSelectedColumns((prev) => {
            const hasSelected = prev.some((item) => String(item || '').trim() === normalized);
            if (hasSelected) {
                return prev.filter((item) => String(item || '').trim() !== normalized);
            }
            return [...prev, normalized];
        });
    }, []);

    const selectAllEntityBindingColumns = useCallback(() => {
        setEntityBindingSelectedColumns([...entityBindingTableColumns]);
    }, [entityBindingTableColumns]);

    const clearEntityBindingColumns = useCallback(() => {
        setEntityBindingSelectedColumns([]);
    }, []);

    const addEntityBindingAttribute = useCallback(() => {
        const nextAttr = String(entityBindingAttributeInput || '').trim();
        const nextDescription = String(entityBindingAttributeDescriptionInput || '');
        if (!nextAttr) return;
        setEntityBindingDraft((prev) => {
            const current = Array.isArray(prev?.attributes) ? prev.attributes : [];
            const currentDescriptions = (
                prev?.attribute_descriptions
                && typeof prev.attribute_descriptions === 'object'
                && !Array.isArray(prev.attribute_descriptions)
            )
                ? prev.attribute_descriptions
                : {};
            const nextDescriptions = { ...currentDescriptions };
            if (nextDescription.trim()) {
                nextDescriptions[nextAttr] = nextDescription;
            } else {
                delete nextDescriptions[nextAttr];
            }
            if (current.includes(nextAttr)) {
                return {
                    ...prev,
                    attribute_descriptions: nextDescriptions,
                };
            }
            return {
                ...prev,
                attributes: [...current, nextAttr],
                attribute_descriptions: nextDescriptions,
            };
        });
        setEntityBindingAttributeInput('');
        setEntityBindingAttributeDescriptionInput('');
    }, [entityBindingAttributeDescriptionInput, entityBindingAttributeInput]);

    const removeEntityBindingAttribute = useCallback((attr) => {
        const target = String(attr || '').trim();
        if (!target) return;
        setEntityBindingDraft((prev) => {
            const current = Array.isArray(prev?.attributes) ? prev.attributes : [];
            const currentDescriptions = (
                prev?.attribute_descriptions
                && typeof prev.attribute_descriptions === 'object'
                && !Array.isArray(prev.attribute_descriptions)
            )
                ? prev.attribute_descriptions
                : {};
            const nextDescriptions = { ...currentDescriptions };
            delete nextDescriptions[target];
            return {
                ...prev,
                attributes: current.filter((item) => String(item || '').trim() !== target),
                attribute_descriptions: nextDescriptions,
            };
        });
    }, []);

    const updateEntityBindingAttributeDescription = useCallback((attr, description) => {
        const target = String(attr || '').trim();
        if (!target) return;
        const nextDescription = String(description || '');
        setEntityBindingDraft((prev) => {
            const currentDescriptions = (
                prev?.attribute_descriptions
                && typeof prev.attribute_descriptions === 'object'
                && !Array.isArray(prev.attribute_descriptions)
            )
                ? prev.attribute_descriptions
                : {};
            const nextDescriptions = { ...currentDescriptions };
            if (nextDescription.trim()) {
                nextDescriptions[target] = nextDescription;
            } else {
                delete nextDescriptions[target];
            }
            return {
                ...prev,
                attribute_descriptions: nextDescriptions,
            };
        });
    }, []);

    const hasDuplicateEntityTypeName = useCallback((candidateName, excludeEntityId = '') => {
        const normalized = String(candidateName || '').trim().toLowerCase();
        if (!normalized) return false;
        const excludeId = String(excludeEntityId || '').trim();
        return entities.some((item) => {
            if (!item || typeof item !== 'object') return false;
            const entityId = String(item?.id || '').trim();
            if (excludeId && entityId === excludeId) return false;
            const entityName = String(item?.name || item?.display_name_zh || '').trim().toLowerCase();
            return entityName === normalized;
        });
    }, [entities]);

    const handleConfirmEntityBinding = async () => {
        const pendingPosition = entityPendingPosition;
        if (!pendingPosition) {
            showToast('未找到实体放置位置，请重新点击画布', Intent.DANGER);
            return;
        }

        const name = String(entityBindingDraft?.name || '').trim();
        if (!name) {
            showToast('请输入实体类型名称', Intent.DANGER);
            return;
        }
        if (hasDuplicateEntityTypeName(name)) {
            showToast('实体类型名称已存在，请重新命名', Intent.DANGER);
            return;
        }

        const sourceKind = String(entityBindingDraft?.source_kind || 'structured').trim().toLowerCase();
        if (sourceKind === 'structured') {
            const sourceTable = String(entityBindingDraft?.source_table || '').trim();
            if (!sourceTable) {
                showToast('请选择数据库表', Intent.DANGER);
                return;
            }
            setEntityBindingSubmitting(true);
            try {
                let tableColumns = Array.isArray(entityBindingTableColumns)
                    ? normalizeProperties(entityBindingTableColumns)
                    : [];
                if (tableColumns.length === 0) {
                    tableColumns = await loadEntityBindingTableColumns(sourceTable, { silent: false, keepSelection: true });
                }
                if (tableColumns.length === 0) {
                    showToast('当前数据库表无可用字段', Intent.DANGER);
                    return;
                }
                const tableColumnSet = new Set(tableColumns.map((item) => String(item).toLowerCase()));
                const selectedColumns = normalizeProperties(
                    Array.isArray(entityBindingSelectedColumns) ? entityBindingSelectedColumns : []
                ).filter((item) => tableColumnSet.has(String(item).toLowerCase()));
                if (selectedColumns.length === 0) {
                    showToast('请至少选择一个字段', Intent.DANGER);
                    return;
                }

                const newEntity = normalizeEntityForRender(
                    {
                        id: `e${Date.now()}`,
                        name,
                        display_name_zh: name,
                        source_table: sourceTable,
                        original_name: sourceTable,
                        source_type: 'structured',
                        class_kind: 'entity',
                        type: 'class',
                        color: getRandomColor(),
                        properties: selectedColumns,
                        x: pendingPosition.x,
                        y: pendingPosition.y,
                        vx: 0,
                        vy: 0,
                    },
                    entities.length,
                );
                setEntities((prev) => [...prev, newEntity]);
                setSelectedEntity(newEntity.id);
                setSelectedRelation(null);
                setEntityBindingDialogOpen(false);
                setEntityPendingPosition(null);
                setEntityBindingTableQuery('');
                setEntityBindingColumnQuery('');
                setEntityBindingTableColumns([]);
                setEntityBindingSelectedColumns([]);
                setEntityBindingAttributeDescriptionInput('');
                setEntityBindingDraft(buildEntityBindingDraft(structuredTableOptions));
                showToast(`实体类型已添加，并同步读取${selectedColumns.length}个属性`, Intent.SUCCESS);
            } catch {
                showToast('读取数据库表属性失败', Intent.DANGER);
            } finally {
                setEntityBindingSubmitting(false);
                stopEntityExtractDialog();
            }
            return;
        }

        const sourceDocIds = Array.isArray(entityBindingDraft?.source_doc_ids)
            ? entityBindingDraft.source_doc_ids
                .map((item) => Number(item))
                .filter((item) => Number.isFinite(item) && item > 0)
            : [];
        const uniqSourceDocIds = Array.from(new Set(sourceDocIds));
        if (uniqSourceDocIds.length === 0) {
            showToast('请至少选择一个.md文档', Intent.DANGER);
            return;
        }
        const attributes = normalizeProperties(
            Array.isArray(entityBindingDraft?.attributes) ? entityBindingDraft.attributes : []
        );
        if (attributes.length === 0) {
            showToast('请至少添加一个实例属性', Intent.DANGER);
            return;
        }

        const rawAttributeDescriptions = (
            entityBindingDraft?.attribute_descriptions
            && typeof entityBindingDraft.attribute_descriptions === 'object'
            && !Array.isArray(entityBindingDraft.attribute_descriptions)
        )
            ? entityBindingDraft.attribute_descriptions
            : {};
        const attributeDescriptions = attributes.reduce((result, attrName) => {
            const description = String(rawAttributeDescriptions[attrName] || '').trim();
            if (description) {
                result[attrName] = description;
            }
            return result;
        }, {});

        const selectedSourceDocNames = markdownDocOptions
            .filter((item) => uniqSourceDocIds.includes(item.id))
            .map((item) => item.name)
            .filter(Boolean);
        const extractDocNames = selectedSourceDocNames.length > 0
            ? selectedSourceDocNames
            : uniqSourceDocIds.map((item) => `ID:${item}`);
        setEntityExtractEntityName(name);
        setEntityExtractDocNames(extractDocNames);
        setEntityExtractAttributes(attributes);
        setEntityExtractStartedAt(Date.now());
        setEntityExtractElapsedSeconds(0);
        setEntityExtractDialogOpen(true);
        setEntityBindingSubmitting(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/entity-binding/extract-md`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    entity_name: name,
                    source_doc_ids: uniqSourceDocIds,
                    instance_names: [],
                    attributes,
                    attribute_descriptions: attributeDescriptions,
                }),
            });
            if (!resp.ok) {
                const errText = await getErrorDetail(resp, '实例抽取失败');
                if (handleModelApiConfigError(errText, '实例抽取失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                    return;
                }
                showToast(errText, Intent.DANGER);
                return;
            }
            const result = await resp.json();
            const savedCount = Number(result?.saved_count) || 0;
            const sourceDocIdStrings = uniqSourceDocIds.map((item) => String(item));
            const sourceDocNames = selectedSourceDocNames;
            const newEntity = normalizeEntityForRender(
                {
                    id: `e${Date.now()}`,
                    name,
                    display_name_zh: name,
                    source_table: '',
                    original_name: name,
                    source_type: 'unstructured',
                    source_doc_id: sourceDocIdStrings[0] || '',
                    source_doc_ids: sourceDocIdStrings,
                    source_doc_names: sourceDocNames,
                    class_kind: 'entity',
                    type: 'class',
                    color: getRandomColor(),
                    properties: attributes,
                    instance_names: [],
                    x: pendingPosition.x,
                    y: pendingPosition.y,
                    vx: 0,
                    vy: 0,
                },
                entities.length,
            );
            setEntities((prev) => [...prev, newEntity]);
            setSelectedEntity(newEntity.id);
            setSelectedRelation(null);
            setEntityBindingDialogOpen(false);
            setEntityPendingPosition(null);
            setEntityBindingAttributeInput('');
            setEntityBindingAttributeDescriptionInput('');
            setEntityBindingDraft(buildEntityBindingDraft(structuredTableOptions));
            showToast(`实体类型已添加并保存${savedCount}条实例`, Intent.SUCCESS);
        } catch (error) {
            const errText = error?.message || '实例抽取失败';
            if (handleModelApiConfigError(errText, '实例抽取失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                return;
            }
            showToast(errText, Intent.DANGER);
        } finally {
            setEntityBindingSubmitting(false);
            stopEntityExtractDialog();
        }
    };

    const normalizeProperties = (list = []) => {
        const normalized = list
            .map((item) => String(item || '').trim())
            .filter((item) => item && !/^semantic_type:/i.test(item));
        return Array.from(new Set(normalized));
    };

    const extractImplementationCodeFromProperties = (list = []) => {
        if (!Array.isArray(list)) return '';
        for (let i = 0; i < list.length; i += 1) {
            const propText = String(list[i] || '').trim();
            if (!propText) continue;
            const matched = propText.match(/^implementation_code\s*:(.*)$/i);
            if (matched) {
                return String(matched[1] || '').trim();
            }
        }
        return '';
    };
    const extractPropertyValueFromProperties = (list = [], key = '') => {
        if (!Array.isArray(list)) return '';
        const escapedKey = String(key || '').trim().replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
        if (!escapedKey) return '';
        const pattern = new RegExp(`^${escapedKey}\\s*:(.*)$`, 'i');
        for (let i = 0; i < list.length; i += 1) {
            const propText = String(list[i] || '').trim();
            if (!propText) continue;
            const matched = propText.match(pattern);
            if (matched) {
                return String(matched[1] || '').trim();
            }
        }
        return '';
    };

    function normalizeEntityKind(rawValue = '') {
        const kind = String(rawValue || '').trim().toLowerCase();
        if (kind === 'action') return 'action';
        if (kind === 'event') return 'event';
        if (kind === 'logic' || kind === 'rule') return 'logic';
        return 'entity';
    }

    function inferEntityKind(entity = {}) {
        const explicitKind = normalizeEntityKind(entity?.class_kind);
        if (explicitKind !== 'entity') return explicitKind;
        const sourceTable = String(entity?.source_table || entity?.table_name || '').trim().toLowerCase();
        if (sourceTable === 'unstructured_data_action_core') return 'action';
        if (sourceTable === 'unstructured_data_event_core') return 'event';
        if (sourceTable === 'unstructured_data_logic_core') return 'logic';
        const properties = normalizeProperties(Array.isArray(entity?.properties) ? entity.properties : []);
        const propertySet = new Set(properties.map((item) => String(item || '').trim().toLowerCase()).filter(Boolean));
        if (['has_agent', 'has_target', 'has_purpose', 'has_manner', 'implementation_code'].some((item) => propertySet.has(item))) {
            return 'action';
        }
        if (['has_participant', 'has_result', 'has_precondition', 'at_time', 'at_place'].some((item) => propertySet.has(item))) {
            return 'event';
        }
        if (['logic_content', 'involved_entities'].some((item) => propertySet.has(item))) {
            return 'logic';
        }
        const candidates = [
            entity?.original_name,
            entity?.name,
            entity?.display_name_zh,
        ]
            .map((item) => String(item || '').trim())
            .filter(Boolean);
        if (candidates.some((item) => /action$/i.test(item) || /动作$|行为$/.test(item))) return 'action';
        if (candidates.some((item) => /event$/i.test(item) || /事件$/.test(item))) return 'event';
        if (candidates.some((item) => /logic$|rule$/i.test(item) || /逻辑$|规则$/.test(item))) return 'logic';
        return 'entity';
    }

    const normalizeTextArray = (rawValue, splitter = /[\n,;；]+/) => {
        let values = [];
        if (Array.isArray(rawValue)) {
            values = rawValue;
        } else if (typeof rawValue === 'string') {
            const text = rawValue.trim();
            if (text.startsWith('[') && text.endsWith(']')) {
                try {
                    const parsed = JSON.parse(text);
                    if (Array.isArray(parsed)) {
                        values = parsed;
                    } else {
                        values = text.split(splitter);
                    }
                } catch {
                    values = text.split(splitter);
                }
            } else if (text) {
                values = text.split(splitter);
            }
        } else if (rawValue && typeof rawValue === 'object') {
            values = Object.values(rawValue);
        }
        return Array.from(
            new Set(
                values
                    .map((item) => String(item || '').trim())
                    .filter(Boolean),
            ),
        );
    };

    const normalizeActionInstancePairs = (rawValue, agentEntityType = '', targetEntityType = '') => {
        let source = [];
        if (Array.isArray(rawValue)) {
            source = rawValue;
        } else if (typeof rawValue === 'string' && rawValue.trim()) {
            try {
                const parsed = JSON.parse(rawValue);
                if (Array.isArray(parsed)) {
                    source = parsed;
                }
            } catch {
                source = [];
            }
        }
        const normalizedAgentType = String(agentEntityType || '').trim();
        const normalizedTargetType = String(targetEntityType || '').trim();
        const normalizedAgentDbType = toEntityTypeDbName(normalizedAgentType);
        const normalizedTargetDbType = toEntityTypeDbName(normalizedTargetType);
        const resolveByAlias = (item, preferredType, fallbackType) => {
            const preferred = String(preferredType || '').trim();
            if (preferred && item?.[preferred] !== undefined && item?.[preferred] !== null) {
                return String(item[preferred]).trim();
            }
            const fallback = String(fallbackType || '').trim();
            if (fallback && item?.[fallback] !== undefined && item?.[fallback] !== null) {
                return String(item[fallback]).trim();
            }
            const matchedKey = Object.keys(item || {}).find((rawKey) => {
                const key = String(rawKey || '').trim().toLowerCase();
                return key
                    && (
                        (preferred && key === preferred.toLowerCase())
                        || (fallback && key === fallback.toLowerCase())
                    );
            });
            if (!matchedKey) return '';
            return String(item?.[matchedKey] || '').trim();
        };
        const pairs = [];
        const seen = new Set();
        source.forEach((item) => {
            if (!item || typeof item !== 'object') return;
            let agentValue = String(item.agent || item.agent_instance || item.agent_value || '').trim();
            let targetValue = String(item.target || item.target_instance || item.target_value || '').trim();
            if (!agentValue && normalizedAgentType) {
                agentValue = resolveByAlias(item, normalizedAgentType, normalizedAgentDbType);
            }
            if (!targetValue && normalizedTargetType) {
                targetValue = resolveByAlias(item, normalizedTargetType, normalizedTargetDbType);
            }
            if (!agentValue || !targetValue) return;
            const key = `${agentValue.toLowerCase()}::${targetValue.toLowerCase()}`;
            if (seen.has(key)) return;
            seen.add(key);
            pairs.push({
                agent_entity_type: String(item.agent_entity_type || normalizedAgentType || '').trim(),
                target_entity_type: String(item.target_entity_type || normalizedTargetType || '').trim(),
                agent: agentValue,
                target: targetValue,
            });
        });
        return pairs;
    };

    const normalizeEventParticipantTypes = (rawValue) => normalizeEntityTypeLabelArray(rawValue);

    const EVENT_INSTANCE_RESERVED_KEYS = new Set([
        'participant_entity_type',
        'participant_type',
        'entity_type',
        'type',
        'has_participant',
        'participant',
        'participant_instance',
        'instance',
        'value',
        'name',
    ]);

    const resolveEventMapValueByType = (row, participantType) => {
        if (!row || typeof row !== 'object' || Array.isArray(row)) return '';
        const typeText = String(participantType || '').trim();
        if (!typeText) return '';
        const directValue = row?.[typeText];
        if (directValue !== undefined && directValue !== null) {
            return String(directValue).trim();
        }
        const mappedDbKey = toEntityTypeDbName(typeText);
        if (mappedDbKey && mappedDbKey.toLowerCase() !== typeText.toLowerCase()) {
            const dbDirectValue = row?.[mappedDbKey];
            if (dbDirectValue !== undefined && dbDirectValue !== null) {
                return String(dbDirectValue).trim();
            }
        }
        const matchedKey = Object.keys(row).find(
            (key) => String(key || '').trim().toLowerCase() === typeText.toLowerCase(),
        );
        if (matchedKey) return String(row?.[matchedKey] || '').trim();
        const matchedDbKey = mappedDbKey
            ? Object.keys(row).find((key) => String(key || '').trim().toLowerCase() === mappedDbKey.toLowerCase())
            : '';
        if (!matchedDbKey) return '';
        return String(row?.[matchedDbKey] || '').trim();
    };

    const buildEventInstanceMapTemplate = (participantTypes = []) => {
        const normalizedParticipants = normalizeEventParticipantTypes(participantTypes);
        const row = {};
        normalizedParticipants.forEach((entityType) => {
            row[entityType] = '';
        });
        return row;
    };

    const normalizeEventInstanceMapRow = (rawRow, participantTypes = []) => {
        const normalizedParticipants = normalizeEventParticipantTypes(participantTypes);
        const row = buildEventInstanceMapTemplate(normalizedParticipants);
        if (!rawRow || typeof rawRow !== 'object' || Array.isArray(rawRow)) return row;
        normalizedParticipants.forEach((entityType) => {
            row[entityType] = resolveEventMapValueByType(rawRow, entityType);
        });
        return row;
    };

    const normalizeEventInstanceMaps = (rawValue, participantTypes = []) => {
        const normalizedParticipants = normalizeEventParticipantTypes(participantTypes);
        const participantLookup = new Map(
            normalizedParticipants.map((item) => [String(item || '').trim().toLowerCase(), String(item || '').trim()]),
        );
        let source = [];
        if (Array.isArray(rawValue)) {
            source = rawValue;
        } else if (rawValue && typeof rawValue === 'object') {
            source = [rawValue];
        } else if (typeof rawValue === 'string' && rawValue.trim()) {
            try {
                const parsed = JSON.parse(rawValue);
                if (Array.isArray(parsed)) {
                    source = parsed;
                } else if (parsed && typeof parsed === 'object') {
                    source = [parsed];
                }
            } catch {
                source = [];
            }
        }

        const maps = [];
        const seen = new Set();
        const appendMap = (candidate) => {
            if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) return;
            const normalizedMap = {};

            if (normalizedParticipants.length > 0) {
                normalizedParticipants.forEach((entityType) => {
                    const value = resolveEventMapValueByType(candidate, entityType);
                    if (value) normalizedMap[entityType] = value;
                });
            } else {
                Object.entries(candidate).forEach(([rawKey, rawValueText]) => {
                    const key = String(rawKey || '').trim();
                    const value = String(rawValueText || '').trim();
                    if (!key || !value || EVENT_INSTANCE_RESERVED_KEYS.has(key.toLowerCase())) return;
                    normalizedMap[key] = value;
                });
            }

            if (Object.keys(normalizedMap).length === 0) return;
            const marker = JSON.stringify(
                Object.keys(normalizedMap)
                    .sort()
                    .reduce((acc, key) => {
                        acc[key] = normalizedMap[key];
                        return acc;
                    }, {}),
            );
            if (seen.has(marker)) return;
            seen.add(marker);
            maps.push(normalizedMap);
        };

        if (source.length === 0) {
            const fallbackValues = normalizeTextArray(rawValue);
            if (normalizedParticipants.length > 0) {
                fallbackValues.forEach((value) => appendMap({ [normalizedParticipants[0]]: value }));
            }
            return maps;
        }

        source.forEach((item) => {
            if (item && typeof item === 'object' && !Array.isArray(item)) {
                const explicitType = String(
                    item.participant_entity_type
                    || item.participant_type
                    || item.entity_type
                    || item.type
                    || item.has_participant
                    || ''
                ).trim();
                const explicitValue = String(
                    item.participant
                    || item.participant_instance
                    || item.instance
                    || item.value
                    || item.name
                    || ''
                ).trim();
                if (explicitType && explicitValue) {
                    const canonicalType = participantLookup.get(explicitType.toLowerCase()) || explicitType;
                    appendMap({ [canonicalType]: explicitValue });
                    return;
                }

                const participantMap = {};
                normalizedParticipants.forEach((entityType) => {
                    const value = resolveEventMapValueByType(item, entityType);
                    if (!value) return;
                    participantMap[entityType] = value;
                });
                if (Object.keys(participantMap).length > 0) {
                    appendMap(participantMap);
                    return;
                }

                const fallbackMap = {};
                Object.entries(item).forEach(([rawKey, rawValueText]) => {
                    const keyText = String(rawKey || '').trim();
                    const valueText = String(rawValueText || '').trim();
                    if (!keyText || !valueText || EVENT_INSTANCE_RESERVED_KEYS.has(keyText.toLowerCase())) return;
                    const canonicalKey = participantLookup.get(keyText.toLowerCase()) || keyText;
                    fallbackMap[canonicalKey] = valueText;
                });
                if (Object.keys(fallbackMap).length > 0) {
                    appendMap(fallbackMap);
                    return;
                }

                const scalarValues = Object.values(item)
                    .map((value) => String(value || '').trim())
                    .filter(Boolean);
                if (normalizedParticipants.length > 0) {
                    scalarValues.forEach((value) => appendMap({ [normalizedParticipants[0]]: value }));
                }
                return;
            }

            const scalar = String(item || '').trim();
            if (!scalar || normalizedParticipants.length === 0) return;
            appendMap({ [normalizedParticipants[0]]: scalar });
        });

        return maps;
    };

    const ensureEventInstanceRowsForEdit = (rawValue, participantTypes = []) => {
        const normalizedParticipants = normalizeEventParticipantTypes(participantTypes);
        let rows = [];

        if (Array.isArray(rawValue)) {
            rows = rawValue
                .filter((item) => item && typeof item === 'object' && !Array.isArray(item))
                .map((item) => normalizeEventInstanceMapRow(item, normalizedParticipants));
        }
        if (rows.length === 0) {
            rows = normalizeEventInstanceMaps(rawValue, normalizedParticipants)
                .map((item) => normalizeEventInstanceMapRow(item, normalizedParticipants));
        }
        if (rows.length === 0 && normalizedParticipants.length > 0) {
            rows = [buildEventInstanceMapTemplate(normalizedParticipants)];
        }
        return rows;
    };

    const containsChinese = hasChinese;

    const normalizeEntityForRender = (entity, idx) => {
        const rawName = String(entity?.name || '').trim();
        const sourceTable = String(
            entity?.source_table ||
            entity?.table_name ||
            ''
        ).trim();
        const sourceDocIds = Array.isArray(entity?.source_doc_ids)
            ? entity.source_doc_ids
                .map((item) => String(item || '').trim())
                .filter(Boolean)
            : [];
        const sourceDocId = String(
            entity?.source_doc_id ||
            sourceDocIds[0] ||
            ''
        ).trim();
        const sourceTypeRaw = String(entity?.source_type || '').trim().toLowerCase();
        const sourceType = sourceTypeRaw === 'structured' || sourceTypeRaw === 'unstructured'
            ? sourceTypeRaw
            : (sourceTable ? 'structured' : 'unstructured');
        const explicitClassKind = normalizeEntityKind(entity?.class_kind);
        const originalName = String(
            entity?.original_name ||
            sourceTable ||
            rawName ||
            `实体${idx + 1}`
        ).trim();

        const displayZhCandidates = [
            entity?.display_name_zh,
            entity?.entity_type_zh,
            entity?.zh_name
        ]
            .map((item) => String(item || '').trim())
            .filter(Boolean);

        const preferredCandidate = displayZhCandidates.find(
            (name) => containsChinese(name) && !isGenericEntityLabel(name),
        ) || displayZhCandidates[0] || '';
        const displayName = resolveEntityZhDisplayName({
            displayName: preferredCandidate,
            sourceTable,
            originalName,
            rawName,
            fallback: rawName || `实体类型${idx + 1}`,
        });
        const inferredClassKind = explicitClassKind !== 'entity'
            ? explicitClassKind
            : inferEntityKind({
                ...entity,
                name: rawName || originalName,
                display_name_zh: displayName,
                original_name: originalName,
                source_table: sourceTable,
            });
        const normalizedDisplayName = normalizeEntityDisplaySuffix(
            displayName,
            rawName || originalName,
            inferredClassKind,
        );

        return {
            ...entity,
            name: normalizedDisplayName,
            display_name_zh: normalizedDisplayName,
            source_table: sourceTable,
            original_name: originalName,
            class_kind: explicitClassKind !== 'entity' ? explicitClassKind : inferredClassKind,
            source_type: sourceType,
            source_doc_id: sourceDocId,
            source_doc_ids: sourceDocIds,
        };
    };

    const normalizeEntityListForRender = (list = []) => {
        if (!Array.isArray(list)) return [];
        return list.map((entity, idx) => normalizeEntityForRender(entity, idx));
    };

    const needsForceSeedLayout = (entityList = []) => {
        if (!Array.isArray(entityList) || entityList.length === 0) return false;

        const points = entityList.map((item) => ({
            x: Number(item?.x),
            y: Number(item?.y)
        }));
        const allFinite = points.every((point) => Number.isFinite(point.x) && Number.isFinite(point.y));
        if (!allFinite) return true;
        if (points.length <= 2) return false;

        const xs = points.map((point) => point.x);
        const ys = points.map((point) => point.y);
        const minX = Math.min(...xs);
        const maxX = Math.max(...xs);
        const minY = Math.min(...ys);
        const maxY = Math.max(...ys);
        const width = maxX - minX;
        const height = maxY - minY;

        if (width < 6 || height < 6) return true;

        const meanX = xs.reduce((sum, value) => sum + value, 0) / xs.length;
        const meanY = ys.reduce((sum, value) => sum + value, 0) / ys.length;
        let cov = 0;
        let varX = 0;
        let varY = 0;
        for (let i = 0; i < points.length; i += 1) {
            const dx = xs[i] - meanX;
            const dy = ys[i] - meanY;
            cov += dx * dy;
            varX += dx * dx;
            varY += dy * dy;
        }
        if (varX < 1e-6 || varY < 1e-6) return true;
        const corr = cov / Math.sqrt(varX * varY);
        return Math.abs(corr) > 0.985;
    };

    const seedEntitiesForForceLayout = (entityList = []) => {
        if (!Array.isArray(entityList) || entityList.length === 0) return [];
        const count = entityList.length;
        const goldenAngle = Math.PI * (3 - Math.sqrt(5));
        const baseRadius = Math.max(260, Math.sqrt(count) * 140);
        return entityList.map((entity, idx) => {
            const ratio = count === 1 ? 1 : Math.sqrt((idx + 1) / count);
            const radius = baseRadius * ratio;
            const angle = idx * goldenAngle;
            const jitter = ((idx % 9) - 4) * 5.2;
            const wave = Math.sin(idx * 1.73) * 18;
            return {
                ...entity,
                x: Math.cos(angle) * radius + jitter + wave,
                y: Math.sin(angle) * radius - jitter - wave * 0.85,
                vx: 0,
                vy: 0,
                fixed: false
            };
        });
    };

    const spreadNodesIfTooCompact = (nodes = []) => {
        if (!Array.isArray(nodes) || nodes.length <= 1) return nodes;

        const xs = nodes.map((node) => Number(node.x) || 0);
        const ys = nodes.map((node) => Number(node.y) || 0);
        const width = Math.max(...xs) - Math.min(...xs);
        const height = Math.max(...ys) - Math.min(...ys);

        let minDistance = Infinity;
        for (let i = 0; i < nodes.length; i += 1) {
            for (let j = i + 1; j < nodes.length; j += 1) {
                const dx = (Number(nodes[i].x) || 0) - (Number(nodes[j].x) || 0);
                const dy = (Number(nodes[i].y) || 0) - (Number(nodes[j].y) || 0);
                const dist = Math.sqrt(dx * dx + dy * dy);
                if (dist < minDistance) minDistance = dist;
            }
        }
        if (!Number.isFinite(minDistance)) minDistance = 0;

        const targetSpan = Math.min(1800, Math.max(FORCE_LAYOUT_MIN_SPAN_BASE, Math.sqrt(nodes.length) * FORCE_LAYOUT_MIN_SPAN_FACTOR));
        const dominantSpan = Math.max(width, height, 1);
        const scaleFromSpan = targetSpan / dominantSpan;
        const scaleFromDistance = FORCE_LAYOUT_MIN_DISTANCE / Math.max(1, minDistance);
        const scale = Math.min(3.2, Math.max(1, scaleFromSpan, scaleFromDistance));

        let expanded = nodes;
        if (scale > 1.06) {
            expanded = nodes.map((node) => ({
                ...node,
                x: (Number(node.x) || 0) * scale,
                y: (Number(node.y) || 0) * scale,
                vx: 0,
                vy: 0,
            }));
        }

        const expandedXs = expanded.map((node) => Number(node.x) || 0);
        const expandedYs = expanded.map((node) => Number(node.y) || 0);
        const expandedWidth = Math.max(...expandedXs) - Math.min(...expandedXs);
        const expandedHeight = Math.max(...expandedYs) - Math.min(...expandedYs);
        const isHorizontalLine = expandedHeight > 0 && expandedWidth / Math.max(1, expandedHeight) > 4.6;
        const isVerticalLine = expandedWidth > 0 && expandedHeight / Math.max(1, expandedWidth) > 4.6;

        if (!isHorizontalLine && !isVerticalLine) return expanded;

        const lineJitter = Math.min(Math.max(expandedWidth, expandedHeight) * 0.22, 240);
        return expanded.map((node, idx) => ({
            ...node,
            x: (Number(node.x) || 0) + (isVerticalLine ? Math.cos(idx * 1.618) * lineJitter : 0),
            y: (Number(node.y) || 0) + (isHorizontalLine ? Math.sin(idx * 1.618) * lineJitter : 0),
            vx: 0,
            vy: 0,
        }));
    };

    const warmupForceLayout = (entityList = [], relationList = []) => {
        if (!Array.isArray(entityList) || entityList.length === 0) return [];
        const nodes = entityList.map((entity) => ({
            ...entity,
            x: Number.isFinite(Number(entity?.x)) ? Number(entity.x) : 0,
            y: Number.isFinite(Number(entity?.y)) ? Number(entity.y) : 0,
            vx: Number.isFinite(Number(entity?.vx)) ? Number(entity.vx) : 0,
            vy: Number.isFinite(Number(entity?.vy)) ? Number(entity.vy) : 0,
            fixed: Boolean(entity?.fixed),
        }));
        if (nodes.length <= 1) return nodes;

        const nodeById = new Map(nodes.map((node) => [node.id, node]));
        const neighborsById = new Map(nodes.map((node) => [node.id, []]));
        relationList.forEach((relation) => {
            const source = nodeById.get(relation?.source);
            const target = nodeById.get(relation?.target);
            if (!source || !target) return;
            neighborsById.get(source.id)?.push(target);
            neighborsById.get(target.id)?.push(source);
        });

        const params = FORCE_WARMUP_PARAMS;
        const steps = nodes.length > 220 ? 48 : (nodes.length > 120 ? 64 : 90);
        const settleThreshold = 0.018;
        for (let step = 0; step < steps; step += 1) {
            const cooling = 1 - (step / steps) * 0.72;
            let totalMotion = 0;
            for (let i = 0; i < nodes.length; i += 1) {
                const node = nodes[i];
                if (node.fixed) continue;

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

                const neighbors = neighborsById.get(node.id) || [];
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
            { x: 0, y: 0 }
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
            fixed: false
        }));
        return spreadNodesIfTooCompact(centered);
    };

    const extractTtlContent = (data) => {
        if (!data || typeof data !== 'object') return '';
        if (typeof data.ttl_content === 'string' && data.ttl_content.trim()) return data.ttl_content;
        if (data.ontology_ttl && typeof data.ontology_ttl.content === 'string' && data.ontology_ttl.content.trim()) {
            return data.ontology_ttl.content;
        }
        return '';
    };

    const parseTtlLiteral = (rawValue) => {
        const raw = String(rawValue || '').trim();
        if (!raw) return '';
        const matched = raw.match(/^"([\s\S]*)"(?:@[A-Za-z-]+|\^\^[^ ]+)?$/);
        if (!matched) return raw.replace(/^:/, '').trim();
        return matched[1]
            .replace(/\\\\/g, '\\')
            .replace(/\\"/g, '"')
            .replace(/\\n/g, '\n');
    };

    const parseTtlReference = (rawValue) => {
        const raw = String(rawValue || '').trim();
        if (!raw) return '';
        if (raw.startsWith(':')) return raw.slice(1).trim();
        if (raw.startsWith('<') && raw.endsWith('>')) {
            const iri = raw.slice(1, -1);
            const hashIdx = iri.lastIndexOf('#');
            const slashIdx = iri.lastIndexOf('/');
            const idx = Math.max(hashIdx, slashIdx);
            return idx >= 0 ? iri.slice(idx + 1) : iri;
        }
        return raw;
    };

    const parseTtlPredicates = (body) => {
        const result = {};
        const statements = String(body || '')
            .split(';')
            .map((item) => item.trim())
            .filter(Boolean);
        statements.forEach((statement) => {
            const normalized = statement.replace(/\s+/g, ' ').trim();
            const splitIndex = normalized.indexOf(' ');
            if (splitIndex <= 0) return;
            const predicate = normalized.slice(0, splitIndex).trim();
            const objectValue = normalized.slice(splitIndex + 1).trim();
            if (predicate) {
                result[predicate] = objectValue;
            }
        });
        return result;
    };

    const parseTtlOntologyModel = (ttlText) => {
        const text = String(ttlText || '');
        if (!text.trim()) {
            throw new Error('TTL 内容为空');
        }

        const entities = [];
        const relations = [];
        const classSubjectToEntityId = new Map();
        const palette = ['#5DAEFF', '#43BF4D', '#FFB366', '#A854A8', '#00B3A4', '#D99E0B'];

        const classBlockRegex = /:([A-Za-z0-9_]+)\s+a\s+owl:Class\s*;([\s\S]*?)\.\s*/g;
        let classMatch;
        while ((classMatch = classBlockRegex.exec(text)) !== null) {
            const subject = classMatch[1];
            const predicates = parseTtlPredicates(classMatch[2]);
            const idx = entities.length;
            const entityId = parseTtlLiteral(predicates['d2o:entityId']) || `e${idx + 1}`;
            const ttlLabel = parseTtlLiteral(predicates['rdfs:label']);
            const sourceTable = parseTtlLiteral(predicates['d2o:sourceTable']);
            const originalName = parseTtlLiteral(predicates['d2o:originalName']) || sourceTable || ttlLabel;
            const classKind = String(parseTtlLiteral(predicates['d2o:classKind']) || '').trim().toLowerCase();
            const normalizedClassKind = normalizeEntityKind(classKind || 'entity');
            const sourceType = String(parseTtlLiteral(predicates['d2o:sourceType']) || '').trim().toLowerCase();
            const sourceDocId = parseTtlLiteral(predicates['d2o:sourceDocId']) || '';
            const sourceDocIdsJson = parseTtlLiteral(predicates['d2o:sourceDocIdsJson']);
            let sourceDocIds = [];
            if (sourceDocIdsJson) {
                try {
                    const candidate = JSON.parse(sourceDocIdsJson);
                    if (Array.isArray(candidate)) {
                        sourceDocIds = candidate
                            .map((item) => String(item || '').trim())
                            .filter(Boolean);
                    }
                } catch {
                    sourceDocIds = [];
                }
            }
            if (sourceDocIds.length === 0 && sourceDocId) {
                sourceDocIds = [sourceDocId];
            }
            const implementationCodeLiteral = (
                parseTtlLiteral(predicates['d2o:actionImplementationCode'])
                || parseTtlLiteral(predicates['d2o:implementationCode'])
                || ''
            );
            const rawPropertiesJson = parseTtlLiteral(predicates['d2o:propertiesJson']);
            let parsedProperties = [];
            if (rawPropertiesJson) {
                try {
                    const candidate = JSON.parse(rawPropertiesJson);
                    if (Array.isArray(candidate)) {
                        parsedProperties = normalizeProperties(candidate);
                    }
                } catch {
                    parsedProperties = [];
                }
            }
            const implementationCode = String(
                implementationCodeLiteral || extractImplementationCodeFromProperties(parsedProperties)
            ).trim();
            const logicTitleLiteral = (
                parseTtlLiteral(predicates['d2o:logicTitle'])
                || parseTtlLiteral(predicates['d2o:title'])
                || ''
            );
            const logicContent = (
                parseTtlLiteral(predicates['d2o:logicContent'])
                || parseTtlLiteral(predicates['d2o:content'])
                || ''
            );
            const involvedEntitiesRaw = (
                parseTtlLiteral(predicates['d2o:involvedEntitiesJson'])
                || parseTtlLiteral(predicates['d2o:involvedEntities'])
                || parseTtlLiteral(predicates['d2o:involvedEntityList'])
            );
            const involvedEntities = normalizeTextArray(involvedEntitiesRaw);
            const actionAgent = (
                parseTtlLiteral(predicates['d2o:actionAgent'])
                || parseTtlLiteral(predicates['d2o:agent'])
                || ''
            );
            const actionTarget = (
                parseTtlLiteral(predicates['d2o:actionTarget'])
                || parseTtlLiteral(predicates['d2o:target'])
                || ''
            );
            const actionPurpose = (
                parseTtlLiteral(predicates['d2o:actionPurpose'])
                || parseTtlLiteral(predicates['d2o:purpose'])
                || ''
            );
            const actionManner = (
                parseTtlLiteral(predicates['d2o:actionManner'])
                || parseTtlLiteral(predicates['d2o:manner'])
                || ''
            );
            const actionInstanceRaw = (
                parseTtlLiteral(predicates['d2o:actionInstance'])
                || parseTtlLiteral(predicates['d2o:actionInstancePairsJson'])
                || parseTtlLiteral(predicates['d2o:instance'])
                || ''
            );
            const actionInstancePairs = normalizeActionInstancePairs(
                actionInstanceRaw,
                actionAgent,
                actionTarget,
            );
            const eventAtTime = (
                parseTtlLiteral(predicates['d2o:eventAtTime'])
                || parseTtlLiteral(predicates['d2o:atTime'])
                || ''
            );
            const eventAtPlace = (
                parseTtlLiteral(predicates['d2o:eventAtPlace'])
                || parseTtlLiteral(predicates['d2o:atPlace'])
                || ''
            );
            const eventHasParticipantRaw = (
                parseTtlLiteral(predicates['d2o:eventHasParticipant'])
                || parseTtlLiteral(predicates['d2o:hasParticipant'])
                || ''
            );
            const eventHasParticipant = normalizeEventParticipantTypes(eventHasParticipantRaw);
            const eventHasResult = (
                parseTtlLiteral(predicates['d2o:eventHasResult'])
                || parseTtlLiteral(predicates['d2o:hasResult'])
                || ''
            );
            const eventHasPrecondition = (
                parseTtlLiteral(predicates['d2o:eventHasPrecondition'])
                || parseTtlLiteral(predicates['d2o:hasPrecondition'])
                || ''
            );
            const eventInstanceRaw = (
                parseTtlLiteral(predicates['d2o:eventInstance'])
                || parseTtlLiteral(predicates['d2o:eventInstanceValuesJson'])
                || parseTtlLiteral(predicates['d2o:instance'])
                || ''
            );
            const eventInstanceValues = normalizeEventInstanceMaps(
                eventInstanceRaw,
                eventHasParticipant,
            );
            const color = parseTtlLiteral(predicates['d2o:color']) || palette[idx % palette.length];
            const type = parseTtlLiteral(predicates['d2o:type']) || 'class';
            const fallbackDisplayName = (containsChinese(ttlLabel) && !isGenericEntityLabel(ttlLabel))
                ? ttlLabel
                : (sourceTable || ttlLabel || `实体${idx + 1}`);
            const nodeDisplayName = String(ttlLabel || '').trim() || resolveEntityZhDisplayName({
                displayName: fallbackDisplayName,
                sourceTable,
                originalName,
                rawName: ttlLabel,
                fallback: fallbackDisplayName,
            });

            classSubjectToEntityId.set(subject, entityId);
            const ttlEntity = {
                id: entityId,
                name: nodeDisplayName,
                display_name_zh: nodeDisplayName,
                source_table: sourceTable,
                original_name: originalName || sourceTable || ttlLabel || nodeDisplayName,
                class_kind: normalizedClassKind,
                source_type: sourceType || (sourceTable ? 'structured' : 'unstructured'),
                source_doc_id: sourceDocId,
                source_doc_ids: sourceDocIds,
                implementation_code: implementationCode,
                type,
                color,
                properties: parsedProperties,
                x: null,
                y: null,
                vx: 0,
                vy: 0,
            };
            if (normalizedClassKind === 'logic') {
                const logicTitle = String(logicTitleLiteral || nodeDisplayName).trim() || nodeDisplayName;
                Object.assign(ttlEntity, {
                    title: logicTitle,
                    logic_title: logicTitle,
                    content: logicContent,
                    logic_content: logicContent,
                    involved_entities: involvedEntities,
                });
            } else if (normalizedClassKind === 'action') {
                Object.assign(ttlEntity, {
                    agent: actionAgent,
                    target: actionTarget,
                    purpose: actionPurpose,
                    manner: actionManner,
                    instance_pairs: actionInstancePairs,
                    instance: actionInstancePairs,
                });
            } else if (normalizedClassKind === 'event') {
                Object.assign(ttlEntity, {
                    at_time: eventAtTime,
                    at_place: eventAtPlace,
                    has_participant: eventHasParticipant,
                    has_result: eventHasResult,
                    has_precondition: eventHasPrecondition,
                    instance_values: eventInstanceValues,
                    instance: eventInstanceValues,
                });
            }
            entities.push(
                normalizeEntityForRender(
                    ttlEntity,
                    idx,
                ),
            );
        }

        const entityIdSet = new Set(entities.map((item) => item.id));
        const relationBlockRegex = /:([A-Za-z0-9_]+)\s+a\s+owl:ObjectProperty\s*;([\s\S]*?)\.\s*/g;
        let relationMatch;
        while ((relationMatch = relationBlockRegex.exec(text)) !== null) {
            const subject = relationMatch[1];
            const predicates = parseTtlPredicates(relationMatch[2]);
            const idx = relations.length;

            const relationId = parseTtlLiteral(predicates['d2o:relationId']) || `r${idx + 1}`;
            const relationName = (
                parseTtlLiteral(predicates['d2o:displayNameZh'])
                || parseTtlLiteral(predicates['rdfs:label'])
                || '关联'
            );
            const relationType = (
                parseTtlLiteral(predicates['d2o:originalName'])
                || parseTtlLiteral(predicates['d2o:relationType'])
                || relationName
            );
            const relationFamily = parseTtlLiteral(predicates['d2o:relationFamily']) || 'owl:ObjectProperty';
            const action = parseTtlLiteral(predicates['d2o:action']);
            const color = parseTtlLiteral(predicates['d2o:color']) || '';
            const relationSemantics = normalizeRelationSemantics(parseTtlLiteral(predicates['d2o:relationSemantics']));
            const inferredSemantics = relationSemantics || inferRelationSemantics({
                relation_type: relationType,
                action
            });
            const normalizedAction = inferredSemantics === 'action' ? String(action || '').trim() : '';
            const isAction = inferredSemantics === 'action';

            const sourceSubject = parseTtlReference(predicates['rdfs:domain']);
            const targetSubject = parseTtlReference(predicates['rdfs:range']);
            const source = classSubjectToEntityId.get(sourceSubject) || '';
            const target = classSubjectToEntityId.get(targetSubject) || '';
            if (!source || !target || !entityIdSet.has(source) || !entityIdSet.has(target)) {
                continue;
            }

            relations.push({
                id: relationId || subject || `r${idx + 1}`,
                name: relationName,
                source,
                target,
                color,
                relation_type: relationType,
                original_name: relationType,
                relation_family: relationFamily,
                action: normalizedAction,
                relation_semantics: inferredSemantics,
                is_action: isAction,
            });
        }

        return { entities, relations };
    };

    const normalizeRelationsForRender = (list = [], entityIdSet = new Set()) => {
        if (!Array.isArray(list)) return [];
        const normalizedRelations = [];
        const relationIndexByKey = new Map();

        list.forEach((relation, idx) => {
            const source = String(relation?.source || '').trim();
            const target = String(relation?.target || '').trim();
            if (!source || !target || !entityIdSet.has(source) || !entityIdSet.has(target)) return;

            const name = String(relation?.name || relation?.relation_type || '关联').trim() || '关联';
            const originalName = String(relation?.original_name || relation?.relation_type || name).trim() || name;
            const relationId = String(relation?.id || `r${idx + 1}`).trim();
            const confidenceRaw = Number(relation?.confidence);
            const confidence = Number.isFinite(confidenceRaw) ? Math.max(0, Math.min(1, confidenceRaw)) : 0;
            const actionText = String(relation?.action || '').trim();
            const relationSemantics = inferRelationSemantics({
                ...relation,
                relation_type: originalName,
                action: actionText
            });
            const isAction = relationSemantics === 'action';
            const normalizedAction = isAction ? actionText : '';
            const normalizedActionKey = normalizedAction.toLowerCase();
            const nextRelation = {
                ...relation,
                id: relationId,
                name,
                source,
                target,
                color: getRelationColor({
                    ...relation,
                    relation_type: originalName,
                    relation_semantics: relationSemantics,
                    is_action: isAction,
                    action: normalizedAction
                }),
                relation_type: originalName,
                original_name: originalName,
                relation_family: String(relation?.relation_family || 'owl:ObjectProperty').trim() || 'owl:ObjectProperty',
                action: normalizedAction,
                relation_semantics: relationSemantics,
                is_action: isAction,
                confidence,
            };

            const semanticKey = relationSemantics || 'static';
            const displayNameKey = name.toLowerCase();
            const originalNameKey = originalName.toLowerCase();
            const dedupeKeys = [
                [source, target, displayNameKey, semanticKey, normalizedActionKey].join('::'),
                [source, target, originalNameKey, semanticKey, normalizedActionKey].join('::')
            ];
            let existingIdx = -1;
            for (let keyIdx = 0; keyIdx < dedupeKeys.length; keyIdx += 1) {
                const key = dedupeKeys[keyIdx];
                if (relationIndexByKey.has(key)) {
                    existingIdx = relationIndexByKey.get(key);
                    break;
                }
            }
            if (existingIdx < 0) {
                const nextIndex = normalizedRelations.length;
                normalizedRelations.push(nextRelation);
                dedupeKeys.forEach((key) => relationIndexByKey.set(key, nextIndex));
                return;
            }

            const existing = normalizedRelations[existingIdx];
            const existingConfidenceRaw = Number(existing?.confidence);
            const existingConfidence = Number.isFinite(existingConfidenceRaw)
                ? Math.max(0, Math.min(1, existingConfidenceRaw))
                : 0;
            if (confidence > existingConfidence) {
                nextRelation.id = String(existing?.id || nextRelation.id);
                normalizedRelations[existingIdx] = nextRelation;
            }
            dedupeKeys.forEach((key) => relationIndexByKey.set(key, existingIdx));
        });

        return normalizedRelations;
    };

    const applyModelDataToCanvas = (rawData, options = {}) => {
        const data = rawData && typeof rawData === 'object' ? rawData : {};
        const preferTtl = options.preferTtl !== false;
        const silent = Boolean(options.silent);

        let nextEntities = [];
        let nextRelations = [];
        if (preferTtl) {
            const ttlContent = extractTtlContent(data);
            if (ttlContent) {
                try {
                    const parsed = parseTtlOntologyModel(ttlContent);
                    nextEntities = parsed.entities;
                    nextRelations = parsed.relations;
                } catch (error) {
                    if (!silent) {
                        showToast(error?.message || 'TTL 解析失败', Intent.DANGER);
                    }
                }
            }
        }

        if (nextEntities.length === 0 && Array.isArray(data.entities)) {
            nextEntities = normalizeEntityListForRender(data.entities);
        }
        if (nextRelations.length === 0 && Array.isArray(data.relations)) {
            const entityIdSet = new Set(nextEntities.map((item) => item.id));
            nextRelations = normalizeRelationsForRender(data.relations, entityIdSet);
        } else if (nextRelations.length > 0) {
            const entityIdSet = new Set(nextEntities.map((item) => item.id));
            nextRelations = normalizeRelationsForRender(nextRelations, entityIdSet);
        }

        if (!Array.isArray(nextEntities) || nextEntities.length === 0) {
            return false;
        }

        if (needsForceSeedLayout(nextEntities)) {
            nextEntities = seedEntitiesForForceLayout(nextEntities);
        }
        nextEntities = warmupForceLayout(nextEntities, nextRelations);

        setEntities(nextEntities);
        setRelations(nextRelations);
        setSelectedEntity(null);
        setSelectedRelation(null);
        setModelLoaded(true);
        return true;
    };

    const handleTriggerImportModel = () => {
        setImportDialogOpen(true);
    };

    const handleConfirmImportFormat = () => {
        setImportDialogOpen(false);
        importInputRef.current?.click();
    };

    const handleDownloadMdTemplate = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/md-template`);
            if (!resp.ok) {
                showToast('下载模板失败', Intent.DANGER);
                return;
            }
            const blob = await resp.blob();
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = 'ttl_user_template_zh.md';
            a.click();
            URL.revokeObjectURL(url);
        } catch {
            showToast('下载模板失败', Intent.DANGER);
        }
    };

    const handleDownloadMdExample = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/md-template-example`);
            if (!resp.ok) {
                showToast('下载示例失败', Intent.DANGER);
                return;
            }
            const blob = await resp.blob();
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = 'ttl_user_example_zh.md';
            a.click();
            URL.revokeObjectURL(url);
        } catch {
            showToast('下载示例失败', Intent.DANGER);
        }
    };

    const handleImportModelFile = async (event) => {
        const file = event.target?.files?.[0];
        event.target.value = '';
        if (!file) return;

        const isMdFile = file.name.endsWith('.md');
        setImportingModel(true);
        if (isMdFile) setLlmProcessing(true);

        try {
            let ttlContent;
            if (isMdFile) {
                // Upload .md to backend for deterministic code-based conversion
                const formData = new FormData();
                formData.append('file', file);

                llmAbortControllerRef.current = new AbortController();
                const mdResp = await authFetch(`${API_BASE_URL}/api/ontology/import-md`, {
                    method: 'POST',
                    body: formData,
                    signal: llmAbortControllerRef.current.signal,
                });

                if (!mdResp.ok) {
                    const detail = await getErrorDetail(mdResp, 'MD 转换失败');
                    showToast(detail, Intent.DANGER);
                    return;
                }
                const mdResult = await mdResp.json();
                ttlContent = mdResult.ttl_content || '';
                if (!ttlContent) {
                    showToast('代码转换未返回有效 TTL 内容', Intent.DANGER);
                    return;
                }
            } else {
                ttlContent = await file.text();
            }

            const parsedTtl = parseTtlOntologyModel(ttlContent);
            const normalized = {
                entities: parsedTtl.entities,
                relations: parsedTtl.relations,
                ttl_content: ttlContent,
                ttl_filename: String(file.name || `import_${Date.now()}.ttl`).trim() || `import_${Date.now()}.ttl`,
                ttl_format: 'text/turtle',
                render_engine: 'three.js',
                imported_at: new Date().toISOString(),
            };

            if (!applyModelDataToCanvas(normalized)) {
                throw new Error(isMdFile ? 'MD 转换后未识别出实体或关系' : 'TTL 解析后未识别出实体或关系');
            }

            const resp = await authFetch(`${API_BASE_URL}/api/ontology/model`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    name: `import-${isMdFile ? 'md' : 'ttl'}-${Date.now()}`,
                    data: normalized
                })
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '导入后保存失败'), Intent.DANGER);
                return;
            }

            await loadVersions();
            showToast(isMdFile ? 'Markdown 文档已通过代码转换并导入' : '本体模型已导入并保存', Intent.SUCCESS);
        } catch (error) {
            if (error.name === 'AbortError') {
                showToast('已取消 Markdown 转换', Intent.WARNING);
            } else {
                const message = error instanceof Error ? error.message : '导入失败';
                showToast(message, Intent.DANGER);
            }
        } finally {
            setImportingModel(false);
            setLlmProcessing(false);
            llmAbortControllerRef.current = null;
        }
    };

    const handleExportModelTtl = async () => {
        const modelData = buildModelDataForPersist();
        if (!Array.isArray(modelData.entities) || modelData.entities.length === 0) {
            showToast('当前画布为空，无法导出本体模型', Intent.WARNING);
            return;
        }
        setExportingModel(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/export-ttl`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    data: modelData,
                }),
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '导出 TTL 失败'), Intent.DANGER);
                return;
            }
            const data = await resp.json();
            const ttlContent = String(data?.content || '').trim();
            if (!ttlContent) {
                showToast('导出失败：TTL 内容为空', Intent.DANGER);
                return;
            }
            const filename = String(data?.filename || `ontology_model_${Date.now()}.ttl`).trim() || `ontology_model_${Date.now()}.ttl`;
            const blob = new Blob([ttlContent], { type: 'text/turtle;charset=utf-8' });
            const url = URL.createObjectURL(blob);
            const link = document.createElement('a');
            link.href = url;
            link.download = filename;
            document.body.appendChild(link);
            link.click();
            document.body.removeChild(link);
            URL.revokeObjectURL(url);
            showToast('已成功导出本体模型 TTL', Intent.SUCCESS);
        } catch {
            showToast('导出 TTL 失败', Intent.DANGER);
        } finally {
            setExportingModel(false);
        }
    };

    const loadLatestModel = useCallback(async (options = {}) => {
        const silent = Boolean(options?.silent);
        const withLoading = Boolean(options?.withLoading);
        const loadingText = String(options?.loadingText || '').trim() || '正在加载本体模型...';
        if (withLoading) {
            setPageLoadingText(loadingText);
            setPageLoading(true);
        }
        try {
            const baseUrl = API_BASE_URL;
            const resp = await authFetch(`${baseUrl}/api/ontology/model`);
            if (resp.status === 404) return;
            if (!resp.ok) {
                if (!silent) showToast('加载模型失败', Intent.DANGER);
                return;
            }
            const model = await resp.json();
            const data = model?.data || {};
            if (applyModelDataToCanvas(data, { silent })) {
                if (!silent) showToast('已加载最新模型', Intent.SUCCESS);
            } else if (!silent) {
                showToast('当前模型为空或数据异常', Intent.WARNING);
            }
        } catch {
            if (!silent) showToast('加载模型失败', Intent.DANGER);
        } finally {
            if (withLoading) {
                setPageLoading(false);
            }
        }
    }, []);

    const loadVersions = useCallback(async (options = {}) => {
        const preferredId = String(options?.preferredId || '').trim();
        const preferLatest = Boolean(options?.preferLatest);
        const silent = Boolean(options?.silent);
        try {
            const baseUrl = API_BASE_URL;
            const resp = await authFetch(`${baseUrl}/api/ontology/versions`);
            if (!resp.ok) return [];
            const data = await resp.json();
            const nextVersions = data.versions || [];
            setVersions(nextVersions);
            setSelectedVersionId((prev) => {
                if (nextVersions.length === 0) return '';
                if (preferredId && nextVersions.some((item) => String(item.id) === preferredId)) return preferredId;
                if (preferLatest) return String(nextVersions[0].id);
                if (prev && nextVersions.some((item) => String(item.id) === String(prev))) return prev;
                return String(nextVersions[0].id);
            });
            return nextVersions;
        } catch (err) {
            console.error('loadVersions error:', err);
            if (!silent) {
                showToast('加载版本列表失败', Intent.DANGER);
            }
            return [];
        }
    }, []);

    useEffect(() => {
        let cancelled = false;

        const initializePage = async () => {
            setPageLoadingText('正在加载本体管理数据...');
            setPageLoading(true);
            try {
                await Promise.all([
                    loadLatestModel({ silent: true }),
                    loadVersions({ silent: true }),
                ]);
            } finally {
                if (!cancelled) {
                    setPageLoading(false);
                }
            }
        };

        initializePage();

        return () => {
            cancelled = true;
        };
    }, [loadLatestModel, loadVersions]);

    useEffect(() => {
        if (!deployDialogOpen) return;
        if (deployVersionId && versions.some((item) => String(item.id) === String(deployVersionId))) return;
        if (versions.length > 0) {
            setDeployVersionId(String(versions[0].id));
        }
    }, [deployDialogOpen, deployVersionId, versions]);

    const selectedVersion = versions.find((item) => String(item.id) === String(selectedVersionId)) || null;
    const deployVersion = versions.find((item) => String(item.id) === String(deployVersionId)) || null;
    const deploySearchValue = deploySearchKeyword.trim().toLowerCase();
    const deployVersionOptions = versions.filter((version) => {
        if (!deploySearchValue) return true;
        const merged = `${version.name || ''} ${version.id || ''} ${version.published_at || ''}`.toLowerCase();
        return merged.includes(deploySearchValue);
    });

    const formatVersionOption = (version) => {
        return version.name;
    };

    const parseVersionTimestamp = (value) => {
        const raw = String(value || '').trim();
        if (!raw) return null;
        let normalized = raw.replace(' ', 'T');
        normalized = normalized.replace(/\.(\d{3})\d+(?=(?:Z|z|[+\-]\d{2}:?\d{2})?$)/, '.$1');
        const hasZone = /(?:Z|z|[+\-]\d{2}:?\d{2})$/.test(normalized);
        if (!hasZone) normalized = `${normalized}Z`;
        const dt = new Date(normalized);
        if (!Number.isFinite(dt.getTime())) return null;
        return dt;
    };

    const formatLocalDateTime = (dt) => {
        const pad = (v) => String(v).padStart(2, '0');
        return `${dt.getFullYear()}-${pad(dt.getMonth() + 1)}-${pad(dt.getDate())} ${pad(dt.getHours())}:${pad(dt.getMinutes())}:${pad(dt.getSeconds())}`;
    };

    const formatVersionTime = (value) => {
        if (!value) return '未发布';
        const dt = parseVersionTimestamp(value);
        if (!dt) return String(value).slice(0, 19).replace('T', ' ');
        return formatLocalDateTime(dt);
    };

    const buildModelDataForPersist = (entityInput = entities, relationInput = relations) => {
        const normalizedEntities = normalizeEntityListForRender(entityInput).map((entity, idx) => {
            const sourceTable = String(entity?.source_table || entity?.table_name || '').trim();
            const sourceDocIds = Array.isArray(entity?.source_doc_ids)
                ? entity.source_doc_ids
                    .map((item) => String(item || '').trim())
                    .filter(Boolean)
                : [];
            const sourceDocId = String(entity?.source_doc_id || sourceDocIds[0] || '').trim();
            const sourceTypeRaw = String(entity?.source_type || '').trim().toLowerCase();
            const sourceType = sourceTypeRaw === 'structured' || sourceTypeRaw === 'unstructured'
                ? sourceTypeRaw
                : (sourceTable ? 'structured' : 'unstructured');
            const properties = normalizeProperties(Array.isArray(entity?.properties) ? entity.properties : []);
            const implementationCode = String(
                entity?.implementation_code || extractImplementationCodeFromProperties(properties)
            ).trim();
            const displayName = String(entity?.display_name_zh || entity?.name || `Entity_${idx + 1}`).trim() || `Entity_${idx + 1}`;
            const originalName = String(entity?.original_name || sourceTable || displayName).trim() || displayName;
            const classKind = inferEntityKind(entity);
            const normalizedDocIds = sourceDocIds.length > 0
                ? sourceDocIds
                : (sourceDocId ? [sourceDocId] : []);
            let normalizedEntity = {
                ...entity,
                id: String(entity?.id || `e${idx + 1}`).trim() || `e${idx + 1}`,
                name: displayName,
                display_name_zh: String(entity?.display_name_zh || displayName).trim() || displayName,
                source_table: sourceTable,
                original_name: originalName,
                class_kind: classKind,
                source_type: sourceType,
                source_doc_id: sourceDocId,
                source_doc_ids: normalizedDocIds,
                properties,
                implementation_code: implementationCode,
                type: 'class',
                color: String(entity?.color || '#5DAEFF').trim() || '#5DAEFF',
                x: Number(entity?.x) || 0,
                y: Number(entity?.y) || 0,
                vx: Number(entity?.vx) || 0,
                vy: Number(entity?.vy) || 0,
            };
            if (classKind === 'logic') {
                const title = String(entity?.title || entity?.logic_title || displayName).trim() || displayName;
                const content = String(entity?.content || entity?.logic_content || '').trim();
                const involvedEntities = normalizeTextArray(entity?.involved_entities);
                normalizedEntity = {
                    ...normalizedEntity,
                    name: title,
                    display_name_zh: title,
                    title,
                    logic_title: title,
                    content,
                    logic_content: content,
                    involved_entities: involvedEntities,
                };
            } else if (classKind === 'action') {
                const agent = String(entity?.agent || '').trim();
                const target = String(entity?.target || '').trim();
                const instancePairs = normalizeActionInstancePairs(
                    entity?.instance_pairs || entity?.instance_pairs_json || entity?.instance,
                    agent,
                    target,
                );
                normalizedEntity = {
                    ...normalizedEntity,
                    agent,
                    target,
                    purpose: String(entity?.purpose || '').trim(),
                    manner: String(entity?.manner || '').trim(),
                    implementation_code: implementationCode,
                    instance_pairs: instancePairs,
                    instance: instancePairs,
                };
            } else if (classKind === 'event') {
                const hasParticipant = normalizeEventParticipantTypes(
                    entity?.has_participant
                    || entity?.has_participant_list
                    || entity?.hasParticipantList,
                );
                const instanceValues = normalizeEventInstanceMaps(
                    entity?.instance_values || entity?.instance,
                    hasParticipant,
                );
                normalizedEntity = {
                    ...normalizedEntity,
                    at_time: String(entity?.at_time || '').trim(),
                    at_place: String(entity?.at_place || '').trim(),
                    has_participant: hasParticipant,
                    has_result: String(entity?.has_result || '').trim(),
                    has_precondition: String(entity?.has_precondition || '').trim(),
                    instance_values: instanceValues,
                    instance: instanceValues,
                };
            }
            return normalizedEntity;
        });
        const entityIdSet = new Set(normalizedEntities.map((item) => String(item.id)));
        const normalizedRelations = normalizeRelationsForRender(relationInput, entityIdSet)
            .map((relation, idx) => {
                const relationType = String(
                    relation?.relation_type ||
                    relation?.original_name ||
                    relation?.name ||
                    'related_to'
                ).trim() || 'related_to';
                const relationSemantics = inferRelationSemantics({
                    ...relation,
                    relation_type: relationType,
                    action: relation?.action,
                });
                const isAction = relationSemantics === 'action';
                const action = isAction ? String(relation?.action || '').trim() : '';
                return {
                    ...relation,
                    id: String(relation?.id || `r${idx + 1}`).trim() || `r${idx + 1}`,
                    name: String(relation?.name || relationType).trim() || relationType,
                    source: String(relation?.source || '').trim(),
                    target: String(relation?.target || '').trim(),
                    relation_type: relationType,
                    original_name: relationType,
                    relation_family: String(relation?.relation_family || 'owl:ObjectProperty').trim() || 'owl:ObjectProperty',
                    relation_semantics: relationSemantics,
                    is_action: isAction,
                    action,
                    color: getRelationColor({
                        ...relation,
                        relation_type: relationType,
                        relation_semantics: relationSemantics,
                        is_action: isAction,
                        action,
                    }),
                    confidence: Number.isFinite(Number(relation?.confidence))
                        ? Math.max(0, Math.min(1, Number(relation?.confidence)))
                        : 0,
                };
            })
            .filter((relation) => relation.source && relation.target && entityIdSet.has(relation.source) && entityIdSet.has(relation.target));
        return {
            entities: normalizedEntities,
            relations: normalizedRelations,
        };
    };

    const persistModelSnapshot = async (entityInput = entities, relationInput = relations, options = {}) => {
        const silentSuccess = Boolean(options?.silentSuccess);
        const syncEntityId = String(options?.syncEntity?.id || '').trim();
        const syncEntityKindRaw = String(options?.syncEntity?.kind || '').trim().toLowerCase();
        const syncEntityKind = ['action', 'event', 'logic'].includes(syncEntityKindRaw) ? syncEntityKindRaw : '';
        const modelData = buildModelDataForPersist(entityInput, relationInput);
        if (!Array.isArray(modelData.entities) || modelData.entities.length === 0) {
            showToast('当前模型为空，无法保存', Intent.WARNING);
            return false;
        }
        try {
            const baseUrl = API_BASE_URL;
            const payload = {
                name: 'default',
                data: modelData,
                sync_entity_id: syncEntityId || undefined,
                sync_entity_kind: syncEntityKind || undefined,
            };
            const resp = await authFetch(`${baseUrl}/api/ontology/model`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '保存模型失败'), Intent.DANGER);
                return false;
            }
            const saved = await resp.json();
            const ttlContent = String(saved?.data?.ttl_content || '').trim();
            if (!ttlContent) {
                showToast('模型已保存，但未生成TTL', Intent.WARNING);
                return false;
            }
            if (!silentSuccess) {
                showToast('模型已保存并更新TTL', Intent.SUCCESS);
            }
            return true;
        } catch {
            showToast('保存模型失败', Intent.DANGER);
            return false;
        }
    };

    const handleSaveModel = async () => {
        await persistModelSnapshot(entities, relations);
    };

    const handlePublishVersion = async () => {
        const name = versionName.trim();
        const nameError = validateVersionName(name);
        if (nameError) {
            setVersionNameError(nameError);
            showToast(nameError, Intent.DANGER);
            return;
        }

        setVersionNameError('');
        setPublishingVersion(true);
        try {
            const baseUrl = API_BASE_URL;
            const modelData = buildModelDataForPersist();
            if (!Array.isArray(modelData.entities) || modelData.entities.length === 0) {
                showToast('当前模型为空，无法发布版本', Intent.WARNING);
                return;
            }
            const payload = {
                name,
                data: modelData
            };
            const resp = await authFetch(`${baseUrl}/api/ontology/versions/publish`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '发布版本失败'), Intent.DANGER);
                return;
            }
            const created = await resp.json();
            setVersionName('');
            setVersionNameError('');
            await loadVersions({
                preferredId: created?.id ? String(created.id) : '',
                preferLatest: !created?.id,
            });
            showToast('版本发布成功', Intent.SUCCESS);
        } catch {
            showToast('发布版本失败', Intent.DANGER);
        } finally {
            setPublishingVersion(false);
        }
    };

    const handlePreviewVersion = (version = selectedVersion) => {
        if (!version) {
            showToast('请先选择版本', Intent.DANGER);
            return;
        }
        const data = version?.data || {};
        if (!applyModelDataToCanvas(data)) {
            showToast('版本数据异常', Intent.DANGER);
            return;
        }
        showToast(`已切换到版本：${version.name}`, Intent.SUCCESS);
    };

    const handleRollbackVersion = async (version = selectedVersion) => {
        if (!version?.id) {
            showToast('请先选择版本', Intent.DANGER);
            return;
        }
        try {
            const baseUrl = API_BASE_URL;
            const resp = await authFetch(`${baseUrl}/api/ontology/versions/${version.id}/rollback`, {
                method: 'POST'
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '回滚版本失败'), Intent.DANGER);
                return;
            }
            const model = await resp.json();
            const data = model?.data || {};
            if (!applyModelDataToCanvas(data, { silent: true })) {
                showToast('回滚后模型数据为空', Intent.WARNING);
            }
            await loadVersions();
            showToast(`已回滚到版本：${version.name}`, Intent.SUCCESS);
        } catch {
            showToast('回滚版本失败', Intent.DANGER);
        }
    };

    const handleDeleteVersion = async (version = selectedVersion) => {
        if (!version?.id) {
            showToast('请先选择版本', Intent.DANGER);
            return;
        }

        const confirmed = window.confirm(`确定删除版本“${version.name}”吗？该操作无法撤销。`);
        if (!confirmed) return;

        setDeletingVersion(true);
        try {
            const baseUrl = API_BASE_URL;
            const resp = await authFetch(`${baseUrl}/api/ontology/versions/${version.id}`, {
                method: 'DELETE'
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '删除版本失败'), Intent.DANGER);
                return;
            }
            const nextVersions = await loadVersions();
            if (nextVersions.length > 0) {
                const latestVersion = nextVersions[0];
                const latestData = latestVersion?.data || {};
                const applied = applyModelDataToCanvas(latestData, { silent: true });
                if (!applied) {
                    await loadLatestModel({ silent: true });
                }
            } else {
                await loadLatestModel({ silent: true });
            }
            showToast(`已删除版本：${version.name}，并刷新最新本体模型`, Intent.SUCCESS);
        } catch {
            showToast('删除版本失败', Intent.DANGER);
        } finally {
            setDeletingVersion(false);
        }
    };

    const openDeployDialog = async () => {
        let currentVersions = versions;
        if (!currentVersions.length) {
            currentVersions = await loadVersions();
        }
        if (!currentVersions.length) {
            showToast('暂无可实例化版本，请先发布版本', Intent.WARNING);
            return;
        }
        const initialId = String(currentVersions[0].id);
        setDeployVersionId(initialId);
        setDeploySearchKeyword('');
        setDeployDialogOpen(true);
    };

    const handleDeployOntology = async () => {
        const version = deployVersion || selectedVersion;
        if (!version?.id) {
            showToast('请先选择待实例化版本', Intent.DANGER);
            return;
        }
        setDeployDialogOpen(false);
        setDeployingOntology(true);
        try {
            const baseUrl = API_BASE_URL;
            const resp = await authFetch(`${baseUrl}/api/ontology/deploy`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ version_id: Number(version.id) }),
            });
            if (!resp.ok) {
                showToast(await getErrorDetail(resp, '本体实例化失败'), Intent.DANGER);
                return;
            }
            const data = await resp.json();
            const nodeCount = Number(data?.node_count || 0);
            const edgeCount = Number(data?.edge_count || 0);
            showToast(`实例化完成：实例节点 ${nodeCount}，关系 ${edgeCount}`, Intent.SUCCESS);
            navigate('/instantiation');
        } catch {
            showToast('本体实例化失败', Intent.DANGER);
        } finally {
            setDeployingOntology(false);
        }
    };

    const BREADCRUMBS = [
        { text: "Home", onClick: () => navigate('/') },
        { text: "本体管理", className: 'breadcrumb-current' }
    ];

    // 力导向布局参数
    const layoutParams = useRef({
        repulsion: 52000,
        attraction: 0.0038,
        damping: 0.86,
        idealLength: 220,
        centerGravity: 0.0011,
        maxVelocity: 13
    });

    // 鑺傜偣鍗婂緞
    const NODE_RADIUS = 18;

    // 鐠侊紕鐣荤拹婵嗩敚鐏忔梹娲哥痪璺ㄥ仯
    const getBezierPoints = (x1, y1, x2, y2, numPoints = 30) => {
        const points = [];
        const midX = (x1 + x2) / 2;
        const midY = (y1 + y2) / 2;

        const dx = x2 - x1;
        const dy = y2 - y1;
        const distance = Math.sqrt(dx * dx + dy * dy) || 1;

        // 鏉炶浜曞顖涙锤
        const offset = Math.min(distance * 0.1, 20);
        const ctrlX = midX - dy * offset / distance * 0.2;
        const ctrlY = midY + dx * offset / distance * 0.2;

        for (let i = 0; i <= numPoints; i++) {
            const t = i / numPoints;
            const x = (1 - t) * (1 - t) * x1 + 2 * (1 - t) * t * ctrlX + t * t * x2;
            const y = (1 - t) * (1 - t) * y1 + 2 * (1 - t) * t * ctrlY + t * t * y2;
            points.push({ x, y });
        }
        return points;
    };

    // 缂佹ê鍩楃敮锔界瑤閸欐ɑ绁﹂崝銊︽櫏閺嬫粎娈戞潏?
    const drawFlowingEdge = (ctx, points, color, time, isSelected) => {
        if (points.length < 2) return;

        const lineWidth = isSelected ? 4 : 3;

        // 鐠侊紕鐣婚幀濠氭毐鎼?
        let totalLength = 0;
        for (let i = 1; i < points.length; i++) {
            const dx = points[i].x - points[i - 1].x;
            const dy = points[i].y - points[i - 1].y;
            totalLength += Math.sqrt(dx * dx + dy * dy);
        }

        // 娴佸姩鍔ㄧ敾鍙傛暟
        const flowSpeed = 0.0008;
        const flowOffset = (time * flowSpeed) % 1;

        // 闁鑵戦弮鍓佹畱婢舵牕褰傞崗?
        if (isSelected) {
            ctx.save();
            ctx.strokeStyle = color + '25';
            ctx.lineWidth = 12;
            ctx.lineCap = 'round';
            ctx.lineJoin = 'round';
            ctx.beginPath();
            ctx.moveTo(points[0].x, points[0].y);
            for (let i = 1; i < points.length; i++) {
                ctx.lineTo(points[i].x, points[i].y);
            }
            ctx.stroke();
            ctx.restore();
        }

        // 鍒涘缓鏁存潯绾跨殑娓愬彉锛堟祦鍔ㄦ晥鏋滐級
        const startPoint = points[0];
        const endPoint = points[points.length - 1];

        // 娴ｈ法鏁ょ痪鎸庘偓褎绗庨崣妯虹杽閻滅増绁﹂崝銊︽櫏閺?
        const gradient = ctx.createLinearGradient(startPoint.x, startPoint.y, endPoint.x, endPoint.y);

        // 閸掓稑缂撴径姘唽濞撴劕褰夌€圭偟骞囧ù浣稿З閹扮噦绱欏ù浣告倻缁狀厼銇旈弬鐟版倻閿?
        const segments = 6;
        for (let i = 0; i <= segments; i++) {
            const pos = i / segments;
            // 使用流动偏移制造动态效果
            const adjustedPos = (pos - flowOffset + 1) % 1;
            // 浣跨敤姝ｅ鸡娉㈠垱寤哄钩婊戠殑鏄庢殫鍙樺寲
            const brightness = 0.4 + 0.6 * (0.5 + 0.5 * Math.sin(adjustedPos * Math.PI * 2 * 2));
            const alpha = Math.floor(brightness * 255).toString(16).padStart(2, '0');
            gradient.addColorStop(pos, color + alpha);
        }

        // 缂佹ê鍩楁稉鑽ゅ殠閺?
        ctx.save();
        ctx.strokeStyle = gradient;
        ctx.lineWidth = lineWidth;
        ctx.lineCap = 'round';
        ctx.lineJoin = 'round';
        ctx.beginPath();
        ctx.moveTo(points[0].x, points[0].y);
        for (let i = 1; i < points.length; i++) {
            ctx.lineTo(points[i].x, points[i].y);
        }
        ctx.stroke();
        ctx.restore();
    };

    // 缂佹ê鍩楃粻顓炪仈
    const drawArrow = (ctx, x, y, angle, color) => {
        const headLength = 10;
        const headWidth = 8;

        ctx.save();
        ctx.translate(x, y);
        ctx.rotate(angle);

        ctx.fillStyle = color;
        ctx.beginPath();
        ctx.moveTo(0, 0);
        ctx.lineTo(-headLength, -headWidth / 2);
        ctx.lineTo(-headLength, headWidth / 2);
        ctx.closePath();
        ctx.fill();
        ctx.restore();
    };

    // 缂佹ê鍩楅崷鍡氼潡閻晛鑸伴敍鍫㈡暏娴滃孩鐖ｇ粵鎾呯礆
    const drawRoundedRect = (ctx, x, y, width, height, radius) => {
        ctx.beginPath();
        ctx.moveTo(x + radius, y);
        ctx.lineTo(x + width - radius, y);
        ctx.quadraticCurveTo(x + width, y, x + width, y + radius);
        ctx.lineTo(x + width, y + height - radius);
        ctx.quadraticCurveTo(x + width, y + height, x + width - radius, y + height);
        ctx.lineTo(x + radius, y + height);
        ctx.quadraticCurveTo(x, y + height, x, y + height - radius);
        ctx.lineTo(x, y + radius);
        ctx.quadraticCurveTo(x, y, x + radius, y);
        ctx.closePath();
    };

    // Canvas 鐏忓搫顕紓鎾崇摠
    const canvasSizeRef = useRef({ width: 0, height: 0 });

    // 娑撶粯瑕嗛弻鎾冲毐閺?
    const render = useCallback(() => {
        const canvas = canvasRef.current;
        const container = containerRef.current;
        if (!canvas || !container) return;

        const ctx = canvas.getContext('2d');
        const width = container.clientWidth;
        const height = container.clientHeight;
        const dpr = window.devicePixelRatio || 1;
        const currentZoom = zoomRef.current;
        const currentPan = panRef.current;
        const currentEntities = entitiesRef.current;
        const currentRelations = relationsRef.current;
        const previewScreen = previewScreenRef.current;

        // 閸欘亜婀亸鍝勵嚟閻喐顒滈崣妯哄閺冨爼鍣搁弬鎷岊啎缂?canvas
        if (canvasSizeRef.current.width !== width || canvasSizeRef.current.height !== height) {
            canvasSizeRef.current = { width, height };
            canvas.width = width * dpr;
            canvas.height = height * dpr;
            canvas.style.width = width + 'px';
            canvas.style.height = height + 'px';
        }

        // 濮ｅ繐鎶氶柌宥囩枂閸欐ɑ宕查惌鈺呮█閿涘矂浼╅崗宥囩柈缁?
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        ctx.clearRect(0, 0, width, height);

        // 缁樺埗鑳屾櫙缃戞牸
        ctx.save();
        ctx.strokeStyle = '#E3E7EC';
        ctx.lineWidth = 1;
        const gridSize = 40 * currentZoom;
        const offsetX = (width / 2 + currentPan.x * currentZoom) % gridSize;
        const offsetY = (height / 2 + currentPan.y * currentZoom) % gridSize;

        ctx.globalAlpha = 0.5;
        for (let x = offsetX; x < width; x += gridSize) {
            ctx.beginPath();
            ctx.moveTo(x, 0);
            ctx.lineTo(x, height);
            ctx.stroke();
        }
        for (let y = offsetY; y < height; y += gridSize) {
            ctx.beginPath();
            ctx.moveTo(0, y);
            ctx.lineTo(width, y);
            ctx.stroke();
        }
        ctx.globalAlpha = 1;
        ctx.restore();

        // 鍧愭爣鍙樻崲
        ctx.save();
        ctx.translate(width / 2 + currentPan.x * currentZoom, height / 2 + currentPan.y * currentZoom);
        ctx.scale(currentZoom, currentZoom);

        // 缂佹ê鍩楅崗宕囬兇鏉?
        currentRelations.forEach(relation => {
            const sourceEntity = currentEntities.find(e => e.id === relation.source);
            const targetEntity = currentEntities.find(e => e.id === relation.target);
            if (!sourceEntity || !targetEntity) return;

            const isSelected = selectedRelation === relation.id;
            const color = isSelected ? '#5DAEFF' : '#3E8EDE';

            const dx = targetEntity.x - sourceEntity.x;
            const dy = targetEntity.y - sourceEntity.y;
            const distance = Math.sqrt(dx * dx + dy * dy) || 1;
            const nx = dx / distance;
            const ny = dy / distance;

            // 箭头尺寸
            const arrowSize = 10;

            // 鐠ч鍋ｆ禒搴㈢爱閼哄倻鍋ｆ潏鍦喘瀵偓婵?
            const startX = sourceEntity.x + nx * (NODE_RADIUS + 2);
            const startY = sourceEntity.y + ny * (NODE_RADIUS + 2);
            // 缂佸牏鍋ｉ崚鎵窗閺嶅洩濡悙纭呯珶缂傛﹫绱欑粻顓炪仈鐏忔牜顏担宥囩枂閿?
            const arrowTipX = targetEntity.x - nx * NODE_RADIUS;
            const arrowTipY = targetEntity.y - ny * NODE_RADIUS;
            // 箭头底边位置
            const endX = arrowTipX - nx * arrowSize;
            const endY = arrowTipY - ny * arrowSize;

            const curvePoints = getBezierPoints(startX, startY, endX, endY);

            // 缂佹ê鍩楃敮锔界ウ閸斻劍鏅ラ弸婊呮畱鏉?
            drawFlowingEdge(ctx, curvePoints, color, timeRef.current, isSelected);

            // 箭头角度
            const angle = Math.atan2(dy, dx);
            drawArrow(ctx, arrowTipX, arrowTipY, angle, color);

            // 关系标签放在曲线中点附近
            const midIndex = Math.floor(curvePoints.length / 2);
            const labelX = curvePoints[midIndex].x;
            const labelY = curvePoints[midIndex].y;

            ctx.save();
            const labelPadding = 8;
            const labelText = getRelationDisplayName(relation);
            ctx.font = '12px "Microsoft YaHei", sans-serif';
            const textWidth = ctx.measureText(labelText).width;

            // 閺嶅洨顒烽懗灞炬珯
            ctx.fillStyle = isSelected ? '#E6F2FF' : '#ffffff';
            ctx.strokeStyle = isSelected ? '#B7DFFF' : '#d0d7de';
            ctx.lineWidth = 1;
            ctx.shadowColor = 'rgba(0,0,0,0.1)';
            ctx.shadowBlur = 4;
            ctx.shadowOffsetY = 2;
            drawRoundedRect(
                ctx,
                labelX - textWidth / 2 - labelPadding,
                labelY - 11,
                textWidth + labelPadding * 2,
                22,
                6
            );
            ctx.fill();
            ctx.shadowColor = 'transparent';
            ctx.stroke();

            // 閺嶅洨顒烽弬鍥х摟
            ctx.fillStyle = isSelected ? '#0B1F33' : '#4B5563';
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            ctx.fillText(labelText, labelX, labelY);
            ctx.restore();
        });

        // 濞ｈ濮炵€圭偘缍嬬猾璇茬€烽弮鍓佹畱妫板嫯顫嶆担宥囩枂
        if (addMode === 'entity' && previewScreen) {
            const rect = canvas.getBoundingClientRect();
            const previewWorldX = (previewScreen.x - rect.left - width / 2) / currentZoom - currentPan.x;
            const previewWorldY = (previewScreen.y - rect.top - height / 2) / currentZoom - currentPan.y;

            ctx.save();
            ctx.strokeStyle = '#5DAEFF';
            ctx.fillStyle = 'rgba(93, 174, 255, 0.12)';
            ctx.lineWidth = 2;
            ctx.setLineDash([6, 4]);
            ctx.beginPath();
            ctx.arc(previewWorldX, previewWorldY, NODE_RADIUS, 0, Math.PI * 2);
            ctx.fill();
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.restore();
        }

        // 缂佹ê鍩楃€圭偘缍嬮懞鍌滃仯閿涘牆娓捐ぐ顫礆
        currentEntities.forEach(entity => {
            const isSelected = selectedEntity === entity.id;
            const isRelationSource = addMode === 'relation' && relationSource === entity.id;
            const isHovered = hoverEntityRef.current === entity.id;
            const x = entity.x;
            const y = entity.y;

            ctx.save();

            // 闃村奖
            ctx.shadowColor = isSelected ? entity.color + '80' : (isHovered ? 'rgba(93, 174, 255, 0.4)' : 'rgba(0, 0, 0, 0.12)');
            ctx.shadowBlur = isSelected ? 22 : (isHovered ? 14 : 8);
            ctx.shadowOffsetX = 0;
            ctx.shadowOffsetY = isSelected ? 4 : 2;

            // 閼哄倻鍋ｉ懗灞炬珯婵夘偄鍘栭敍鍫滃▏閻劌鐤勬担鎾活杹閼硅尙娈戝ù鍛板閻楀牊婀伴敍?
            ctx.fillStyle = entity.color + '20'; // ?? + ??
            ctx.beginPath();
            ctx.arc(x, y, NODE_RADIUS, 0, Math.PI * 2);
            ctx.fill();

            ctx.shadowColor = 'transparent';

            // 閼哄倻鍋ｆ潏瑙勵攱
            ctx.strokeStyle = isSelected ? '#1F6FEB' : entity.color;
            ctx.lineWidth = isSelected ? 4 : (isHovered ? 3 : 2.5);
            ctx.stroke();

            // 閫変腑鏃剁殑澶栧湀
            if (isSelected) {
                ctx.strokeStyle = '#1F6FEB';
                ctx.lineWidth = 2.5;
                ctx.setLineDash([6, 4]);
                ctx.beginPath();
                ctx.arc(x, y, NODE_RADIUS + 6, 0, Math.PI * 2);
                ctx.stroke();
                ctx.setLineDash([]);
            }

            if (isHovered && !isSelected) {
                ctx.strokeStyle = '#5DAEFF';
                ctx.lineWidth = 2;
                ctx.setLineDash([4, 3]);
                ctx.beginPath();
                ctx.arc(x, y, NODE_RADIUS + 5, 0, Math.PI * 2);
                ctx.stroke();
                ctx.setLineDash([]);
            }

            if (isRelationSource) {
                ctx.strokeStyle = '#5DAEFF';
                ctx.lineWidth = 2.5;
                ctx.setLineDash([8, 4]);
                ctx.beginPath();
                ctx.arc(x, y, NODE_RADIUS + 10, 0, Math.PI * 2);
                ctx.stroke();
                ctx.setLineDash([]);
            }

            ctx.restore();

            // 瀹炰綋鍚嶇О鏂囧瓧
            ctx.save();
            ctx.fillStyle = '#111111';
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';

            // 閺傚洤鐡ч懛顏堚偓鍌氱安婢堆冪毈
            const text = getEntityPrimaryLabel(entity);
            const maxWidth = NODE_RADIUS * 1.5;
            let fontSize = 13;
            ctx.font = `bold ${fontSize}px "Microsoft YaHei", sans-serif`;
            while (ctx.measureText(text).width > maxWidth && fontSize > 9) {
                fontSize--;
                ctx.font = `bold ${fontSize}px "Microsoft YaHei", sans-serif`;
            }
            ctx.fillText(text, x, y);
            ctx.restore();
        });

        ctx.restore();

        timeRef.current += 16;
    }, [selectedEntity, selectedRelation, addMode, relationSource]);

    // 力导向布局更新
    const applyForceLayout = useCallback(() => {
        if (!autoLayout || draggedEntityRef.current) return;
        const mode = addModeRef.current;
        if (mode === 'relation' || mode === 'entity') return;

        const params = layoutParams.current;
        const ents = entitiesRef.current;
        const rels = relationsRef.current;

        // 鐠侊紕鐣婚崝?
        for (let i = 0; i < ents.length; i++) {
            if (ents[i].fixed) continue;

            let fx = 0, fy = 0;

            // 鏂ュ姏
            for (let j = 0; j < ents.length; j++) {
                if (i === j) continue;
                const dx = ents[i].x - ents[j].x;
                const dy = ents[i].y - ents[j].y;
                const distance = Math.sqrt(dx * dx + dy * dy) || 1;
                const force = params.repulsion / (distance * distance);
                fx += (dx / distance) * force;
                fy += (dy / distance) * force;
                if (distance < FORCE_LAYOUT_MIN_DISTANCE) {
                    const overlap = (FORCE_LAYOUT_MIN_DISTANCE - distance) / FORCE_LAYOUT_MIN_DISTANCE;
                    const collisionBoost = 64 * overlap;
                    fx += (dx / distance) * collisionBoost;
                    fy += (dy / distance) * collisionBoost;
                }
            }

            // 瀵洖濮忛敍鍫ｇ珶閿?
            rels.forEach(rel => {
                let other = null;
                if (rel.source === ents[i].id) {
                    other = ents.find(e => e.id === rel.target);
                } else if (rel.target === ents[i].id) {
                    other = ents.find(e => e.id === rel.source);
                }
                if (other) {
                    const dx = other.x - ents[i].x;
                    const dy = other.y - ents[i].y;
                    const distance = Math.sqrt(dx * dx + dy * dy) || 1;
                    const displacement = distance - params.idealLength;
                    const force = params.attraction * displacement;
                    fx += (dx / distance) * force;
                    fy += (dy / distance) * force;
                }
            });

            // 娑擃厼绺惧鏇炲
            fx -= ents[i].x * params.centerGravity;
            fy -= ents[i].y * params.centerGravity;

            // 搴旂敤閫熷害
            ents[i].vx = (ents[i].vx + fx) * params.damping;
            ents[i].vy = (ents[i].vy + fy) * params.damping;

            // 闄愬埗閫熷害
            const speed = Math.sqrt(ents[i].vx * ents[i].vx + ents[i].vy * ents[i].vy);
            if (speed > params.maxVelocity) {
                ents[i].vx = (ents[i].vx / speed) * params.maxVelocity;
                ents[i].vy = (ents[i].vy / speed) * params.maxVelocity;
            }

            ents[i].x += ents[i].vx;
            ents[i].y += ents[i].vy;
        }
    }, [autoLayout]);

    // 閸斻劎鏁惧顏嗗箚
    useEffect(() => {
        let isRunning = true;
        let lastTime = performance.now();

        const animate = (currentTime) => {
            if (!isRunning) return;

            const deltaTime = currentTime - lastTime;
            if (deltaTime >= 16) { // ~60fps
                applyForceLayout();
                lastTime = currentTime;
            }

            animationRef.current = requestAnimationFrame(animate);
        };

        animationRef.current = requestAnimationFrame(animate);

        return () => {
            isRunning = false;
            if (animationRef.current) {
                cancelAnimationFrame(animationRef.current);
            }
        };
    }, [applyForceLayout]);

    // 閸ф劖鐖ｆ潪顒佸床
    const screenToWorld = useCallback((screenX, screenY) => {
        const container = containerRef.current;
        if (!container) return { x: 0, y: 0 };

        const rect = container.getBoundingClientRect();
        const currentZoom = zoomRef.current;
        const currentPan = panRef.current;
        const x = (screenX - rect.left - rect.width / 2) / currentZoom - currentPan.x;
        const y = (screenY - rect.top - rect.height / 2) / currentZoom - currentPan.y;
        return { x, y };
    }, []);

    const measureTextSpriteSize = useCallback((text, options = {}) => {
        const safeText = String(text || '');
        const fontSize = options.fontSize || 24;
        const fontWeight = options.fontWeight || 600;
        const paddingX = options.paddingX ?? 10;
        const paddingY = options.paddingY ?? 6;
        const cacheKey = `${fontSize}|${fontWeight}|${paddingX}|${paddingY}|${safeText}`;
        const cache = labelMeasureCacheRef.current;
        const cached = cache.get(cacheKey);
        if (cached) return cached;

        if (!labelMeasureCanvasRef.current) {
            labelMeasureCanvasRef.current = document.createElement('canvas');
        }
        const ctx = labelMeasureCanvasRef.current.getContext('2d');
        if (!ctx) {
            return { widthPx: 36, heightPx: 24 };
        }

        ctx.font = `${fontWeight} ${fontSize}px ${LABEL_FONT_FAMILY}`;
        const textWidth = Math.ceil(ctx.measureText(safeText).width);
        const result = {
            widthPx: Math.max(36, textWidth + paddingX * 2),
            heightPx: Math.max(24, Math.ceil(fontSize + paddingY * 2))
        };
        if (cache.size > 2000) cache.clear();
        cache.set(cacheKey, result);
        return result;
    }, []);

    const getEntityLabelScreenRect = useCallback((entity, centerX, centerY, currentZoom) => {
        const preset = FIXED_LABEL_PRESET;
        if (currentZoom < preset.nodeMinZoom) return null;
        const { widthPx, heightPx } = measureTextSpriteSize(entity?.name || '', {
            fontSize: preset.nodeFontSize,
            fontWeight: 600,
            paddingX: 10,
            paddingY: 6
        });
        const width = widthPx * preset.nodeWorldScale * currentZoom;
        const height = heightPx * preset.nodeWorldScale * currentZoom;
        const offsetY = (GRAPH_NODE_VISUAL_RADIUS + preset.nodeOffset) * currentZoom;
        const labelCenterY = centerY - offsetY;
        return {
            left: centerX - width / 2,
            right: centerX + width / 2,
            top: labelCenterY - height / 2,
            bottom: labelCenterY + height / 2,
            centerX,
            centerY: labelCenterY
        };
    }, [measureTextSpriteSize]);

    const getEntityLabelWorldRect = useCallback((entity, currentZoom) => {
        const preset = FIXED_LABEL_PRESET;
        if (currentZoom < preset.nodeMinZoom) return null;
        const x = Number(entity?.x) || 0;
        const y = Number(entity?.y) || 0;
        const { widthPx, heightPx } = measureTextSpriteSize(entity?.name || '', {
            fontSize: preset.nodeFontSize,
            fontWeight: 600,
            paddingX: 10,
            paddingY: 6
        });
        const width = widthPx * preset.nodeWorldScale;
        const height = heightPx * preset.nodeWorldScale;
        const labelCenterY = y - (GRAPH_NODE_VISUAL_RADIUS + preset.nodeOffset);
        return {
            left: x - width / 2,
            right: x + width / 2,
            top: labelCenterY - height / 2,
            bottom: labelCenterY + height / 2,
            centerX: x,
            centerY: labelCenterY
        };
    }, [measureTextSpriteSize]);

    const buildEntityScreenLookup = useCallback((rect, currentZoom, currentPan) => {
        const lookup = new Map();
        const ents = entitiesRef.current || [];
        for (let i = 0; i < ents.length; i += 1) {
            const entity = ents[i];
            const x = Number(entity?.x) || 0;
            const y = Number(entity?.y) || 0;
            lookup.set(entity.id, {
                worldX: x,
                worldY: y,
                screenX: rect.width / 2 + (x + currentPan.x) * currentZoom,
                screenY: rect.height / 2 + (y + currentPan.y) * currentZoom
            });
        }
        return lookup;
    }, []);

    const getRelationScreenGeometry = useCallback((relation, entityLookup, currentZoom) => {
        const source = entityLookup.get(relation?.source);
        const target = entityLookup.get(relation?.target);
        if (!source || !target) return null;

        const dx = target.screenX - source.screenX;
        const dy = target.screenY - source.screenY;
        const distancePx = Math.hypot(dx, dy) || 1;
        const dirX = dx / distancePx;
        const dirY = dy / distancePx;

        const startOffsetPx = (GRAPH_NODE_VISUAL_RADIUS + GRAPH_EDGE_START_PADDING) * currentZoom;
        const endOffsetPx = (GRAPH_NODE_VISUAL_RADIUS + GRAPH_ARROW_HEAD_LENGTH) * currentZoom;
        const startX = source.screenX + dirX * startOffsetPx;
        const startY = source.screenY + dirY * startOffsetPx;
        const endX = target.screenX - dirX * endOffsetPx;
        const endY = target.screenY - dirY * endOffsetPx;

        const midX = (startX + endX) / 2;
        const midY = (startY + endY) / 2;
        const normalX = -dirY;
        const normalY = dirX;
        const labelCenterX = midX + normalX * (GRAPH_RELATION_LABEL_OFFSET * currentZoom);
        const labelCenterY = midY + normalY * (GRAPH_RELATION_LABEL_OFFSET * currentZoom);

        const worldDistance = Math.hypot(target.worldX - source.worldX, target.worldY - source.worldY) || 0;
        const preset = FIXED_LABEL_PRESET;
        let labelRect = null;
        if (currentZoom >= preset.relationMinZoom && worldDistance >= GRAPH_NODE_VISUAL_RADIUS * 3.5) {
            const { widthPx, heightPx } = measureTextSpriteSize(getRelationDisplayName(relation) || '关系', {
                fontSize: preset.relationFontSize,
                fontWeight: 650,
                paddingX: preset.relationPaddingX,
                paddingY: preset.relationPaddingY
            });
            const width = widthPx * preset.relationWorldScale * currentZoom;
            const height = heightPx * preset.relationWorldScale * currentZoom;
            labelRect = {
                left: labelCenterX - width / 2,
                right: labelCenterX + width / 2,
                top: labelCenterY - height / 2,
                bottom: labelCenterY + height / 2,
                centerX: labelCenterX,
                centerY: labelCenterY
            };
        }

        return {
            startX,
            startY,
            endX,
            endY,
            labelRect
        };
    }, [measureTextSpriteSize]);

    const findEntityCircleAtScreen = useCallback((clientX, clientY) => {
        const container = containerRef.current;
        if (!container) return null;
        const rect = container.getBoundingClientRect();
        const localX = clientX - rect.left;
        const localY = clientY - rect.top;
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const currentPan = panRef.current;
        const ents = entitiesRef.current || [];
        const circlePaddingPx = Math.max(6, Math.min(20, 8 + currentZoom * 4));

        let nearestCircle = null;
        let nearestCircleDistSq = Number.POSITIVE_INFINITY;
        for (let i = ents.length - 1; i >= 0; i -= 1) {
            const entity = ents[i];
            const x = Number(entity?.x) || 0;
            const y = Number(entity?.y) || 0;
            const sx = rect.width / 2 + (x + currentPan.x) * currentZoom;
            const sy = rect.height / 2 + (y + currentPan.y) * currentZoom;
            const dx = localX - sx;
            const dy = localY - sy;
            const hitRadiusPx = GRAPH_NODE_VISUAL_RADIUS * currentZoom + circlePaddingPx;
            const distSq = dx * dx + dy * dy;
            if (distSq <= hitRadiusPx * hitRadiusPx && distSq < nearestCircleDistSq) {
                nearestCircle = entity;
                nearestCircleDistSq = distSq;
            }
        }
        return nearestCircle;
    }, []);

    const findEntityLabelAtScreen = useCallback((clientX, clientY) => {
        const container = containerRef.current;
        if (!container) return null;
        const rect = container.getBoundingClientRect();
        const localX = clientX - rect.left;
        const localY = clientY - rect.top;
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const currentPan = panRef.current;
        const ents = entitiesRef.current || [];
        const labelPaddingPx = Math.max(4, Math.min(14, 5 + currentZoom * 2.5));
        let nearestLabel = null;
        let nearestLabelDistSq = Number.POSITIVE_INFINITY;
        for (let i = ents.length - 1; i >= 0; i -= 1) {
            const entity = ents[i];
            const x = Number(entity?.x) || 0;
            const y = Number(entity?.y) || 0;
            const sx = rect.width / 2 + (x + currentPan.x) * currentZoom;
            const sy = rect.height / 2 + (y + currentPan.y) * currentZoom;
            const labelRect = getEntityLabelScreenRect(entity, sx, sy, currentZoom);
            if (!labelRect) continue;
            const hit =
                localX >= labelRect.left - labelPaddingPx &&
                localX <= labelRect.right + labelPaddingPx &&
                localY >= labelRect.top - labelPaddingPx &&
                localY <= labelRect.bottom + labelPaddingPx;
            if (!hit) continue;
            const dx = localX - labelRect.centerX;
            const dy = localY - labelRect.centerY;
            const distSq = dx * dx + dy * dy;
            if (distSq < nearestLabelDistSq) {
                nearestLabelDistSq = distSq;
                nearestLabel = entity;
            }
        }
        return nearestLabel;
    }, [getEntityLabelScreenRect]);

    // 先检测圆形节点，再检测文字区域，提升点击命中率
    const findEntityAtScreen = useCallback((clientX, clientY) => {
        return findEntityCircleAtScreen(clientX, clientY) || findEntityLabelAtScreen(clientX, clientY);
    }, [findEntityCircleAtScreen, findEntityLabelAtScreen]);

    const findNearestEntityAtScreen = useCallback((clientX, clientY, maxRadiusPx = 44) => {
        const container = containerRef.current;
        if (!container) return null;
        const rect = container.getBoundingClientRect();
        const localX = clientX - rect.left;
        const localY = clientY - rect.top;
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const currentPan = panRef.current;
        const ents = entitiesRef.current || [];
        const maxDistSq = maxRadiusPx * maxRadiusPx;
        let nearest = null;
        let minDistSq = Number.POSITIVE_INFINITY;

        for (let i = ents.length - 1; i >= 0; i -= 1) {
            const entity = ents[i];
            const x = Number(entity?.x) || 0;
            const y = Number(entity?.y) || 0;
            const sx = rect.width / 2 + (x + currentPan.x) * currentZoom;
            const sy = rect.height / 2 + (y + currentPan.y) * currentZoom;
            const dx = localX - sx;
            const dy = localY - sy;
            const distSq = dx * dx + dy * dy;
            if (distSq <= maxDistSq && distSq < minDistSq) {
                minDistSq = distSq;
                nearest = entity;
            }
        }

        return nearest;
    }, []);

    // 閺屻儲澹橀悙鐟板毊閻ㄥ嫬鐤勬担?
    const findEntityAt = useCallback((worldX, worldY) => {
        const ents = entitiesRef.current || [];
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const circlePaddingWorld = Math.max(6, Math.min(20, 8 + currentZoom * 4)) / currentZoom;
        const labelPaddingWorld = Math.max(4, Math.min(14, 5 + currentZoom * 2.5)) / currentZoom;

        let nearestCircle = null;
        let nearestCircleDistSq = Number.POSITIVE_INFINITY;
        for (let i = ents.length - 1; i >= 0; i -= 1) {
            const entity = ents[i];
            const x = Number(entity?.x) || 0;
            const y = Number(entity?.y) || 0;
            const dx = worldX - x;
            const dy = worldY - y;
            const hitRadiusWorld = GRAPH_NODE_VISUAL_RADIUS + circlePaddingWorld;
            const distSq = dx * dx + dy * dy;
            if (distSq <= hitRadiusWorld * hitRadiusWorld && distSq < nearestCircleDistSq) {
                nearestCircleDistSq = distSq;
                nearestCircle = entity;
            }
        }
        if (nearestCircle) return nearestCircle;

        let nearestLabel = null;
        let nearestLabelDistSq = Number.POSITIVE_INFINITY;
        for (let i = ents.length - 1; i >= 0; i -= 1) {
            const entity = ents[i];
            const labelRect = getEntityLabelWorldRect(entity, currentZoom);
            if (!labelRect) continue;
            const hit =
                worldX >= labelRect.left - labelPaddingWorld &&
                worldX <= labelRect.right + labelPaddingWorld &&
                worldY >= labelRect.top - labelPaddingWorld &&
                worldY <= labelRect.bottom + labelPaddingWorld;
            if (!hit) continue;
            const dx = worldX - labelRect.centerX;
            const dy = worldY - labelRect.centerY;
            const distSq = dx * dx + dy * dy;
            if (distSq < nearestLabelDistSq) {
                nearestLabelDistSq = distSq;
                nearestLabel = entity;
            }
        }
        return nearestLabel;
    }, [getEntityLabelWorldRect]);

    const resolveEntityByClick = useCallback((clientX, clientY, worldPos) => {
        return findEntityAtScreen(clientX, clientY) || findEntityAt(worldPos.x, worldPos.y);
    }, [findEntityAtScreen, findEntityAt]);

    const pointToSegmentDistanceSq = useCallback((px, py, x1, y1, x2, y2) => {
        const vx = x2 - x1;
        const vy = y2 - y1;
        const wx = px - x1;
        const wy = py - y1;
        const c1 = vx * wx + vy * wy;
        if (c1 <= 0) {
            const dx = px - x1;
            const dy = py - y1;
            return dx * dx + dy * dy;
        }
        const c2 = vx * vx + vy * vy;
        if (c2 <= c1) {
            const dx = px - x2;
            const dy = py - y2;
            return dx * dx + dy * dy;
        }
        const t = c1 / c2;
        const projX = x1 + t * vx;
        const projY = y1 + t * vy;
        const dx = px - projX;
        const dy = py - projY;
        return dx * dx + dy * dy;
    }, []);

    // 鐏炲繐绠烽崓蹇曠缁狙冨彠缁鎳℃稉顓ㄧ礉闁灝鍘ょ紓鈺傛杹閸氬骸鍨界€规艾浜哥粔?
    const findRelationAtScreen = useCallback((clientX, clientY) => {
        const container = containerRef.current;
        if (!container) return null;

        const rect = container.getBoundingClientRect();
        const localX = clientX - rect.left;
        const localY = clientY - rect.top;
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const currentPan = panRef.current;
        const rels = relationsRef.current || [];
        const entityLookup = buildEntityScreenLookup(rect, currentZoom, currentPan);
        const relationGeometries = rels
            .map((relation) => ({
                relation,
                geometry: getRelationScreenGeometry(relation, entityLookup, currentZoom)
            }))
            .filter((item) => Boolean(item.geometry));
        const lineHitThresholdPx = Math.max(10, Math.min(20, 12 + (2 / currentZoom)));
        const lineHitThresholdSq = lineHitThresholdPx * lineHitThresholdPx;
        const labelHitPaddingPx = Math.max(6, Math.min(16, 6 + currentZoom * 3));

        let nearestByLabel = null;
        let nearestLabelDistSq = Number.POSITIVE_INFINITY;
        for (let i = relationGeometries.length - 1; i >= 0; i -= 1) {
            const { relation, geometry } = relationGeometries[i];
            if (!geometry?.labelRect) continue;
            const { labelRect } = geometry;
            const hit =
                localX >= labelRect.left - labelHitPaddingPx &&
                localX <= labelRect.right + labelHitPaddingPx &&
                localY >= labelRect.top - labelHitPaddingPx &&
                localY <= labelRect.bottom + labelHitPaddingPx;
            if (!hit) continue;
            const dx = localX - labelRect.centerX;
            const dy = localY - labelRect.centerY;
            const distSq = dx * dx + dy * dy;
            if (distSq < nearestLabelDistSq) {
                nearestLabelDistSq = distSq;
                nearestByLabel = relation;
            }
        }
        if (nearestByLabel) return nearestByLabel;

        let nearestByLine = null;
        let nearestLineDistSq = Number.POSITIVE_INFINITY;
        for (let i = relationGeometries.length - 1; i >= 0; i -= 1) {
            const { relation, geometry } = relationGeometries[i];
            const distSq = pointToSegmentDistanceSq(
                localX,
                localY,
                geometry.startX,
                geometry.startY,
                geometry.endX,
                geometry.endY
            );
            if (distSq <= lineHitThresholdSq && distSq < nearestLineDistSq) {
                nearestLineDistSq = distSq;
                nearestByLine = relation;
            }
        }

        return nearestByLine;
    }, [buildEntityScreenLookup, getRelationScreenGeometry, pointToSegmentDistanceSq]);

    // 閺屻儲澹橀悙鐟板毊閻ㄥ嫬鍙х化?
    const findRelationAt = useCallback((worldX, worldY) => {
        const ents = entitiesRef.current || [];
        const rels = relationsRef.current || [];
        const entityById = new Map(ents.map((entity) => [entity.id, entity]));
        let nearestRelation = null;
        let minDistanceSq = Number.POSITIVE_INFINITY;
        const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);
        const hitThresholdWorld = Math.max(14 / currentZoom, 6);
        const hitThresholdSq = hitThresholdWorld * hitThresholdWorld;

        for (let i = rels.length - 1; i >= 0; i -= 1) {
            const relation = rels[i];
            const sourceEntity = entityById.get(relation?.source);
            const targetEntity = entityById.get(relation?.target);
            if (!sourceEntity || !targetEntity) continue;

            const sx = Number(sourceEntity?.x) || 0;
            const sy = Number(sourceEntity?.y) || 0;
            const tx = Number(targetEntity?.x) || 0;
            const ty = Number(targetEntity?.y) || 0;
            const dx = tx - sx;
            const dy = ty - sy;
            const distance = Math.hypot(dx, dy) || 1;
            const dirX = dx / distance;
            const dirY = dy / distance;
            const startX = sx + dirX * (GRAPH_NODE_VISUAL_RADIUS + GRAPH_EDGE_START_PADDING);
            const startY = sy + dirY * (GRAPH_NODE_VISUAL_RADIUS + GRAPH_EDGE_START_PADDING);
            const endX = tx - dirX * (GRAPH_NODE_VISUAL_RADIUS + GRAPH_ARROW_HEAD_LENGTH);
            const endY = ty - dirY * (GRAPH_NODE_VISUAL_RADIUS + GRAPH_ARROW_HEAD_LENGTH);

            const distSq = pointToSegmentDistanceSq(worldX, worldY, startX, startY, endX, endY);
            if (distSq <= hitThresholdSq && distSq < minDistanceSq) {
                minDistanceSq = distSq;
                nearestRelation = relation;
            }
        }

        return nearestRelation;
    }, [pointToSegmentDistanceSq]);

    // 榧犳爣浜嬩欢澶勭悊
    useEffect(() => {
        const targetEl = containerRef.current;
        if (!targetEl) return;

        const handleMouseDown = (e) => {
            const worldPos = screenToWorld(e.clientX, e.clientY);
            lastMousePosRef.current = { x: e.clientX, y: e.clientY };
            const currentAddMode = addModeRef.current;
            const currentRelationSource = relationSourceRef.current;
            const currentZoom = Math.max(0.3, Number(zoomRef.current) || 1);

            const entityCircleHit = findEntityCircleAtScreen(e.clientX, e.clientY);
            let entity = resolveEntityByClick(e.clientX, e.clientY, worldPos);

            if (!entity && currentAddMode === 'relation') {
                const relaxedRadiusPx = Math.max(30, Math.min(54, 34 + (10 / currentZoom)));
                entity = findNearestEntityAtScreen(e.clientX, e.clientY, relaxedRadiusPx) || null;
            }

            if (currentAddMode === 'relation') {
                if (entity) {
                    if (!currentRelationSource) {
                        setRelationSource(entity.id);
                        relationSourceRef.current = entity.id;
                        setSelectedEntity(entity.id);
                        setSelectedRelation(null);
                        showAppToast({
                            message: '已选择源实体类型，请点击目标实体类型',
                            intent: Intent.PRIMARY,
                            icon: 'new-link'
                        });
                    } else if (entity.id === currentRelationSource) {
                        setRelationSource(null);
                        relationSourceRef.current = null;
                        setSelectedEntity(entity.id);
                        setSelectedRelation(null);
                        showAppToast({
                            message: '已取消源实体类型，请重新选择',
                            intent: Intent.WARNING,
                            icon: 'undo'
                        });
                    } else if (entity.id !== currentRelationSource) {
                        const sourceId = currentRelationSource;
                        const targetId = entity.id;
                        setSelectedEntity(null);
                        setSelectedRelation(null);
                        setRelationSource(null);
                        relationSourceRef.current = null;
                        setAddMode(null);
                        addModeRef.current = null;
                        openRelationCreateDialog(sourceId, targetId);
                    }
                } else {
                    // 閸忓磭閮村Ο鈥崇础娑撳鍘戠拋绋挎躬缁岃櫣娅ф径鍕珛閸斻劎鏁剧敮鍐跨礉娓氬じ绨崗鍫モ偓澶嬬爱鐎圭偘缍嬮崘宥囆╅崝銊ュ煂閻╊喗鐖ｉ崠鍝勭厵
                    if (!currentRelationSource) {
                        setSelectedEntity(null);
                    }
                    setSelectedRelation(null);
                    isPanningRef.current = true;
                }
                return;
            }

            const relation = currentAddMode === 'entity'
                ? null
                : (findRelationAtScreen(e.clientX, e.clientY) || findRelationAt(worldPos.x, worldPos.y));

            if (relation && !entityCircleHit) {
                setSelectedRelation(relation.id);
                setSelectedEntity(null);
                return;
            }

            if (entity) {
                draggedEntityRef.current = entity;
                entity.fixed = true;
                entity.vx = 0;
                entity.vy = 0;
                setSelectedEntity(entity.id);
                setSelectedRelation(null);
            } else if (currentAddMode === 'entity') {
                openEntityBindingDialog(worldPos);
                setAddMode(null);
                addModeRef.current = null;
                previewScreenRef.current = null;
                hideEntityPlacementPreview();
            } else {
                setSelectedEntity(null);
                setSelectedRelation(null);
                isPanningRef.current = true;
            }
        };

        const handleMouseMove = (e) => {
            if (draggedEntityRef.current) {
                const worldPos = screenToWorld(e.clientX, e.clientY);
                draggedEntityRef.current.x = worldPos.x;
                draggedEntityRef.current.y = worldPos.y;
            } else if (isPanningRef.current) {
                const dx = (e.clientX - lastMousePosRef.current.x) / zoomRef.current;
                const dy = (e.clientY - lastMousePosRef.current.y) / zoomRef.current;
                setPan(prev => ({ x: prev.x + dx, y: prev.y + dy }));
                lastMousePosRef.current = { x: e.clientX, y: e.clientY };
            } else if (addMode === 'entity') {
                previewScreenRef.current = { x: e.clientX, y: e.clientY };
                moveEntityPlacementPreview(e.clientX, e.clientY);
            } else {
                previewScreenRef.current = null;
                hideEntityPlacementPreview();
            }

            if (!isPanningRef.current) {
                const worldPos = screenToWorld(e.clientX, e.clientY);
                const hoverEntity = resolveEntityByClick(e.clientX, e.clientY, worldPos);
                hoverEntityRef.current = hoverEntity ? hoverEntity.id : null;
            }
        };

        const handleMouseUp = () => {
            if (draggedEntityRef.current) {
                draggedEntityRef.current.fixed = false;
                draggedEntityRef.current = null;
                // 閸氬本顒為悩鑸碘偓?
                setEntities([...entitiesRef.current]);
            }
            isPanningRef.current = false;
        };

        const handleMouseLeave = () => {
            previewScreenRef.current = null;
            hideEntityPlacementPreview();
            hoverEntityRef.current = null;
            handleMouseUp();
        };

        const handleDoubleClick = (e) => {
            const worldPos = screenToWorld(e.clientX, e.clientY);
            const entityCircleHit = findEntityCircleAtScreen(e.clientX, e.clientY);
            const relation = findRelationAtScreen(e.clientX, e.clientY) || findRelationAt(worldPos.x, worldPos.y);
            if (relation && !entityCircleHit) {
                openEditRelationDialog(relation);
                return;
            }

            const entity = entityCircleHit || resolveEntityByClick(e.clientX, e.clientY, worldPos);
            if (entity) {
                openEditEntityDialog(entity);
                return;
            }
            if (relation) {
                openEditRelationDialog(relation);
            }
        };

        const handleWheel = (e) => {
            e.preventDefault();
            const delta = e.deltaY > 0 ? -0.1 : 0.1;
            setZoom(prev => Math.max(0.3, Math.min(3, prev + delta)));
        };

        targetEl.addEventListener('mousedown', handleMouseDown);
        targetEl.addEventListener('mousemove', handleMouseMove);
        targetEl.addEventListener('mouseup', handleMouseUp);
        targetEl.addEventListener('mouseleave', handleMouseLeave);
        targetEl.addEventListener('dblclick', handleDoubleClick);
        targetEl.addEventListener('wheel', handleWheel, { passive: false });

        return () => {
            targetEl.removeEventListener('mousedown', handleMouseDown);
            targetEl.removeEventListener('mousemove', handleMouseMove);
            targetEl.removeEventListener('mouseup', handleMouseUp);
            targetEl.removeEventListener('mouseleave', handleMouseLeave);
            targetEl.removeEventListener('dblclick', handleDoubleClick);
            targetEl.removeEventListener('wheel', handleWheel);
        };
    }, [screenToWorld, findEntityAtScreen, findNearestEntityAtScreen, findEntityCircleAtScreen, findEntityLabelAtScreen, findEntityAt, resolveEntityByClick, findRelationAtScreen, findRelationAt, addMode, relationSource, hideEntityPlacementPreview, moveEntityPlacementPreview, openEntityBindingDialog, openRelationCreateDialog]);

    // 闅忔満棰滆壊
    const getRandomColor = () => {
        const colors = ['#5DAEFF', '#7F9FBF', '#8AA3B8', '#5F748A', '#9CB2C7', '#6B7C8F', '#86A0B6', '#A7B6C5', '#708399', '#90A4B8'];
        return colors[Math.floor(Math.random() * colors.length)];
    };

    const openEditEntityDialog = (entity) => {
        if (!entity) return;
        const sourceType = String(entity?.source_type || '').trim().toLowerCase();
        const isUnstructured = sourceType === 'unstructured';
        const classKind = normalizeEntityKind(entity?.class_kind);
        const entityProperties = Array.isArray(entity?.properties) ? entity.properties : [];
        const sourceTableBinding = String(
            entity?.source_table ||
            entity?.table_name ||
            (!isUnstructured ? (entity?.original_name || '') : '') ||
            ''
        ).trim();
        const originalTableName = String(
            entity?.original_name ||
            sourceTableBinding ||
            ''
        ).trim();
        const implementationCode = String(
            entity?.implementation_code || extractImplementationCodeFromProperties(entityProperties)
        ).trim();
        const logicTitle = String(entity?.title || entity?.logic_title || entity?.name || '').trim();
        const logicContent = String(entity?.content || entity?.logic_content || '').trim();
        const logicInvolvedEntities = normalizeEntityTypeLabelArray(
            Array.isArray(entity?.involved_entities) ? entity.involved_entities : (
                entity?.involved_entities
                || entity?.involved_entity_list
                || extractPropertyValueFromProperties(entityProperties, 'involved_entities')
                || ''
            ),
        );

        const actionAgent = toEntityTypeLabel(String(
            entity?.agent
            || entity?.agent_entity_type
            || extractPropertyValueFromProperties(entityProperties, 'agent')
            || ''
        )).trim();
        const actionTarget = toEntityTypeLabel(String(
            entity?.target
            || entity?.target_entity_type
            || extractPropertyValueFromProperties(entityProperties, 'target')
            || ''
        )).trim();
        const actionPurpose = String(
            entity?.purpose || extractPropertyValueFromProperties(entityProperties, 'purpose') || ''
        ).trim();
        const actionManner = String(
            entity?.manner || extractPropertyValueFromProperties(entityProperties, 'manner') || ''
        ).trim();
        const actionInstanceRaw = (
            entity?.instance_pairs
            || entity?.instance_pairs_json
            || entity?.instance
            || extractPropertyValueFromProperties(entityProperties, 'instance_pairs')
            || extractPropertyValueFromProperties(entityProperties, 'instance')
        );
        const actionInstancePairs = normalizeActionInstancePairs(
            actionInstanceRaw,
            actionAgent,
            actionTarget,
        );

        const eventAtTime = String(
            entity?.at_time || entity?.atTime || extractPropertyValueFromProperties(entityProperties, 'at_time') || ''
        ).trim();
        const eventAtPlace = String(
            entity?.at_place || entity?.atPlace || extractPropertyValueFromProperties(entityProperties, 'at_place') || ''
        ).trim();
        const eventParticipant = normalizeEntityTypeLabelArray(
            entity?.has_participant_list
            || entity?.hasParticipantList
            || entity?.participant_types
            || entity?.has_participant
            || entity?.hasParticipant
            || extractPropertyValueFromProperties(entityProperties, 'has_participant_list')
            || extractPropertyValueFromProperties(entityProperties, 'has_participant')
            || ''
        );
        const eventHasResult = String(
            entity?.has_result || entity?.hasResult || extractPropertyValueFromProperties(entityProperties, 'has_result') || ''
        ).trim();
        const eventHasPrecondition = String(
            entity?.has_precondition
            || entity?.hasPrecondition
            || extractPropertyValueFromProperties(entityProperties, 'has_precondition')
            || ''
        ).trim();
        const eventInstanceRaw = (
            entity?.instance_values
            || entity?.instance
            || extractPropertyValueFromProperties(entityProperties, 'instance_values')
            || extractPropertyValueFromProperties(entityProperties, 'instance')
        );
        const eventInstanceValues = ensureEventInstanceRowsForEdit(
            eventInstanceRaw,
            eventParticipant,
        );

        const draftEditData = {
            ...entity,
            class_kind: classKind,
            source_type: sourceType || (sourceTableBinding ? 'structured' : 'unstructured'),
            source_table: sourceTableBinding,
            original_name: originalTableName || sourceTableBinding,
            implementation_code: implementationCode,
            title: logicTitle,
            content: logicContent,
            involved_entities: logicInvolvedEntities,
            agent: actionAgent,
            target: actionTarget,
            purpose: actionPurpose,
            manner: actionManner,
            instance_pairs: actionInstancePairs,
            at_time: eventAtTime,
            at_place: eventAtPlace,
            has_participant: eventParticipant,
            has_result: eventHasResult,
            has_precondition: eventHasPrecondition,
            instance_values: eventInstanceValues,
        };

        setEditType('entity');
        setEditData(draftEditData);
        setEditDialogOpen(true);

        if (!['action', 'event', 'logic'].includes(classKind)) return;
        const lookupEntityId = String(draftEditData?.id || '').trim();
        const lookupEntityName = String(
            draftEditData?.original_name
            || draftEditData?.display_name_zh
            || draftEditData?.name
            || entity?.original_name
            || ''
        ).trim();
        if (!lookupEntityId && !lookupEntityName) return;

        fetchEntityCoreDetail({
            kind: classKind,
            entityId: lookupEntityId,
            entityName: lookupEntityName,
        }).then((coreData) => {
            if (!coreData || typeof coreData !== 'object') return;
            setEditData((prev) => {
                const prevKind = normalizeEntityKind(prev?.class_kind);
                const prevId = String(prev?.id || '').trim();
                const prevName = String(prev?.name || prev?.display_name_zh || '').trim();
                const isSameEntity = lookupEntityId
                    ? prevId === lookupEntityId
                    : (prevKind === classKind && prevName === lookupEntityName);
                if (!isSameEntity || prevKind !== classKind) return prev;

                if (classKind === 'action') {
                    const prevAgent = toEntityTypeLabel(String(prev?.agent || '')).trim();
                    const prevTarget = toEntityTypeLabel(String(prev?.target || '')).trim();
                    const prevPurpose = String(prev?.purpose || '').trim();
                    const prevManner = String(prev?.manner || '').trim();
                    const prevImplementationCode = String(prev?.implementation_code || '').trim();

                    const coreAgent = toEntityTypeLabel(String(coreData?.agent || '')).trim();
                    const coreTarget = toEntityTypeLabel(String(coreData?.target || '')).trim();
                    const corePurpose = String(coreData?.purpose || '').trim();
                    const coreManner = String(coreData?.manner || '').trim();
                    const coreImplementationCode = String(coreData?.implementation_code || '').trim();

                    const nextAgent = coreAgent || prevAgent;
                    const nextTarget = coreTarget || prevTarget;
                    const coreInstancePairs = normalizeActionInstancePairs(
                        coreData?.instance_pairs || coreData?.instance_pairs_json || coreData?.instance,
                        nextAgent,
                        nextTarget,
                    );
                    const prevInstancePairs = normalizeActionInstancePairs(
                        prev?.instance_pairs || prev?.instance,
                        nextAgent,
                        nextTarget,
                    );
                    const nextInstancePairs = coreInstancePairs.length > 0 ? coreInstancePairs : prevInstancePairs;
                    return {
                        ...prev,
                        agent: nextAgent,
                        target: nextTarget,
                        purpose: corePurpose || prevPurpose,
                        manner: coreManner || prevManner,
                        implementation_code: coreImplementationCode || prevImplementationCode,
                        instance_pairs: nextInstancePairs,
                        instance: nextInstancePairs,
                    };
                }

                if (classKind === 'event') {
                    const prevAtTime = String(prev?.at_time || '').trim();
                    const prevAtPlace = String(prev?.at_place || '').trim();
                    const prevParticipant = normalizeEntityTypeLabelArray(prev?.has_participant);
                    const prevHasResult = String(prev?.has_result || '').trim();
                    const prevHasPrecondition = String(prev?.has_precondition || '').trim();

                    const coreAtTime = String(coreData?.at_time || '').trim();
                    const coreAtPlace = String(coreData?.at_place || '').trim();
                    const coreParticipant = normalizeEntityTypeLabelArray(
                        coreData?.has_participant_list
                        || coreData?.has_participant
                        || coreData?.has_participant_primary,
                    );
                    const coreHasResult = String(coreData?.has_result || '').trim();
                    const coreHasPrecondition = String(coreData?.has_precondition || '').trim();

                    const nextParticipant = coreParticipant.length > 0 ? coreParticipant : prevParticipant;
                    const coreInstanceValues = normalizeEventInstanceMaps(
                        coreData?.instance_values || coreData?.instance_maps || coreData?.instance,
                        nextParticipant,
                    );
                    const prevInstanceValues = normalizeEventInstanceMaps(
                        prev?.instance_values || prev?.instance,
                        nextParticipant,
                    );
                    const mergedInstanceValues = coreInstanceValues.length > 0 ? coreInstanceValues : prevInstanceValues;
                    const nextInstanceValues = ensureEventInstanceRowsForEdit(mergedInstanceValues, nextParticipant);
                    return {
                        ...prev,
                        at_time: coreAtTime || prevAtTime,
                        at_place: coreAtPlace || prevAtPlace,
                        has_participant: nextParticipant,
                        has_result: coreHasResult || prevHasResult,
                        has_precondition: coreHasPrecondition || prevHasPrecondition,
                        instance_values: nextInstanceValues,
                        instance: nextInstanceValues,
                    };
                }

                const coreTitle = String(coreData?.title || '').trim();
                const coreContent = String(coreData?.content || '').trim();
                const coreInvolvedEntities = normalizeEntityTypeLabelArray(coreData?.involved_entities);
                const prevInvolvedEntities = normalizeEntityTypeLabelArray(prev?.involved_entities);
                return {
                    ...prev,
                    title: coreTitle || String(prev?.title || '').trim(),
                    content: coreContent || String(prev?.content || '').trim(),
                    involved_entities: coreInvolvedEntities.length > 0 ? coreInvolvedEntities : prevInvolvedEntities,
                };
            });
        }).catch(() => {
            // Keep existing fallback values when core table query fails.
        });
    };

    const openEditRelationDialog = (relation) => {
        if (!relation) return;
        const originalRelationName = String(
            relation?.original_name
            || relation?.relation_type
            || relation?.action
            || relation?.name
            || ''
        ).trim();
        setEditType('relation');
        setEditData({
            ...relation,
            color: RELATION_EDGE_COLOR,
            relation_type: originalRelationName || String(relation?.relation_type || '').trim(),
            original_name: originalRelationName || String(relation?.original_name || '').trim(),
        });
        setEditDialogOpen(true);
    };

    // 淇濆瓨缂栬緫
    const handleSaveEdit = async () => {
        let nextEntities = entities;
        let nextRelations = relations;
        let syncEntityPayload = null;

        if (editType === 'entity') {
            const classKind = normalizeEntityKind(editData?.class_kind);
            const selectableEntityTypes = Array.from(
                new Set(
                    entities
                        .filter((item) => normalizeEntityKind(item?.class_kind) === 'entity')
                        .map((item) => toEntityTypeLabel(String(item?.name || item?.display_name_zh || '').trim()))
                        .filter(Boolean),
                ),
            );
            const selectableEntityTypeSet = new Set(selectableEntityTypes.map((item) => item.toLowerCase()));

            const sourceType = String(editData?.source_type || '').trim().toLowerCase();
            const sourceTable = String(editData?.source_table || '').trim();
            const nextSourceType = sourceType || (sourceTable ? 'structured' : 'unstructured');
            const normalizedOriginalName = nextSourceType === 'structured'
                ? (sourceTable || String(editData?.original_name || '').trim() || String(editData?.name || '').trim())
                : (String(editData?.original_name || '').trim() || String(editData?.name || '').trim());
            const implementationCode = String(editData?.implementation_code || '').trim();
            let nextProperties = Array.isArray(editData?.properties)
                ? normalizeProperties(editData.properties)
                : [];
            nextProperties = nextProperties.filter((prop) => !/^implementation_code\s*:/i.test(String(prop || '').trim()));

            let savedDataRaw = {
                ...editData,
                source_type: nextSourceType,
                source_table: sourceTable,
                original_name: normalizedOriginalName,
                properties: nextProperties,
                vx: 0,
                vy: 0,
            };

            if (classKind === 'logic') {
                const title = String(editData?.title || editData?.logic_title || '').trim();
                const content = String(editData?.content || editData?.logic_content || '').trim();
                const involvedEntities = normalizeEntityTypeLabelArray(editData?.involved_entities);
                if (!title) {
                    showToast('Logic 的 title 不能为空', Intent.DANGER);
                    return;
                }
                if (!content) {
                    showToast('Logic 的 content 不能为空', Intent.DANGER);
                    return;
                }
                if (involvedEntities.length === 0) {
                    showToast('Logic 的 involved_entities 不能为空', Intent.DANGER);
                    return;
                }
                const invalid = involvedEntities.filter((name) => !selectableEntityTypeSet.has(String(name).toLowerCase()));
                if (invalid.length > 0) {
                    showToast(`Logic 的 involved_entities 包含不存在的实体类型: ${invalid.join('、')}`, Intent.DANGER);
                    return;
                }
                savedDataRaw = {
                    ...savedDataRaw,
                    name: title,
                    display_name_zh: title,
                    title,
                    logic_title: title,
                    content,
                    logic_content: content,
                    involved_entities: involvedEntities,
                };
            } else if (classKind === 'action') {
                const agent = toEntityTypeLabel(String(editData?.agent || '')).trim();
                const target = toEntityTypeLabel(String(editData?.target || '')).trim();
                const purpose = String(editData?.purpose || '').trim();
                const manner = String(editData?.manner || '').trim();
                const instanceRows = Array.isArray(editData?.instance_pairs) ? editData.instance_pairs : [];
                const hasHalfFilledRow = instanceRows.some((row) => {
                    const agentValue = String(row?.agent || '').trim();
                    const targetValue = String(row?.target || '').trim();
                    return Boolean(agentValue || targetValue) && !(agentValue && targetValue);
                });
                const instancePairs = normalizeActionInstancePairs(instanceRows, agent, target);
                if (!agent) {
                    showToast('Action 的 agent 不能为空', Intent.DANGER);
                    return;
                }
                if (!target) {
                    showToast('Action 的 target 不能为空', Intent.DANGER);
                    return;
                }
                if (!selectableEntityTypeSet.has(agent.toLowerCase()) || !selectableEntityTypeSet.has(target.toLowerCase())) {
                    showToast('Action 的 agent/target 必须选择已有实体类型', Intent.DANGER);
                    return;
                }
                if (!purpose) {
                    showToast('Action 的 purpose 不能为空', Intent.DANGER);
                    return;
                }
                if (!manner) {
                    showToast('Action 的 manner 不能为空', Intent.DANGER);
                    return;
                }
                if (!implementationCode) {
                    showToast('Action 的 implementation_code 不能为空', Intent.DANGER);
                    return;
                }
                if (hasHalfFilledRow || instancePairs.length === 0) {
                    showToast('Action 的 instance 需要完整填写 agent/target 实例值，且至少一组', Intent.DANGER);
                    return;
                }
                nextProperties.push(`implementation_code:${implementationCode}`);
                savedDataRaw = {
                    ...savedDataRaw,
                    implementation_code: implementationCode,
                    properties: nextProperties,
                    agent,
                    target,
                    purpose,
                    manner,
                    instance_pairs: instancePairs,
                    instance: instancePairs,
                };
            } else if (classKind === 'event') {
                const atTime = String(editData?.at_time || '').trim();
                const atPlace = String(editData?.at_place || '').trim();
                const hasParticipant = normalizeEntityTypeLabelArray(editData?.has_participant);
                const hasResult = String(editData?.has_result || '').trim();
                const hasPrecondition = String(editData?.has_precondition || '').trim();
                const rawInstanceRows = Array.isArray(editData?.instance_values)
                    ? editData.instance_values
                    : ensureEventInstanceRowsForEdit(editData?.instance_values || editData?.instance, hasParticipant);
                const alignedRows = rawInstanceRows
                    .map((row) => normalizeEventInstanceMapRow(row, hasParticipant))
                    .filter((row) => Object.keys(row).length > 0);
                const hasHalfFilledRow = alignedRows.some((row) => {
                    const values = hasParticipant.map((entityType) => String(row?.[entityType] || '').trim());
                    const filledCount = values.filter(Boolean).length;
                    return filledCount > 0 && filledCount < hasParticipant.length;
                });
                const instanceValues = alignedRows
                    .filter((row) => hasParticipant.every((entityType) => String(row?.[entityType] || '').trim()))
                    .map((row) => {
                        const normalizedRow = {};
                        hasParticipant.forEach((entityType) => {
                            normalizedRow[entityType] = String(row?.[entityType] || '').trim();
                        });
                        return normalizedRow;
                    });
                if (!atTime) {
                    showToast('Event 的 at_time 不能为空', Intent.DANGER);
                    return;
                }
                if (!atPlace) {
                    showToast('Event 的 at_place 不能为空', Intent.DANGER);
                    return;
                }
                if (hasParticipant.length === 0) {
                    showToast('Event 的 has_participant 不能为空', Intent.DANGER);
                    return;
                }
                const invalidParticipants = hasParticipant.filter((name) => !selectableEntityTypeSet.has(String(name).toLowerCase()));
                if (invalidParticipants.length > 0) {
                    showToast('Event 的 has_participant 必须选择已有实体类型', Intent.DANGER);
                    return;
                }
                if (!hasResult) {
                    showToast('Event 的 has_result 不能为空', Intent.DANGER);
                    return;
                }
                if (!hasPrecondition) {
                    showToast('Event 的 has_precondition 不能为空', Intent.DANGER);
                    return;
                }
                if (hasHalfFilledRow || instanceValues.length === 0) {
                    showToast('Event 的 instance 需要按每组字典完整填写所有 participant 实例值，且至少一组', Intent.DANGER);
                    return;
                }
                savedDataRaw = {
                    ...savedDataRaw,
                    at_time: atTime,
                    at_place: atPlace,
                    has_participant: hasParticipant,
                    has_result: hasResult,
                    has_precondition: hasPrecondition,
                    instance_values: instanceValues,
                    instance: instanceValues,
                };
            } else {
                const editedEntityName = String(editData?.name || '').trim();
                if (!editedEntityName) {
                    showToast('实体类型名称不能为空', Intent.DANGER);
                    return;
                }
                if (hasDuplicateEntityTypeName(editedEntityName, editData?.id)) {
                    showToast('实体类型名称已存在，请重新命名', Intent.DANGER);
                    return;
                }
                savedDataRaw = {
                    ...savedDataRaw,
                    implementation_code: implementationCode,
                };
            }

            nextEntities = entities.map((e, idx) => (
                e.id === editData.id
                    ? normalizeEntityForRender(savedDataRaw, idx)
                    : e
            ));
            setEntities(nextEntities);
            if (['action', 'event', 'logic'].includes(classKind)) {
                const entityId = String(editData?.id || '').trim();
                if (entityId) {
                    syncEntityPayload = { id: entityId, kind: classKind };
                }
            }
        } else {
            const relationTypeName = String(
                editData?.relation_type ||
                editData?.original_name ||
                editData?.name ||
                ''
            ).trim() || 'related_to';
            const displayName = String(editData?.name || relationTypeName).trim() || relationTypeName;
            const savedRelation = {
                ...editData,
                name: displayName,
                relation_type: relationTypeName,
                original_name: relationTypeName,
                color: RELATION_EDGE_COLOR,
            };
            nextRelations = relations.map((r) => (r.id === editData.id ? savedRelation : r));
            setRelations(nextRelations);
        }

        setEditDialogOpen(false);
        const saved = await persistModelSnapshot(nextEntities, nextRelations, {
            silentSuccess: true,
            syncEntity: syncEntityPayload,
        });
        if (saved) {
            showToast('编辑内容已保存并同步到模型与数据库', Intent.SUCCESS);
        }
    };

    // 鍒犻櫎
    const handleDelete = () => {
        if (selectedEntity) {
            setEntities(entities.filter(e => e.id !== selectedEntity));
            setRelations(relations.filter(r => r.source !== selectedEntity && r.target !== selectedEntity));
            setSelectedEntity(null);
        } else if (selectedRelation) {
            setRelations(relations.filter(r => r.id !== selectedRelation));
            setSelectedRelation(null);
        }
    };

    // 閲嶆柊甯冨眬
    const handleResetLayout = () => {
        const angleStep = (2 * Math.PI) / entities.length;
        const radius = Math.max(150, entities.length * 35);
        const newEntities = entities.map((e, i) => ({
            ...e,
            x: Math.cos(angleStep * i - Math.PI / 2) * radius,
            y: Math.sin(angleStep * i - Math.PI / 2) * radius,
            vx: 0,
            vy: 0,
            fixed: false
        }));
        setEntities(newEntities);
        setPan({ x: 0, y: 0 });
        setZoom(1);
    };

    const handleClearCanvas = () => {
        if (entities.length === 0 && relations.length === 0) return;
        const confirmed = window.confirm('确定清空当前画布中的所有元素吗？此操作不可恢复。');
        if (!confirmed) return;

        setEntities([]);
        setRelations([]);
        setSelectedEntity(null);
        setSelectedRelation(null);
        setRelationSource(null);
        relationSourceRef.current = null;
        setAddMode(null);
        addModeRef.current = null;
        closeRelationCreateDialog();
        setModelLoaded(true);
        showToast('当前画布已清空', Intent.SUCCESS);
    };

    const getSelectedInfo = () => {
        if (selectedEntity) return entities.find(e => e.id === selectedEntity);
        if (selectedRelation) return relations.find(r => r.id === selectedRelation);
        return null;
    };

    const selectedInfo = getSelectedInfo();
    const relationCreateSourceEntity = entities.find((item) => item.id === relationCreateDraft.source);
    const relationCreateTargetEntity = entities.find((item) => item.id === relationCreateDraft.target);
    const editEntityKind = normalizeEntityKind(editData?.class_kind);
    const editEntityTypeOptions = useMemo(() => {
        const options = [];
        const seen = new Set();
        const pushOption = (rawValue) => {
            const value = toEntityTypeLabel(String(rawValue || '').trim());
            if (!value) return;
            const key = value.toLowerCase();
            if (seen.has(key)) return;
            seen.add(key);
            options.push(value);
        };
        entities
            .filter((item) => normalizeEntityKind(item?.class_kind) === 'entity')
            .forEach((item) => pushOption(item?.name || item?.display_name_zh));
        pushOption(editData?.agent);
        pushOption(editData?.target);
        normalizeEventParticipantTypes(editData?.has_participant).forEach((item) => pushOption(item));
        normalizeEntityTypeLabelArray(editData?.involved_entities).forEach((item) => pushOption(item));
        return options;
    }, [entities, editData, normalizeEntityTypeLabelArray, toEntityTypeLabel]);
    const selectedInvolvedEntities = useMemo(
        () => normalizeEntityTypeLabelArray(editData?.involved_entities),
        [editData?.involved_entities, normalizeEntityTypeLabelArray],
    );
    const selectedInvolvedEntitySet = useMemo(
        () => new Set(selectedInvolvedEntities.map((item) => String(item || '').toLowerCase())),
        [selectedInvolvedEntities],
    );
    const filterEntityTypeOption = useCallback((query, item) => {
        const normalizedQuery = String(query || '').trim().toLowerCase();
        if (!normalizedQuery) return true;
        return String(item || '').toLowerCase().includes(normalizedQuery);
    }, []);
    const renderEntityTypeOption = useCallback((item, { handleClick, modifiers }) => {
        if (!modifiers.matchesPredicate) return null;
        const normalized = String(item || '').trim().toLowerCase();
        const isSelected = selectedInvolvedEntitySet.has(normalized);
        return (
            <MenuItem
                key={item}
                text={item}
                active={modifiers.active}
                onClick={handleClick}
                shouldDismissPopover={false}
                icon={isSelected ? 'tick' : 'blank'}
                className={isSelected ? 'logic-involved-option-selected' : undefined}
            />
        );
    }, [selectedInvolvedEntitySet]);
    const toggleInvolvedEntity = useCallback((item) => {
        const normalized = String(item || '').trim();
        if (!normalized) return;
        setEditData((prev) => {
            const current = normalizeEntityTypeLabelArray(prev?.involved_entities);
            const exists = current.some((value) => value.toLowerCase() === normalized.toLowerCase());
            const next = exists
                ? current.filter((value) => value.toLowerCase() !== normalized.toLowerCase())
                : [...current, normalized];
            return { ...prev, involved_entities: next };
        });
    }, [normalizeEntityTypeLabelArray]);
    const removeInvolvedEntity = useCallback((item) => {
        const normalized = String(item || '').trim();
        if (!normalized) return;
        setEditData((prev) => {
            const current = normalizeEntityTypeLabelArray(prev?.involved_entities);
            const next = current.filter((value) => value.toLowerCase() !== normalized.toLowerCase());
            return { ...prev, involved_entities: next };
        });
    }, [normalizeEntityTypeLabelArray]);
    const selectedEventParticipants = useMemo(
        () => normalizeEventParticipantTypes(editData?.has_participant),
        [editData?.has_participant],
    );
    const eventInstanceRowsForEdit = useMemo(
        () => ensureEventInstanceRowsForEdit(
            editData?.instance_values || editData?.instance,
            selectedEventParticipants,
        ),
        [editData?.instance_values, editData?.instance, selectedEventParticipants],
    );
    const selectedEventParticipantSet = useMemo(
        () => new Set(selectedEventParticipants.map((item) => String(item || '').toLowerCase())),
        [selectedEventParticipants],
    );
    const renderEventParticipantOption = useCallback((item, { handleClick, modifiers }) => {
        if (!modifiers.matchesPredicate) return null;
        const normalized = String(item || '').trim().toLowerCase();
        const isSelected = selectedEventParticipantSet.has(normalized);
        return (
            <MenuItem
                key={item}
                text={item}
                active={modifiers.active}
                onClick={handleClick}
                shouldDismissPopover={false}
                icon={isSelected ? 'tick' : 'blank'}
                className={isSelected ? 'logic-involved-option-selected' : undefined}
            />
        );
    }, [selectedEventParticipantSet]);
    const toggleEventParticipant = useCallback((item) => {
        const normalized = String(item || '').trim();
        if (!normalized) return;
        setEditData((prev) => {
            const current = normalizeEntityTypeLabelArray(prev?.has_participant);
            const exists = current.some((value) => value.toLowerCase() === normalized.toLowerCase());
            const nextParticipants = exists
                ? current.filter((value) => value.toLowerCase() !== normalized.toLowerCase())
                : [...current, normalized];
            const currentRows = ensureEventInstanceRowsForEdit(
                prev?.instance_values || prev?.instance,
                current,
            );
            const nextInstances = nextParticipants.length > 0
                ? currentRows.map((row) => normalizeEventInstanceMapRow(row, nextParticipants))
                : [];
            return {
                ...prev,
                has_participant: nextParticipants,
                instance_values: nextInstances,
                instance: nextInstances,
            };
        });
    }, [normalizeEntityTypeLabelArray]);
    const removeEventParticipant = useCallback((item) => {
        const normalized = String(item || '').trim();
        if (!normalized) return;
        setEditData((prev) => {
            const current = normalizeEntityTypeLabelArray(prev?.has_participant);
            const nextParticipants = current.filter((value) => value.toLowerCase() !== normalized.toLowerCase());
            const currentRows = ensureEventInstanceRowsForEdit(
                prev?.instance_values || prev?.instance,
                current,
            );
            const nextInstances = nextParticipants.length > 0
                ? currentRows.map((row) => normalizeEventInstanceMapRow(row, nextParticipants))
                : [];
            return {
                ...prev,
                has_participant: nextParticipants,
                instance_values: nextInstances,
                instance: nextInstances,
            };
        });
    }, [normalizeEntityTypeLabelArray]);

    return (
        <div className="page-container ontology-modeling">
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

            <Card elevation={Elevation.TWO} className="page-card modeling-card">
                {/* 工具栏 */}
                <div className="modeling-toolbar">
                    <ButtonGroup>
                        <Tooltip content="添加实体类型（点击画布放置）">
                            <Button
                                icon="cube-add"
                                intent={addMode === 'entity' ? Intent.PRIMARY : Intent.NONE}
                                onClick={() => {
                                    const next = addMode === 'entity' ? null : 'entity';
                                    setAddMode(next);
                                    addModeRef.current = next;
                                    if (next !== 'relation') {
                                        setRelationSource(null);
                                        relationSourceRef.current = null;
                                    }
                                    if (next !== 'entity') {
                                        hideEntityPlacementPreview();
                                    }
                                }}
                            >
                                添加实体类型
                            </Button>
                        </Tooltip>
                        <Tooltip content="添加关系（先点源实体，再点目标实体）">
                            <Button
                                icon="new-link"
                                intent={addMode === 'relation' ? Intent.PRIMARY : Intent.NONE}
                                onClick={() => {
                                    const next = addMode === 'relation' ? null : 'relation';
                                    setAddMode(next);
                                    addModeRef.current = next;
                                    setRelationSource(null);
                                    relationSourceRef.current = null;
                                    hideEntityPlacementPreview();
                                }}
                            >
                                添加关系
                            </Button>
                        </Tooltip>
                    </ButtonGroup>

                    <Divider />

                    <ButtonGroup>
                        <Tooltip content="删除选中">
                            <Button
                                icon="trash"
                                intent={Intent.DANGER}
                                disabled={!selectedEntity && !selectedRelation}
                                onClick={handleDelete}
                            />
                        </Tooltip>
                        <Tooltip content="编辑选中">
                            <Button
                                icon="edit"
                                disabled={!selectedEntity && !selectedRelation}
                                onClick={() => {
                                    if (selectedEntity) {
                                        openEditEntityDialog(entities.find(e => e.id === selectedEntity));
                                    } else if (selectedRelation) {
                                        openEditRelationDialog(relations.find(r => r.id === selectedRelation));
                                    }
                                }}
                            />
                        </Tooltip>
                    </ButtonGroup>

                    <Divider />

                    <ButtonGroup>
                        <Tooltip content="重新布局">
                            <Button icon="layout-auto" onClick={handleResetLayout} />
                        </Tooltip>
                        <Tooltip content="放大">
                            <Button icon="zoom-in" onClick={() => setZoom(z => Math.min(3, z + 0.2))} />
                        </Tooltip>
                        <Tooltip content="缩小">
                            <Button icon="zoom-out" onClick={() => setZoom(z => Math.max(0.3, z - 0.2))} />
                        </Tooltip>
                        <Tooltip content="重置视图">
                            <Button icon="zoom-to-fit" onClick={() => { setZoom(1); setPan({ x: 0, y: 0 }); }} />
                        </Tooltip>
                    </ButtonGroup>

                    <Divider />

                    <Switch
                        checked={autoLayout}
                        label="自动布局"
                        onChange={(e) => setAutoLayout(e.target.checked)}
                    />

                    <div className="model-persist-actions">
                        <ButtonGroup>
                            <Tooltip content="保存当前模型到后端">
                                <Button icon="floppy-disk" onClick={handleSaveModel}>
                                    保存模型
                                </Button>
                            </Tooltip>
                            <Tooltip content="从后端加载最新模型">
                                <Button
                                    icon="refresh"
                                    onClick={() => loadLatestModel({ withLoading: true, loadingText: '正在刷新本体模型...' })}
                                >
                                    加载模型
                                </Button>
                            </Tooltip>
                            <Tooltip content="清空当前画布中的实体和关系">
                                <Button
                                    icon="clean"
                                    onClick={handleClearCanvas}
                                    disabled={entities.length === 0 && relations.length === 0}
                                >
                                    清空画布
                                </Button>
                            </Tooltip>
                        </ButtonGroup>
                        <div className="model-io-actions">
                            <Tooltip content="从本地文件导入本体模型（.ttl 或 .md）">
                                <Button
                                    icon="import"
                                    intent={Intent.PRIMARY}
                                    className="import-model-btn"
                                    loading={importingModel}
                                    onClick={handleTriggerImportModel}
                                >
                                    导入本体模型
                                </Button>
                            </Tooltip>
                            <Tooltip content="将当前本体模型导出为 TTL 文件">
                                <Button
                                    icon="export"
                                    intent={Intent.PRIMARY}
                                    className="import-model-btn"
                                    loading={exportingModel}
                                    onClick={handleExportModelTtl}
                                >
                                    导出本体模型
                                </Button>
                            </Tooltip>
                            <Tooltip content="选择已发布版本并实例化写入 Neo4j">
                                <Button
                                    icon="cloud-upload"
                                    className="deploy-ontology-btn"
                                    onClick={openDeployDialog}
                                >
                                    本体实例化
                                </Button>
                            </Tooltip>
                        </div>
                    </div>

                    <div className="toolbar-spacer" />

                    <div className="zoom-indicator">
                        <Icon icon="zoom-in" />
                        <span>{Math.round(zoom * 100)}%</span>
                    </div>
                </div>

                {/* 模式指示器 */}
                {addMode && (
                    <div className="mode-indicator">
                        {addMode === 'entity' && (
                            <Tag intent={Intent.PRIMARY} large icon="cube-add">
                                点击画布添加实体类型
                            </Tag>
                        )}
                        {addMode === 'relation' && (
                            <Tag intent={Intent.PRIMARY} large icon="new-link">
                                {relationSource ? '点击目标实体类型完成连接' : '点击源实体类型开始连接'}
                            </Tag>
                        )}
                        <Button
                            minimal
                            icon="cross"
                            onClick={() => {
                                setAddMode(null);
                                addModeRef.current = null;
                                setRelationSource(null);
                                relationSourceRef.current = null;
                                hideEntityPlacementPreview();
                            }}
                        />
                    </div>
                )}

                <div className="version-toolbar">
                    <div className="version-publish">
                        <Icon icon="history" size={14} />
                        <span className="version-title">本体模型版本管理</span>
                        <InputGroup
                            small
                            placeholder="输入版本名称"
                            value={versionName}
                            intent={versionNameError ? Intent.DANGER : Intent.NONE}
                            onChange={(e) => {
                                const value = e.target.value;
                                setVersionName(value);
                                const err = value.trim() ? validateVersionName(value) : '';
                                setVersionNameError(err);
                            }}
                            style={{ width: 260 }}
                        />
                        <Button
                            small
                            intent={Intent.PRIMARY}
                            icon="endorsed"
                            loading={publishingVersion}
                            disabled={!versionName.trim() || !!versionNameError}
                            onClick={handlePublishVersion}
                        >
                            发布版本
                        </Button>
                        <span className={`version-name-tip ${versionNameError ? 'error' : ''}`}>
                            {versionNameError || `仅支持中英文/数字/空格/_/-，且长度不超过${VERSION_NAME_MAX_LEN}个字符`}
                        </span>
                    </div>
                    <div className="version-picker">
                        {versions.length === 0 ? (
                            <Tag minimal>暂无版本</Tag>
                        ) : (
                            <>
                                <div className="version-picker-top">
                                    <div className="bp5-html-select version-select">
                                        <select
                                            value={selectedVersionId}
                                            onChange={(e) => setSelectedVersionId(e.target.value)}
                                        >
                                            {versions.map((version) => (
                                                <option key={version.id} value={version.id}>
                                                    {formatVersionOption(version)}
                                                </option>
                                            ))}
                                        </select>
                                    </div>
                                    <div className="version-action-group">
                                        <Button
                                            small
                                            icon="eye-open"
                                            onClick={() => handlePreviewVersion()}
                                            disabled={!selectedVersion}
                                        />
                                        <Button
                                            small
                                            intent={Intent.WARNING}
                                            icon="history"
                                            onClick={() => handleRollbackVersion()}
                                            disabled={!selectedVersion}
                                        />
                                        <Button
                                            small
                                            intent={Intent.DANGER}
                                            icon="trash"
                                            loading={deletingVersion}
                                            onClick={() => handleDeleteVersion()}
                                            disabled={!selectedVersion}
                                        />
                                    </div>
                                </div>
                                {selectedVersion && (
                                    <div className="version-meta">
                                        <Tag className="version-meta-tag tag-version-name" icon="tag">
                                            {`版本名称：${selectedVersion.name}`}
                                        </Tag>
                                        <Tag className="version-meta-tag tag-published-time" icon="endorsed">
                                            {`发布时间：${formatVersionTime(selectedVersion.published_at)}`}
                                        </Tag>
                                    </div>
                                )}
                            </>
                        )}
                    </div>
                </div>

                <input
                    ref={importInputRef}
                    type="file"
                    accept={importFormat === 'md' ? '.md,text/markdown,text/plain' : '.ttl,text/turtle,text/plain'}
                    style={{ display: 'none' }}
                    onChange={handleImportModelFile}
                />

                <Dialog
                    isOpen={importingModel && importFormat === 'ttl'}
                    canEscapeKeyClose={false}
                    canOutsideClickClose={false}
                    onClose={() => {}}
                    title="本体模型导入中"
                    icon="import"
                    style={{ width: 360 }}
                >
                    <DialogBody>
                        <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', padding: '20px 0', gap: 16 }}>
                            <Spinner size={40} />
                            <div style={{ color: '#5c7080', fontSize: 13, textAlign: 'center' }}>
                                正在解析并保存您的 TTL 本体模型...<br />
                                请稍候，导入完成后会自动刷新画布。
                            </div>
                        </div>
                    </DialogBody>
                </Dialog>

                <Dialog
                    isOpen={llmProcessing}
                    canEscapeKeyClose={false}
                    canOutsideClickClose={false}
                    onClose={() => {
                        if (llmAbortControllerRef.current) {
                            llmAbortControllerRef.current.abort();
                        }
                        setLlmProcessing(false);
                    }}
                    title="Markdown 转换中"
                    icon="automatic-updates"
                    style={{ width: 360 }}
                >
                    <DialogBody>
                        <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', padding: '20px 0', gap: 16 }}>
                            <Spinner size={40} />
                            <div style={{ color: '#5c7080', fontSize: 13, textAlign: 'center' }}>
                                正在按固定模板解析并转换您的 Markdown 文档...<br />
                                请稍候，系统会直接生成对应的 TTL 内容。
                            </div>
                        </div>
                    </DialogBody>
                    <DialogFooter
                        actions={
                            <Button
                                onClick={() => {
                                    if (llmAbortControllerRef.current) {
                                        llmAbortControllerRef.current.abort();
                                    }
                                    setLlmProcessing(false);
                                }}
                            >
                                取消转换
                            </Button>
                        }
                    />
                </Dialog>

                <Dialog
                    isOpen={importDialogOpen}
                    onClose={() => setImportDialogOpen(false)}
                    title="导入本体模型"
                    icon="import"
                    style={{ width: 720 }}
                >
                    <DialogBody>
                        <p style={{ marginBottom: 16, color: '#5c7080' }}>请选择导入文件的格式：</p>
                        <div style={{ display: 'flex', gap: 12 }}>
                            <Card
                                interactive
                                elevation={importFormat === 'ttl' ? Elevation.THREE : Elevation.ONE}
                                onClick={() => setImportFormat('ttl')}
                                style={{
                                    flex: 1,
                                    textAlign: 'center',
                                    padding: '20px 12px',
                                    border: importFormat === 'ttl' ? '2px solid #2b95d6' : '2px solid transparent',
                                    cursor: 'pointer',
                                }}
                            >
                                <Icon icon="document" size={28} style={{ marginBottom: 8, color: '#2b95d6' }} />
                                <div style={{ fontWeight: 600, fontSize: 15, marginBottom: 4 }}>.ttl 文件</div>
                                <div style={{ fontSize: 12, color: '#8a9ba8' }}>直接导入 Turtle 格式本体</div>
                            </Card>
                            <Card
                                interactive
                                elevation={importFormat === 'md' ? Elevation.THREE : Elevation.ONE}
                                onClick={() => setImportFormat('md')}
                                style={{
                                    flex: 1,
                                    textAlign: 'center',
                                    padding: '20px 12px',
                                    border: importFormat === 'md' ? '2px solid #2b95d6' : '2px solid transparent',
                                    cursor: 'pointer',
                                }}
                            >
                                <Icon icon="manual" size={28} style={{ marginBottom: 8, color: '#29a634' }} />
                                <div style={{ fontWeight: 600, fontSize: 15, marginBottom: 4 }}>.md 文档</div>
                                <div style={{ fontSize: 12, color: '#8a9ba8' }}>按固定模板代码转换为 TTL</div>
                            </Card>
                        </div>
                        {importFormat === 'md' && (
                            <div style={{ marginTop: 14, display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'nowrap' }}>
                                <Icon icon="info-sign" size={14} style={{ color: '#5c7080' }} />
                                <span style={{ fontSize: 13, color: '#5c7080', flex: 1, minWidth: 0, whiteSpace: 'nowrap' }}>请按系统模板填写 .md 文档，上传后将直接用代码转换为 .ttl。</span>
                                <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexShrink: 0 }}>
                                    <Button
                                        small
                                        minimal
                                        icon="download"
                                        intent={Intent.PRIMARY}
                                        style={{ padding: '2px 6px', minHeight: 24, lineHeight: '20px' }}
                                        onClick={handleDownloadMdTemplate}
                                    >
                                        下载模板
                                    </Button>
                                    <Button
                                        small
                                        minimal
                                        icon="document-share"
                                        intent={Intent.PRIMARY}
                                        style={{ padding: '2px 6px', minHeight: 24, lineHeight: '20px' }}
                                        onClick={handleDownloadMdExample}
                                    >
                                        下载示例
                                    </Button>
                                </div>
                            </div>
                        )}
                    </DialogBody>
                    <DialogFooter
                        actions={
                            <>
                                <Button onClick={() => setImportDialogOpen(false)}>取消</Button>
                                <Button intent={Intent.PRIMARY} icon="upload" onClick={handleConfirmImportFormat}>
                                    选择文件
                                </Button>
                            </>
                        }
                    />
                </Dialog>

                <div className={`modeling-content ${pageLoading ? 'is-loading' : ''}`}>
                    {pageLoading && (
                        <div className="ontology-loading-overlay" role="status" aria-live="polite">
                            <Spinner size={42} />
                            <div className="ontology-loading-title">本体管理加载中</div>
                            <div className="ontology-loading-text">{pageLoadingText}</div>
                        </div>
                    )}
                    {/* 图谱画布 */}
                    <div className="graph-container" ref={containerRef}>
                        <div ref={threeContainerRef} className="three-graph-canvas" />
                        <canvas ref={canvasRef} className="legacy-graph-canvas" />
                        <div ref={entityPlacementPreviewRef} className="entity-placement-preview" aria-hidden="true">
                            <span className="entity-placement-preview-text">点击生成实体类型</span>
                        </div>

                        {/* 图例 */}
                        <div className="graph-legend">
                            <div className="legend-title">操作提示</div>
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
                                <Icon icon="edit" size={14} />
                                <span>双击编辑</span>
                            </div>
                        </div>
                    </div>

                    {/* 属性详情侧栏 */}
                    <div className="property-panel">
                        <h4 className="bp5-heading">
                            <Icon icon="properties" /> 属性详情
                        </h4>
                        <Divider />

                        {selectedInfo ? (
                            <div className="property-content">
                                {selectedEntity && (
                                    <>
                                        <FormGroup label="实体类型名称">
                                            <Tag large style={{ backgroundColor: `${selectedInfo.color}33`, color: 'var(--text)', border: `1px solid ${selectedInfo.color}` }}>
                                                {getEntityPrimaryLabel(selectedInfo)}
                                            </Tag>
                                        </FormGroup>
                                        <FormGroup label="属性列表">
                                            <div className="property-list">
                                                {selectedInfo.properties?.map((prop, i) => (
                                                    <Tag key={i} minimal>{prop}</Tag>
                                                ))}
                                                {(!selectedInfo.properties || selectedInfo.properties.length === 0) && (
                                                    <span className="bp5-text-muted">无属性</span>
                                                )}
                                            </div>
                                        </FormGroup>
                                    </>
                                )}
                                {selectedRelation && (
                                    <>
                                        <FormGroup label="关系名称">
                                            <Tag large>{getRelationDisplayName(selectedInfo)}</Tag>
                                        </FormGroup>
                                        <FormGroup label="RELATION">
                                            <Tag minimal intent={Intent.PRIMARY}>
                                                {selectedInfo.relation_type || selectedInfo.original_name || selectedInfo.name}
                                            </Tag>
                                        </FormGroup>
                                        <FormGroup label="源实体类型">
                                            <span>{entities.find(e => e.id === selectedInfo.source)?.name}</span>
                                        </FormGroup>
                                        <FormGroup label="目标实体类型">
                                            <span>{entities.find(e => e.id === selectedInfo.target)?.name}</span>
                                        </FormGroup>
                                    </>
                                )}
                                <Divider />
                                <Button
                                    intent={Intent.PRIMARY}
                                    icon="edit"
                                    fill
                                    onClick={() => {
                                        if (selectedEntity) {
                                            openEditEntityDialog(selectedInfo);
                                        } else {
                                            openEditRelationDialog(selectedInfo);
                                        }
                                    }}
                                >
                                    编辑
                                </Button>
                            </div>
                        ) : (
                            <div className="no-selection">
                                <Icon icon="hand-up" size={32} color="#6B7280" />
                                <p>点击选择实体类型或关系</p>
                                <p className="bp5-text-muted">双击可快速编辑</p>
                            </div>
                        )}

                        <Divider />

                        <h5 className="bp5-heading" style={{ marginTop: 15 }}>
                            <Icon icon="diagram-tree" /> 实体类型列表 ({entities.length})
                        </h5>
                        <div className="entity-list">
                            {entities.map(entity => (
                                <div
                                    key={entity.id}
                                    className={`entity-item ${selectedEntity === entity.id ? 'selected' : ''}`}
                                    onClick={() => {
                                        setSelectedEntity(entity.id);
                                        setSelectedRelation(null);
                                    }}
                                >
                                    <span
                                        className="entity-color"
                                        style={{ backgroundColor: entity.color }}
                                    />
                                    <span className="entity-name">
                                        {getEntityPrimaryLabel(entity)}
                                    </span>
                                </div>
                            ))}
                        </div>

                        <Divider style={{ margin: '15px 0' }} />

                        <h5 className="bp5-heading">
                            <Icon icon="arrow-right" /> 关系列表 ({relations.length})
                        </h5>
                        <div className="relation-list">
                            {relations.map(relation => {
                                const source = entities.find(e => e.id === relation.source);
                                const target = entities.find(e => e.id === relation.target);
                                return (
                                    <div
                                        key={relation.id}
                                        className={`relation-item ${selectedRelation === relation.id ? 'selected' : ''}`}
                                        onClick={() => {
                                            setSelectedRelation(relation.id);
                                            setSelectedEntity(null);
                                        }}
                                    >
                                        <span className="relation-source">{source?.name}</span>
                                        <Icon icon="arrow-right" size={12} />
                                        <span className="relation-name">{getRelationDisplayName(relation)}</span>
                                        <Icon icon="arrow-right" size={12} />
                                        <span className="relation-target">{target?.name}</span>
                                    </div>
                                );
                            })}
                        </div>
                    </div>
                </div>
            </Card>

            <Dialog
                isOpen={deployDialogOpen}
                onClose={() => {
                    if (!deployingOntology) setDeployDialogOpen(false);
                }}
                title="本体实例化"
                icon="cloud-upload"
                style={{ width: '640px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="deploy-dialog-hint">
                        选择要实例化的本体版本，系统会读取该版本 TTL 并写入 Neo4j。
                    </div>
                    <InputGroup
                        leftIcon="search"
                        placeholder="搜索版本名称或版本ID..."
                        value={deploySearchKeyword}
                        onChange={(e) => setDeploySearchKeyword(e.target.value)}
                    />
                    <div className="deploy-version-list">
                        {deployVersionOptions.length === 0 ? (
                            <div className="deploy-version-empty">未找到匹配的版本</div>
                        ) : (
                            deployVersionOptions.map((version) => {
                                const isActive = String(version.id) === String(deployVersionId);
                                return (
                                    <button
                                        key={version.id}
                                        type="button"
                                        className={`deploy-version-item ${isActive ? 'selected' : ''}`}
                                        onClick={() => setDeployVersionId(String(version.id))}
                                    >
                                        <span className="deploy-version-item-name">{version.name}</span>
                                        <span className="deploy-version-item-meta">
                                            {`版本ID：${version.id} · 发布时间：${formatVersionTime(version.published_at)}`}
                                        </span>
                                    </button>
                                );
                            })
                        )}
                    </div>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button
                                onClick={() => setDeployDialogOpen(false)}
                                disabled={deployingOntology}
                            >
                                取消
                            </Button>
                            <Button
                                intent={Intent.WARNING}
                                icon="cloud-upload"
                                loading={deployingOntology}
                                disabled={!deployVersion}
                                onClick={handleDeployOntology}
                            >
                                开始实例化
                            </Button>
                        </>
                    }
                />
            </Dialog>

            <Dialog
                isOpen={deployingOntology}
                title="实例化本体"
                icon="time"
                canEscapeKeyClose={false}
                canOutsideClickClose={false}
                isCloseButtonShown={false}
                style={{ width: '420px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="deploying-dialog-body">
                        <Spinner size={30} />
                        <div className="deploying-dialog-text-wrap">
                            <div className="deploying-dialog-text">正在实例化本体</div>
                            <div className="deploying-dialog-subtext">请稍候，系统正在读取版本并写入 Neo4j</div>
                        </div>
                    </div>
                </DialogBody>
            </Dialog>

            <Dialog
                isOpen={publishingVersion}
                title={'\u6B63\u5728\u53D1\u5E03\u7248\u672C'}
                icon="time"
                canEscapeKeyClose={false}
                canOutsideClickClose={false}
                isCloseButtonShown={false}
                style={{ width: '420px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="publishing-dialog-body">
                        <Spinner size={30} />
                        <div className="publishing-dialog-text-wrap">
                            <div className="publishing-dialog-text">
                                {'\u6B63\u5728\u53D1\u5E03\u672C\u4F53\u7248\u672C\u2026'}
                            </div>
                            <div className="publishing-dialog-subtext">
                                {'\u8BF7\u7A0D\u5019\uFF0C\u7CFB\u7EDF\u6B63\u5728\u4FDD\u5B58\u6A21\u578B\u5E76\u751F\u6210\u7248\u672C\u5FEB\u7167'}
                            </div>
                        </div>
                    </div>
                </DialogBody>
            </Dialog>

            <Dialog
                isOpen={entityExtractDialogOpen}
                title={'\u6B63\u5728\u63D0\u53D6\u5B9E\u4F8B'}
                icon="time"
                canEscapeKeyClose={false}
                canOutsideClickClose={false}
                isCloseButtonShown={false}
                style={{ width: '560px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="entity-extracting-dialog-body">
                        <Spinner size={30} />
                        <div className="entity-extracting-dialog-text-wrap">
                            <div className="entity-extracting-dialog-text">
                                {'\u6B63\u5728\u8C03\u7528LLM\u63D0\u53D6\u5B9E\u4F8B\u5C5E\u6027\u503C\uFF0C\u8BF7\u7A0D\u5019\u2026'}
                            </div>
                            <div className="entity-extracting-dialog-subtext">
                                {`\u5DF2\u8017\u65F6\uFF1A${formatExtractElapsed(entityExtractElapsedSeconds)}`}
                            </div>
                            {!!entityExtractEntityName && (
                                <div className="entity-extracting-dialog-subtext">
                                    {`\u5B9E\u4F53\u7C7B\u578B\uFF1A${entityExtractEntityName}`}
                                </div>
                            )}
                            <div className="entity-extracting-dialog-docs">
                                <div className="entity-extracting-dialog-docs-title">{'\u5DF2\u9009.md\u6587\u6863\uFF1A'}</div>
                                <div className="entity-extracting-dialog-doc-tags">
                                    {entityExtractDocNames.length > 0 ? (
                                        entityExtractDocNames.map((docName, index) => (
                                            <Tag key={`${docName}-${index}`} minimal>
                                                {docName}
                                            </Tag>
                                        ))
                                    ) : (
                                        <span className="bp5-text-muted">{'\u6682\u65E0\u5DF2\u9009\u6587\u6863'}</span>
                                    )}
                                </div>
                            </div>
                            <div className="entity-extracting-dialog-docs">
                                <div className="entity-extracting-dialog-docs-title">{'\u5DF2\u9009\u5C5E\u6027\uFF1A'}</div>
                                <div className="entity-extracting-dialog-doc-tags">
                                    {entityExtractAttributes.length > 0 ? (
                                        entityExtractAttributes.map((attrName, index) => (
                                            <Tag key={`${attrName}-${index}`} minimal>
                                                {attrName}
                                            </Tag>
                                        ))
                                    ) : (
                                        <span className="bp5-text-muted">{'\u6682\u65E0\u5DF2\u9009\u5C5E\u6027'}</span>
                                    )}
                                </div>
                            </div>
                        </div>
                    </div>
                </DialogBody>
            </Dialog>

            <Dialog
                isOpen={entityBindingDialogOpen}
                onClose={closeEntityBindingDialog}
                title="新增实体类型"
                icon="cube-add"
                canOutsideClickClose={!entityBindingSubmitting}
                canEscapeKeyClose={!entityBindingSubmitting}
                style={{ width: '680px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="entity-binding-hint">
                        {'\u8BF7\u9009\u62E9\u5B9E\u4F53\u7684\u6570\u636E\u6765\u6E90\uFF1A\u53EF\u7ED1\u5B9A\u6570\u636E\u5E93\u8868\uFF0C\u6216\u4ECE\u4E00\u4E2A/\u591A\u4E2A.md\u6587\u6863\u4E2D\u62BD\u53D6\u5B9E\u4F8B\u53CA\u5176\u5C5E\u6027\u503C\u3002'}
                    </div>
                    <FormGroup label="实体类型名称" labelFor="entity-binding-name">
                        <InputGroup
                            id="entity-binding-name"
                            value={entityBindingDraft.name}
                            onChange={(e) => setEntityBindingDraft({ ...entityBindingDraft, name: e.target.value })}
                            placeholder="请输入实体类型名称"
                            disabled={entityBindingSubmitting}
                        />
                    </FormGroup>
                    <FormGroup label="实体类型来源" labelFor="entity-binding-source-kind">
                        <div className="bp5-select bp5-fill">
                            <select
                                id="entity-binding-source-kind"
                                value={entityBindingDraft.source_kind}
                                onChange={(e) => {
                                    const nextKind = String(e.target.value || 'structured');
                                    setEntityBindingDraft((prev) => ({
                                        ...prev,
                                        source_kind: nextKind,
                                        source_table: nextKind === 'structured'
                                            ? (String(prev?.source_table || '').trim() || structuredTableOptions[0] || '')
                                            : String(prev?.source_table || '').trim(),
                                    }));
                                }}
                                disabled={entityBindingSubmitting}
                            >
                                <option value="structured">数据库表</option>
                                <option value="unstructured">.md文档</option>
                            </select>
                        </div>
                    </FormGroup>

                    {entityBindingDraft.source_kind === 'structured' ? (
                        <>
                            <FormGroup label="数据库表" labelFor="entity-binding-source-table">
                                <Select
                                    items={structuredTableOptions}
                                    itemPredicate={filterEntityBindingTableByPrefix}
                                    itemRenderer={renderEntityBindingTableItem}
                                    noResults={<MenuItem disabled text="No matched tables" />}
                                    onItemSelect={(tableName) => {
                                        setEntityBindingDraft((prev) => ({
                                            ...prev,
                                            source_table: String(tableName || "").trim(),
                                        }));
                                        setEntityBindingTableQuery("");
                                        setEntityBindingColumnQuery("");
                                        setEntityBindingTableColumns([]);
                                        setEntityBindingSelectedColumns([]);
                                    }}
                                    query={entityBindingTableQuery}
                                    onQueryChange={setEntityBindingTableQuery}
                                    resetOnSelect
                                    filterable
                                    disabled={entityBindingOptionsLoading || entityBindingSubmitting || structuredTableOptions.length === 0}
                                    popoverProps={{ minimal: true, matchTargetWidth: true }}
                                >
                                    <Button
                                        id="entity-binding-source-table"
                                        text={String(entityBindingDraft.source_table || "").trim() || "Select database table (prefix search)"}
                                        rightIcon="double-caret-vertical"
                                        alignText="left"
                                        fill
                                        disabled={entityBindingOptionsLoading || entityBindingSubmitting || structuredTableOptions.length === 0}
                                    />
                                </Select>
                                {entityBindingOptionsLoading && (
                                    <div className="entity-binding-inline-status">
                                        <Spinner size={16} />
                                        <span>正在加载数据库表...</span>
                                    </div>
                                )}
                                {!entityBindingOptionsLoading && structuredTableOptions.length === 0 && (
                                    <div className="bp5-text-muted entity-binding-empty">
                                        当前工作空间未检测到可绑定的数据表，请先配置并连接结构化数据库。
                                    </div>
                                )}
                            </FormGroup>
                            <FormGroup label="字段（可多选）">
                                <InputGroup
                                    leftIcon="search"
                                    value={entityBindingColumnQuery}
                                    onChange={(e) => setEntityBindingColumnQuery(e.target.value)}
                                    placeholder="输入字段名称关键词搜索"
                                    className="entity-binding-column-search"
                                    disabled={
                                        entityBindingSubmitting
                                        || !String(entityBindingDraft?.source_table || '').trim()
                                        || entityBindingColumnsLoading
                                    }
                                />
                                <div className="entity-binding-column-toolbar">
                                    <span className="bp5-text-muted">
                                        已选 {entityBindingSelectedColumns.length} / {entityBindingTableColumns.length}
                                    </span>
                                    <Button
                                        minimal
                                        small
                                        onClick={selectAllEntityBindingColumns}
                                        disabled={entityBindingSubmitting || entityBindingColumnsLoading || entityBindingTableColumns.length === 0}
                                    >
                                        全选
                                    </Button>
                                    <Button
                                        minimal
                                        small
                                        onClick={clearEntityBindingColumns}
                                        disabled={entityBindingSubmitting || entityBindingColumnsLoading || entityBindingSelectedColumns.length === 0}
                                    >
                                        清空
                                    </Button>
                                </div>
                                <div className="entity-binding-column-list">
                                    {entityBindingColumnsLoading ? (
                                        <div className="entity-binding-inline-status">
                                            <Spinner size={16} />
                                            <span>正在读取字段...</span>
                                        </div>
                                    ) : !String(entityBindingDraft?.source_table || '').trim() ? (
                                        <div className="bp5-text-muted entity-binding-empty">
                                            请先选择数据库表。
                                        </div>
                                    ) : entityBindingTableColumns.length === 0 ? (
                                        <div className="bp5-text-muted entity-binding-empty">
                                            当前表未读取到可选字段。
                                        </div>
                                    ) : filteredEntityBindingTableColumns.length === 0 ? (
                                        <div className="bp5-text-muted entity-binding-empty">
                                            未找到匹配字段。
                                        </div>
                                    ) : (
                                        filteredEntityBindingTableColumns.map((columnName) => {
                                            const checked = entityBindingSelectedColumns.some(
                                                (item) => String(item || '').trim() === columnName
                                            );
                                            return (
                                                <label key={columnName} className={`entity-binding-column-item ${checked ? 'selected' : ''}`}>
                                                    <input
                                                        type="checkbox"
                                                        checked={checked}
                                                        onChange={() => toggleEntityBindingColumn(columnName)}
                                                        disabled={entityBindingSubmitting}
                                                    />
                                                    <span className="entity-binding-column-name">{columnName}</span>
                                                </label>
                                            );
                                        })
                                    )}
                                </div>
                            </FormGroup>
                        </>
                    ) : (
                        <>
                            <FormGroup label=".md文档（可多选）">
                                <InputGroup
                                    leftIcon="search"
                                    value={entityBindingDocQuery}
                                    onChange={(e) => setEntityBindingDocQuery(e.target.value)}
                                    placeholder={'\u8F93\u5165\u6587\u6863\u540D\u79F0\u5173\u952E\u8BCD\u641C\u7D22'}
                                    className="entity-binding-doc-search"
                                    disabled={entityBindingSubmitting}
                                />
                                <div className="entity-binding-doc-list">
                                    {markdownDocOptions.length === 0 ? (
                                        <div className="bp5-text-muted entity-binding-empty">
                                            当前工作空间暂无.md文档，请先上传文档。
                                        </div>
                                    ) : filteredMarkdownDocOptions.length === 0 ? (
                                        <div className="bp5-text-muted entity-binding-empty">
                                            {'\u672A\u627E\u5230\u5339\u914D\u7684.md\u6587\u6863'}
                                        </div>
                                    ) : (
                                        filteredMarkdownDocOptions.map((doc) => {
                                            const selectedDocIds = Array.isArray(entityBindingDraft.source_doc_ids)
                                                ? entityBindingDraft.source_doc_ids
                                                : [];
                                            const checked = selectedDocIds.includes(doc.id);
                                            return (
                                                <label key={doc.id} className={`entity-binding-doc-item ${checked ? 'selected' : ''}`}>
                                                    <input
                                                        type="checkbox"
                                                        checked={checked}
                                                        onChange={() => toggleEntityBindingDoc(doc.id)}
                                                        disabled={entityBindingSubmitting}
                                                    />
                                                    <span className="entity-binding-doc-name">{doc.name}</span>
                                                </label>
                                            );
                                        })
                                    )}
                                </div>
                            </FormGroup>
                            <FormGroup
                                label={'\u5B9E\u4F8B\u5C5E\u6027'}
                                helperText={'\u8F93\u5165\u5C5E\u6027\u540D\u540E\u70B9\u51FB + \u6DFB\u52A0\uFF1B\u53EF\u5728\u53F3\u4FA7\u586B\u5199\u5C5E\u6027\u63CF\u8FF0\uFF08\u53EF\u9009\uFF0C\u4EC5\u7528\u4E8E.md\u62BD\u53D6\uFF0C\u4E0D\u5199\u5165TTL\uFF09\u3002'}
                                labelFor="entity-binding-attribute-input"
                            >
                                <div className="entity-binding-attr-builder">
                                    <InputGroup
                                        id="entity-binding-attribute-input"
                                        value={entityBindingAttributeInput}
                                        onChange={(e) => setEntityBindingAttributeInput(e.target.value)}
                                        onKeyDown={(e) => {
                                            if (e.key === "Enter") {
                                                e.preventDefault();
                                                addEntityBindingAttribute();
                                            }
                                        }}
                                        placeholder={'\u8F93\u5165\u5C5E\u6027\u540D\u540E\u70B9\u51FB +'}
                                        disabled={entityBindingSubmitting}
                                    />
                                    <InputGroup
                                        value={entityBindingAttributeDescriptionInput}
                                        onChange={(e) => setEntityBindingAttributeDescriptionInput(e.target.value)}
                                        onKeyDown={(e) => {
                                            if (e.key === "Enter") {
                                                e.preventDefault();
                                                addEntityBindingAttribute();
                                            }
                                        }}
                                        placeholder={'\u53EF\u9009\uFF1A\u5C5E\u6027\u63CF\u8FF0\uFF08\u8F85\u52A9\u62BD\u53D6\uFF09'}
                                        disabled={entityBindingSubmitting}
                                    />
                                    <Button
                                        icon="add"
                                        intent={Intent.PRIMARY}
                                        onClick={addEntityBindingAttribute}
                                        disabled={entityBindingSubmitting || !String(entityBindingAttributeInput || "").trim()}
                                    />
                                </div>
                                <div className="entity-binding-attr-list">
                                    {Array.isArray(entityBindingDraft.attributes) && entityBindingDraft.attributes.length > 0 ? (
                                        entityBindingDraft.attributes.map((attr) => {
                                            const currentAttributeDescriptions = (
                                                entityBindingDraft?.attribute_descriptions
                                                && typeof entityBindingDraft.attribute_descriptions === 'object'
                                                && !Array.isArray(entityBindingDraft.attribute_descriptions)
                                            )
                                                ? entityBindingDraft.attribute_descriptions
                                                : {};
                                            return (
                                                <div key={attr} className="entity-binding-attr-item">
                                                    <div className="entity-binding-attr-name">{attr}</div>
                                                    <InputGroup
                                                        value={String(currentAttributeDescriptions[attr] || '')}
                                                        onChange={(e) => updateEntityBindingAttributeDescription(attr, e.target.value)}
                                                        placeholder={'\u53EF\u9009\uFF1A\u8BF7\u63CF\u8FF0\u8BE5\u5C5E\u6027\u7684\u62BD\u53D6\u53E3\u5F84'}
                                                        disabled={entityBindingSubmitting}
                                                    />
                                                    <Button
                                                        minimal
                                                        small
                                                        icon="cross"
                                                        onClick={() => removeEntityBindingAttribute(attr)}
                                                        disabled={entityBindingSubmitting}
                                                    />
                                                </div>
                                            );
                                        })
                                    ) : (
                                        <span className="bp5-text-muted">{'\u6682\u672A\u6DFB\u52A0\u5C5E\u6027'}</span>
                                    )}
                                </div>
                            </FormGroup>
                        </>
                    )}
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button
                                onClick={closeEntityBindingDialog}
                                disabled={entityBindingSubmitting}
                            >
                                取消
                            </Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="tick"
                                loading={entityBindingSubmitting}
                                onClick={handleConfirmEntityBinding}
                                disabled={
                                    entityBindingSubmitting
                                    || (
                                        String(entityBindingDraft?.source_kind || '').trim().toLowerCase() === 'unstructured'
                                        && !hasEntityBindingAttributes
                                    )
                                }
                            >
                                {entityBindingDraft.source_kind === 'structured' ? '确认添加' : '抽取并添加'}
                            </Button>
                        </>
                    }
                />
            </Dialog>

            <Dialog
                isOpen={relationCreateDialogOpen}
                onClose={closeRelationCreateDialog}
                title="新增关系"
                icon="new-link"
                canOutsideClickClose={!relationCreateSubmitting}
                canEscapeKeyClose={!relationCreateSubmitting}
                isCloseButtonShown={!relationCreateSubmitting}
                style={{ width: '560px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="entity-binding-hint">
                        请输入关系显示名称；确认创建后系统将调用 LLM 翻译为英文绑定关系名称（xx_xx）。
                    </div>
                    <FormGroup label="关系显示名称" labelFor="relation-create-name">
                        <InputGroup
                            id="relation-create-name"
                            value={String(relationCreateDraft?.name || '')}
                            onChange={(e) => setRelationCreateDraft((prev) => ({ ...prev, name: e.target.value }))}
                            placeholder="请输入关系显示名称"
                            autoFocus
                            disabled={relationCreateSubmitting}
                        />
                    </FormGroup>
                    <FormGroup label="源实体">
                        <InputGroup
                            value={String(relationCreateSourceEntity?.name || relationCreateDraft?.source || '')}
                            readOnly
                        />
                    </FormGroup>
                    <FormGroup label="目标实体">
                        <InputGroup
                            value={String(relationCreateTargetEntity?.name || relationCreateDraft?.target || '')}
                            readOnly
                        />
                    </FormGroup>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button onClick={closeRelationCreateDialog} disabled={relationCreateSubmitting}>
                                取消
                            </Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="tick"
                                loading={relationCreateSubmitting}
                                onClick={handleConfirmRelationCreate}
                                disabled={relationCreateSubmitting || !String(relationCreateDraft?.name || '').trim()}
                            >
                                确认创建
                            </Button>
                        </>
                    }
                />
            </Dialog>

            <Dialog
                isOpen={relationCreateSubmitting}
                title="翻译关系名称"
                icon="time"
                canEscapeKeyClose={false}
                canOutsideClickClose={false}
                isCloseButtonShown={false}
                style={{ width: '420px', maxWidth: '92vw' }}
            >
                <DialogBody>
                    <div className="deploying-dialog-body">
                        <Spinner size={30} />
                        <div className="deploying-dialog-text-wrap">
                            <div className="deploying-dialog-text">正在使用 LLM 翻译关系名称</div>
                            <div className="deploying-dialog-subtext">请稍候，完成后将自动创建关系</div>
                        </div>
                    </div>
                </DialogBody>
            </Dialog>

            {/* 编辑弹窗 */}
            <Dialog
                isOpen={editDialogOpen}
                onClose={() => setEditDialogOpen(false)}
                title={editType === 'entity' ? '编辑实体类型' : '编辑关系'}
                icon={editType === 'entity' ? 'cube' : 'arrow-right'}
            >
                <DialogBody>
                    {editType === 'entity' ? (
                        <>
                            {editEntityKind === 'logic' ? (
                                <>
                                    <FormGroup label="Title" labelFor="logic-title">
                                        <InputGroup
                                            id="logic-title"
                                            value={editData.title || ''}
                                            onChange={(e) => setEditData({ ...editData, title: e.target.value })}
                                            placeholder="输入逻辑标题"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Content" labelFor="logic-content">
                                        <TextArea
                                            id="logic-content"
                                            value={editData.content || ''}
                                            onChange={(e) => setEditData({ ...editData, content: e.target.value })}
                                            fill
                                            rows={4}
                                            placeholder="输入逻辑内容"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Involved Entities" labelFor="logic-involved-entities">
                                        <MultiSelect
                                            id="logic-involved-entities"
                                            items={editEntityTypeOptions}
                                            selectedItems={selectedInvolvedEntities}
                                            itemRenderer={renderEntityTypeOption}
                                            itemPredicate={filterEntityTypeOption}
                                            onItemSelect={toggleInvolvedEntity}
                                            onRemove={removeInvolvedEntity}
                                            tagRenderer={(item) => item}
                                            noResults={<MenuItem disabled text="未找到匹配实体类型" />}
                                            resetOnSelect
                                            fill
                                            popoverProps={{ minimal: true }}
                                            placeholder="请选择涉及的实体类型"
                                            tagInputProps={{
                                                inputProps: { placeholder: '搜索实体类型...' },
                                                tagProps: { minimal: true, intent: Intent.PRIMARY },
                                            }}
                                        />
                                    </FormGroup>
                                </>
                            ) : editEntityKind === 'action' ? (
                                <>
                                    <FormGroup label="Agent Entity Type" labelFor="action-agent-type">
                                        <div className="bp5-select bp5-fill">
                                            <select
                                                id="action-agent-type"
                                                value={editData.agent || ''}
                                                onChange={(e) => setEditData({ ...editData, agent: e.target.value })}
                                            >
                                                <option value="">请选择</option>
                                                {editEntityTypeOptions.map((name) => (
                                                    <option key={name} value={name}>{name}</option>
                                                ))}
                                            </select>
                                        </div>
                                    </FormGroup>
                                    <FormGroup label="Target Entity Type" labelFor="action-target-type">
                                        <div className="bp5-select bp5-fill">
                                            <select
                                                id="action-target-type"
                                                value={editData.target || ''}
                                                onChange={(e) => setEditData({ ...editData, target: e.target.value })}
                                            >
                                                <option value="">请选择</option>
                                                {editEntityTypeOptions.map((name) => (
                                                    <option key={name} value={name}>{name}</option>
                                                ))}
                                            </select>
                                        </div>
                                    </FormGroup>
                                    <FormGroup label="Instance (agent/target values)">
                                        {(Array.isArray(editData.instance_pairs) && editData.instance_pairs.length > 0
                                            ? editData.instance_pairs
                                            : [{ agent: '', target: '' }]
                                        ).map((row, idx) => (
                                            <div key={`action-instance-${idx}`} style={{ display: 'flex', gap: 8, marginBottom: 8 }}>
                                                <InputGroup
                                                    value={String(row?.agent || '')}
                                                    onChange={(e) => {
                                                        const next = Array.isArray(editData.instance_pairs) ? [...editData.instance_pairs] : [];
                                                        while (next.length <= idx) next.push({ agent: '', target: '' });
                                                        next[idx] = { ...next[idx], agent: e.target.value };
                                                        setEditData({ ...editData, instance_pairs: next });
                                                    }}
                                                    placeholder="agent 实例值"
                                                />
                                                <InputGroup
                                                    value={String(row?.target || '')}
                                                    onChange={(e) => {
                                                        const next = Array.isArray(editData.instance_pairs) ? [...editData.instance_pairs] : [];
                                                        while (next.length <= idx) next.push({ agent: '', target: '' });
                                                        next[idx] = { ...next[idx], target: e.target.value };
                                                        setEditData({ ...editData, instance_pairs: next });
                                                    }}
                                                    placeholder="target 实例值"
                                                />
                                                <Button
                                                    icon="trash"
                                                    minimal
                                                    onClick={() => {
                                                        const next = (Array.isArray(editData.instance_pairs) ? editData.instance_pairs : [])
                                                            .filter((_, pairIdx) => pairIdx !== idx);
                                                        setEditData({ ...editData, instance_pairs: next });
                                                    }}
                                                />
                                            </div>
                                        ))}
                                        <Button
                                            small
                                            icon="add"
                                            onClick={() => {
                                                const next = Array.isArray(editData.instance_pairs) ? [...editData.instance_pairs] : [];
                                                next.push({ agent: '', target: '' });
                                                setEditData({ ...editData, instance_pairs: next });
                                            }}
                                        >
                                            新增一组
                                        </Button>
                                    </FormGroup>
                                    <FormGroup label="Purpose" labelFor="action-purpose">
                                        <InputGroup
                                            id="action-purpose"
                                            value={editData.purpose || ''}
                                            onChange={(e) => setEditData({ ...editData, purpose: e.target.value })}
                                            placeholder="输入动作目的"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Manner" labelFor="action-manner">
                                        <InputGroup
                                            id="action-manner"
                                            value={editData.manner || ''}
                                            onChange={(e) => setEditData({ ...editData, manner: e.target.value })}
                                            placeholder="输入动作方式"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Implementation Code" labelFor="entity-implementation-code">
                                        <TextArea
                                            id="entity-implementation-code"
                                            value={editData.implementation_code || ''}
                                            onChange={(e) => setEditData({ ...editData, implementation_code: e.target.value })}
                                            fill
                                            rows={8}
                                            placeholder="输入或粘贴 Action 实现代码"
                                        />
                                    </FormGroup>
                                </>
                            ) : editEntityKind === 'event' ? (
                                <>
                                    <FormGroup label="At Time" labelFor="event-at-time">
                                        <InputGroup
                                            id="event-at-time"
                                            value={editData.at_time || ''}
                                            onChange={(e) => setEditData({ ...editData, at_time: e.target.value })}
                                            placeholder="输入发生时间"
                                        />
                                    </FormGroup>
                                    <FormGroup label="At Place" labelFor="event-at-place">
                                        <InputGroup
                                            id="event-at-place"
                                            value={editData.at_place || ''}
                                            onChange={(e) => setEditData({ ...editData, at_place: e.target.value })}
                                            placeholder="输入发生地点"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Participant Entity Type" labelFor="event-participant">
                                        <MultiSelect
                                            id="event-participant"
                                            items={editEntityTypeOptions}
                                            selectedItems={selectedEventParticipants}
                                            itemRenderer={renderEventParticipantOption}
                                            itemPredicate={filterEntityTypeOption}
                                            onItemSelect={toggleEventParticipant}
                                            onRemove={removeEventParticipant}
                                            tagRenderer={(item) => item}
                                            noResults={<MenuItem disabled text="未找到匹配实体类型" />}
                                            resetOnSelect
                                            fill
                                            popoverProps={{ minimal: true }}
                                            placeholder="请选择参与者实体类型"
                                            tagInputProps={{
                                                inputProps: { placeholder: '搜索实体类型...' },
                                                tagProps: { minimal: true, intent: Intent.PRIMARY },
                                            }}
                                        />
                                    </FormGroup>
                                    <FormGroup label="Has Result" labelFor="event-has-result">
                                        <TextArea
                                            id="event-has-result"
                                            value={editData.has_result || ''}
                                            onChange={(e) => setEditData({ ...editData, has_result: e.target.value })}
                                            fill
                                            rows={2}
                                            placeholder="输入事件结果"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Has Precondition" labelFor="event-has-precondition">
                                        <TextArea
                                            id="event-has-precondition"
                                            value={editData.has_precondition || ''}
                                            onChange={(e) => setEditData({ ...editData, has_precondition: e.target.value })}
                                            fill
                                            rows={2}
                                            placeholder="输入事件前置条件"
                                        />
                                    </FormGroup>
                                    <FormGroup label="Instance (per dict group)">
                                        {selectedEventParticipants.length === 0 ? (
                                            <div className="bp5-text-muted" style={{ marginBottom: 8 }}>
                                                请先在 Participant Entity Type 中至少选择一个实体类型
                                            </div>
                                        ) : (
                                            eventInstanceRowsForEdit.map((row, idx) => (
                                                <div key={`event-instance-${idx}`} style={{ display: 'flex', gap: 8, marginBottom: 8, alignItems: 'center' }}>
                                                    {selectedEventParticipants.map((entityType) => (
                                                        <InputGroup
                                                            key={`event-instance-${idx}-${entityType}`}
                                                            value={String(row?.[entityType] || '')}
                                                            onChange={(e) => {
                                                                const next = [...eventInstanceRowsForEdit];
                                                                while (next.length <= idx) {
                                                                    next.push(buildEventInstanceMapTemplate(selectedEventParticipants));
                                                                }
                                                                next[idx] = normalizeEventInstanceMapRow(next[idx], selectedEventParticipants);
                                                                next[idx] = {
                                                                    ...next[idx],
                                                                    [entityType]: e.target.value,
                                                                };
                                                                setEditData({ ...editData, instance_values: next, instance: next });
                                                            }}
                                                            placeholder={`${entityType} 实例值`}
                                                        />
                                                    ))}
                                                    <Button
                                                        icon="trash"
                                                        minimal
                                                        onClick={() => {
                                                            const next = eventInstanceRowsForEdit.filter((_, rowIdx) => rowIdx !== idx);
                                                            setEditData({ ...editData, instance_values: next, instance: next });
                                                        }}
                                                    />
                                                </div>
                                            ))
                                        )}
                                        <Button
                                            small
                                            icon="add"
                                            disabled={selectedEventParticipants.length === 0}
                                            onClick={() => {
                                                const next = [...eventInstanceRowsForEdit];
                                                next.push(buildEventInstanceMapTemplate(selectedEventParticipants));
                                                setEditData({ ...editData, instance_values: next, instance: next });
                                            }}
                                        >
                                            新增一组
                                        </Button>
                                    </FormGroup>
                                </>
                            ) : (
                                <>
                                    <FormGroup label="实体类型名称" labelFor="entity-name">
                                        <InputGroup
                                            id="entity-name"
                                            value={editData.name || ''}
                                            onChange={(e) => setEditData({ ...editData, name: e.target.value })}
                                            placeholder="输入实体类型名称"
                                        />
                                    </FormGroup>
                                    {String(editData.source_type || '').trim().toLowerCase() !== 'unstructured' && (
                                        <FormGroup label="数据库表" labelFor="entity-source-table">
                                            <InputGroup
                                                id="entity-source-table"
                                                value={String(editData.source_table || '')}
                                                onChange={(e) => setEditData({ ...editData, source_table: e.target.value })}
                                                placeholder="输入或选择数据库表名"
                                                list="entity-source-table-options"
                                            />
                                            <datalist id="entity-source-table-options">
                                                {Array.from(
                                                    new Set([
                                                        ...structuredTableOptions,
                                                        String(editData.source_table || '').trim(),
                                                    ].filter(Boolean))
                                                ).map((tableName) => (
                                                    <option key={tableName} value={tableName} />
                                                ))}
                                            </datalist>
                                        </FormGroup>
                                    )}
                                    <FormGroup label="节点颜色" labelFor="entity-color">
                                        <input
                                            type="color"
                                            id="entity-color"
                                            value={editData.color || '#5DAEFF'}
                                            onChange={(e) => setEditData({ ...editData, color: e.target.value })}
                                            style={{ width: '100%', height: 36, border: 'none', cursor: 'pointer', borderRadius: 4 }}
                                        />
                                    </FormGroup>
                                </>
                            )}
                        </>
                    ) : (
                        <>
                            <FormGroup label="关系显示名称" labelFor="relation-name">
                                <InputGroup
                                    id="relation-name"
                                    value={editData.name || ''}
                                    onChange={(e) => setEditData({ ...editData, name: e.target.value })}
                                    placeholder="输入关系显示名称"
                                />
                            </FormGroup>
                            <FormGroup label="绑定关系名称" labelFor="relation-original-name">
                                <InputGroup
                                    id="relation-original-name"
                                    value={String(
                                        editData.original_name ||
                                        editData.relation_type ||
                                        editData.action ||
                                        ''
                                    )}
                                    onChange={(e) => setEditData({
                                        ...editData,
                                        original_name: e.target.value,
                                        relation_type: e.target.value,
                                    })}
                                    placeholder="输入绑定关系名称（relation_type）"
                                />
                            </FormGroup>
                            <FormGroup label="源实体" labelFor="relation-source">
                                <div className="bp5-select bp5-fill">
                                    <select
                                        id="relation-source"
                                        value={editData.source || ''}
                                        onChange={(e) => setEditData({ ...editData, source: e.target.value })}
                                    >
                                        {entities.map(e => (
                                            <option key={e.id} value={e.id}>{e.name}</option>
                                        ))}
                                    </select>
                                </div>
                            </FormGroup>
                            <FormGroup label="目标实体" labelFor="relation-target">
                                <div className="bp5-select bp5-fill">
                                    <select
                                        id="relation-target"
                                        value={editData.target || ''}
                                        onChange={(e) => setEditData({ ...editData, target: e.target.value })}
                                    >
                                        {entities.map(e => (
                                            <option key={e.id} value={e.id}>{e.name}</option>
                                        ))}
                                    </select>
                                </div>
                            </FormGroup>
                            <FormGroup label="颜色" labelFor="relation-color">
                                <input
                                    type="color"
                                    id="relation-color"
                                    value={RELATION_EDGE_COLOR}
                                    disabled
                                    title="关系颜色固定，暂不支持修改"
                                    style={{ width: '100%', height: 36, border: 'none', cursor: 'not-allowed', borderRadius: 4 }}
                                />
                            </FormGroup>
                        </>
                    )}
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button onClick={() => setEditDialogOpen(false)}>取消</Button>
                            <Button intent={Intent.PRIMARY} onClick={handleSaveEdit}>保存</Button>
                        </>
                    }
                />
            </Dialog>
        </div>
    );
};

export default OntologyModeling;









