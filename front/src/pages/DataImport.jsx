import React, { useState, useEffect, useMemo, useRef, useCallback } from 'react';
import {
    Alert,
    Card,
    Elevation,
    Breadcrumbs,
    Button,
    HTMLTable,
    FormGroup,
    InputGroup,
    FileInput,
    Icon,
    Intent,
    Divider,
    ButtonGroup,
    Tag,
    MenuItem,
    Dialog,
    DialogBody,
    DialogFooter,
    Pre,
    Tooltip,
    TextArea,
    Spinner
} from '@blueprintjs/core';
import { Cell, Column, Table2 } from "@blueprintjs/table";
import "@blueprintjs/table/lib/css/table.css";
import { MultiSelect } from "@blueprintjs/select";
import "@blueprintjs/select/lib/css/blueprint-select.css";
import { useNavigate } from 'react-router-dom';
import dataFusionIcon from '../icons/data-fusion.png';
import structuredCountIcon from '../icons/structured-count.png';
import markdownFileIcon from '../icons/file-markdown.png';
import clearAllIcon from '../icons/clear-all.png';
import { showAppToast } from '../utils/appToaster';
import { handleModelApiConfigError } from '../utils/modelApiConfigGuard';
import { API_BASE_URL, authFetch } from '../config/api';

const parsePositiveTimeoutMs = (value, fallback) => {
    const parsed = Number(value);
    if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
    return Math.floor(parsed);
};
const EXECUTE_MODELING_TIMEOUT_MS = parsePositiveTimeoutMs(
    import.meta.env.VITE_EXECUTE_MODELING_TIMEOUT_MS,
    1800000
);
const EXECUTE_MODELING_TIMEOUT_MINUTES_TEXT = (() => {
    const minutes = EXECUTE_MODELING_TIMEOUT_MS / 60000;
    if (Math.abs(minutes - Math.round(minutes)) < 1e-6) {
        return String(Math.round(minutes));
    }
    return String(minutes.toFixed(1));
})();
const PLANNING_INPUT_MIN_HEIGHT = 40;
const PLANNING_INPUT_MAX_HEIGHT = 220;
const MAX_STRUCTURED_TABLE_SELECTION = 10;
const FUSION_ICON_FILTER = 'brightness(0) saturate(100%) invert(31%) sepia(79%) saturate(679%) hue-rotate(89deg) brightness(92%) contrast(96%)';
const structuredIconStyle = (size) => ({
    width: size,
    height: size,
    backgroundColor: 'var(--accent-strong)',
    WebkitMask: `url(${structuredCountIcon}) center / contain no-repeat`,
    mask: `url(${structuredCountIcon}) center / contain no-repeat`
});
const markdownIconStyle = (size) => ({
    width: size,
    height: size,
    backgroundColor: 'var(--accent-strong)',
    WebkitMask: `url(${markdownFileIcon}) center / contain no-repeat`,
    mask: `url(${markdownFileIcon}) center / contain no-repeat`
});
const clearAllIconStyle = (size) => ({
    width: size,
    height: size,
    display: 'inline-block',
    backgroundColor: 'var(--text)',
    WebkitMask: `url(${clearAllIcon}) center / contain no-repeat`,
    mask: `url(${clearAllIcon}) center / contain no-repeat`
});
const CONCEPT_NODE_META = {
    abstract: { label: '抽象', color: '#7D6CF2', level: 1 },
    concept: { label: '概念', color: '#5DAEFF', level: 2 },
    table: { label: '结构化', color: '#43BF4D', level: 3 },
    document: { label: '非结构化', color: '#FFB366', level: 3 }
};
const CONCEPT_CANVAS_BASE_WIDTH = 2200;
const CONCEPT_CANVAS_BASE_HEIGHT = 1260;

const getConceptNodeDimensions = (node = {}) => {
    const type = String(node?.type || 'concept').toLowerCase();
    const label = String(node?.label || '');
    const labelLength = Math.max(2, label.length);
    const nodeId = String(node?.id || '').toLowerCase();
    const isRoot = nodeId.includes('root');
    const isEvidenceNode = type === 'table' || type === 'document';

    if (isRoot) {
        return {
            width: Math.min(240, Math.max(126, 92 + (labelLength * 10))),
            height: 46
        };
    }
    if (isEvidenceNode) {
        return {
            width: Math.min(250, Math.max(126, 98 + (labelLength * 10))),
            height: 42
        };
    }
    return {
        width: Math.min(320, Math.max(110, 84 + (labelLength * 13))),
        height: 48
    };
};

const getConceptNodeAppearance = (node = {}) => {
    const type = String(node?.type || 'concept').toLowerCase();
    const nodeId = String(node?.id || '').toLowerCase();
    const isRoot = nodeId.includes('root');
    const isEvidenceNode = type === 'table' || type === 'document';
    const isAbstractNode = type === 'abstract';

    if (isRoot) {
        return {
            shape: 'rect',
            radius: 8,
            fill: '#FFFFFF',
            border: '#CBD5E1',
            text: '#0F172A'
        };
    }
    if (isEvidenceNode) {
        return {
            shape: 'rect',
            radius: 5,
            fill: '#9BC7FF',
            border: '#5F9AE3',
            text: '#0B2D57'
        };
    }
    if (isAbstractNode) {
        return {
            shape: 'ellipse',
            radius: 999,
            fill: '#D1D5DB',
            border: '#AEB6C3',
            text: '#111827'
        };
    }
    return {
        shape: 'ellipse',
        radius: 999,
        fill: '#F8FAFC',
        border: '#D5DCE6',
        text: '#111827'
    };
};

const getConceptEdgePalette = (edge = {}, source = {}, target = {}) => {
    const predicate = String(edge?.predicate || '').toLowerCase();
    const sourceType = String(source?.type || '').toLowerCase();
    const targetType = String(target?.type || '').toLowerCase();

    if (
        predicate.includes('抽象') ||
        predicate.includes('is_a') ||
        predicate.includes('instance_of') ||
        predicate.includes('subclass_of')
    ) {
        return { stroke: '#B0B8C4', marker: 'conceptArrowGray' };
    }
    if (
        predicate.includes('证据') ||
        predicate.includes('mentioned_in') ||
        predicate.includes('described_by') ||
        sourceType === 'table' ||
        sourceType === 'document' ||
        targetType === 'table' ||
        targetType === 'document'
    ) {
        return { stroke: '#4EA1FF', marker: 'conceptArrowBlue' };
    }
    if (
        predicate.includes('related') ||
        predicate.includes('关联') ||
        predicate.includes('causes') ||
        predicate.includes('affects')
    ) {
        return { stroke: '#F59E0B', marker: 'conceptArrowOrange' };
    }
    return { stroke: '#34D399', marker: 'conceptArrowGreen' };
};

const getBezierPoint = (p0, p1, p2, p3, t) => {
    const k = 1 - t;
    return (k ** 3 * p0) + (3 * k * k * t * p1) + (3 * k * t * t * p2) + (t ** 3 * p3);
};

const ENTITY_TAG_COLORS = {
    '用户(Admin_Users)': { bg: '#DCEBFF', text: '#133A7C', border: '#9FC2FF' }, // vivid blue
    '日志(Log_Entries)': { bg: '#D6F5F0', text: '#0A5A4B', border: '#8FDCCC' }, // teal
    '配置(System_Config)': { bg: '#FFE9BF', text: '#7A4B00', border: '#FFC770' }, // amber
    '产品(Products)': { bg: '#FFD7D7', text: '#8B1F1F', border: '#FF9E9E' }, // red
    '订单(Orders)': { bg: '#DFF3DD', text: '#1F6B2E', border: '#9FD8A3' }, // green
    '客户(Customer)': { bg: '#E8D9FF', text: '#4A2B87', border: '#BFA2FF' }, // purple
    '合同(Contract)': { bg: '#D9E3FF', text: '#233B8E', border: '#9EB4FF' }, // indigo
    '审批(Approval)': { bg: '#FFDCC7', text: '#8A3B00', border: '#FFAE7A' }, // orange
    '发票(Invoice)': { bg: '#FFD6E6', text: '#8A2450', border: '#FF9FC2' }, // pink
    '部门(Department)': { bg: '#D7F0FF', text: '#0B4F6A', border: '#91D1F2' } // cyan
};

const TABLE_ENTITY_MAP = {
    Admin_Users: '用户(Admin_Users)',
    Log_Entries: '日志(Log_Entries)',
    System_Config: '配置(System_Config)',
    Products: '产品(Products)',
    Orders: '订单(Orders)'
};

const GENERIC_ENTITIES = new Set([
    '系统', '流程', '数据', '信息', '文档', '记录', '字段', '表', '日志', '附件', '模板'
]);

const hashString = (value = '') => {
    let hash = 0;
    for (let i = 0; i < value.length; i++) {
        hash = ((hash << 5) - hash) + value.charCodeAt(i);
        hash |= 0;
    }
    return Math.abs(hash);
};

const getDynamicTagStyle = (entity = '') => {
    const hue = hashString(entity) % 360;
    return {
        bg: `hsl(${hue} 70% 92%)`,
        text: `hsl(${hue} 45% 30%)`,
        border: `hsl(${hue} 55% 78%)`
    };
};

const normalizeNumericIds = (values) => {
    if (!Array.isArray(values)) return [];
    const normalized = [];
    const seen = new Set();
    values.forEach((item) => {
        const id = Number(item);
        if (!Number.isFinite(id) || seen.has(id)) return;
        seen.add(id);
        normalized.push(id);
    });
    return normalized;
};

const areNumberArraysEqual = (left, right) => {
    if (!Array.isArray(left) || !Array.isArray(right)) return false;
    if (left.length !== right.length) return false;
    for (let i = 0; i < left.length; i += 1) {
        if (Number(left[i]) !== Number(right[i])) return false;
    }
    return true;
};

const getEntityTagStyle = (entity) => {
    const palette = ENTITY_TAG_COLORS[entity];
    if (!palette) {
        const dynamic = getDynamicTagStyle(entity);
        return { backgroundColor: dynamic.bg, color: dynamic.text, borderColor: dynamic.border };
    }
    return { backgroundColor: palette.bg, color: palette.text, borderColor: palette.border };
};

const FOLDER_BUCKETS = ['业务场景', '业务操作', '业务术语'];

const buildRelationsByEntity = (relations = []) => {
    const map = {};
    relations.forEach((item) => {
        const text = String(item || '').trim();
        if (!text) return;
        let core = text;
        if (core.startsWith('新增:') || core.startsWith('删除:') || core.startsWith('修改:')) {
            core = core.split(':').slice(1).join(':').trim();
        }
        if (core.includes('=>')) {
            const parts = core.split('=>');
            core = parts[parts.length - 1].trim();
        }
        const parts = core.split('-').map((p) => p.trim()).filter(Boolean);
        const key = parts.length > 0 ? parts[0] : '其他';
        if (!map[key]) map[key] = [];
        map[key].push(text);
    });
    return map;
};

const splitRelationChange = (value = '') => {
    const text = String(value || '').trim();
    if (!text) return { kind: '', text: '' };
    if (text.startsWith('新增:')) return { kind: '新增', text: text.replace(/^新增:\s*/, '') };
    if (text.startsWith('修改:')) return { kind: '修改', text: text.replace(/^修改:\s*/, '') };
    if (text.startsWith('删除:')) return { kind: '删除', text: text.replace(/^删除:\s*/, '') };
    return { kind: '其他', text };
};

const getRelationSourceEntity = (value = '') => {
    const text = String(value || '').trim();
    if (!text) return '';
    let candidate = text;
    if (candidate.includes('=>')) {
        const parts = candidate.split('=>');
        candidate = parts[parts.length - 1].trim() || parts[0].trim();
    }
    const parts = splitRelationParts(candidate) || splitRelationParts(text);
    return parts?.left || '';
};

const splitRelationParts = (relation = '') => {
    const parts = String(relation || '').split('-').map((p) => p.trim()).filter(Boolean);
    if (parts.length < 3) return null;
    const [left, verb, ...rest] = parts;
    const right = rest.join('-').trim();
    if (!left || !verb || !right) return null;
    return { left, verb, right };
};

const buildEntityAliasMap = (entities = []) => {
    const map = new Map();
    entities.forEach((entity) => {
        getEntityAliases(entity).forEach((alias) => {
            if (!map.has(alias)) map.set(alias, entity);
        });
    });
    return map;
};

const resolveEntityAlias = (name = '', aliasMap) => {
    if (!name || !aliasMap) return '';
    const normalized = String(name).replace(/（/g, '(').replace(/）/g, ')').trim();
    return aliasMap.get(normalized) || aliasMap.get(normalized.split('(')[0]?.trim()) || '';
};

const normalizeRelationEntities = (relation = '', aliasMap) => {
    const parts = splitRelationParts(relation);
    if (!parts) return '';
    const left = resolveEntityAlias(parts.left, aliasMap);
    const right = resolveEntityAlias(parts.right, aliasMap);
    if (!left || !right) return '';
    return `${left}-${parts.verb}-${right}`;
};

const getEntityAliases = (entity = '') => {
    const normalized = String(entity).replace(/（/g, '(').replace(/）/g, ')').trim();
    const aliases = new Set();
    if (normalized) aliases.add(normalized);
    const main = normalized.split('(')[0]?.trim();
    if (main) aliases.add(main);
    const start = normalized.indexOf('(');
    const end = normalized.lastIndexOf(')');
    if (start !== -1 && end !== -1 && end > start + 1) {
        const inside = normalized.slice(start + 1, end).trim();
        if (inside) aliases.add(inside);
    }
    return Array.from(aliases);
};

const hasEntityEvidence = (entity, text) => {
    if (!entity || !text) return false;
    return getEntityAliases(entity).some((alias) => alias && text.includes(alias));
};

const filterEntitiesByEvidence = (entities = [], text = '') => {
    return entities.filter((entity) => {
        const trimmed = String(entity || '').trim();
        if (!trimmed) return false;
        if (GENERIC_ENTITIES.has(trimmed)) return false;
        if (trimmed.length < 2) return false;
        return hasEntityEvidence(trimmed, text);
    });
};

const filterRelationsByEvidence = (relations = [], text = '') => {
    return relations.filter((rel) => {
        const parts = String(rel || '').split('-').map((p) => p.trim()).filter(Boolean);
        if (parts.length < 3) return false;
        const [left, verb, right] = parts;
        if (!hasEntityEvidence(left, text) || !hasEntityEvidence(right, text)) return false;
        if (!verb || verb.length < 1) return false;
        return true;
    });
};

const deriveEntitiesFromRelations = (relations = []) => {
    const set = new Set();
    relations.forEach((rel) => {
        const parts = String(rel || '').split('-').map((p) => p.trim()).filter(Boolean);
        if (parts.length >= 3) {
            set.add(parts[0]);
            set.add(parts[2]);
        }
    });
    return Array.from(set);
};

const extractRelationsFromMarkdown = (files = []) => {
    const relations = new Set();
    files.forEach((file) => {
        const content = file?.content || '';
        if (!content) return;
        const lines = content.split(/\r?\n/);
        lines.forEach((line) => {
            const normalized = line
                .replace(/[–—]/g, '-')
                .replace(/→/g, '-')
                .replace(/->/g, '-')
                .trim();
            if (!normalized.includes('-')) return;
            const matches = normalized.matchAll(/([\u4e00-\u9fa5A-Za-z0-9_()（）]{1,30})-([\u4e00-\u9fa5A-Za-z0-9_]{1,10})-([\u4e00-\u9fa5A-Za-z0-9_()（）]{1,30})/g);
            for (const match of matches) {
                const left = match[1]?.trim();
                const rel = match[2]?.trim();
                const right = match[3]?.trim();
                if (left && rel && right) {
                    relations.add(`${left}-${rel}-${right}`);
                }
            }
        });
    });
    return Array.from(relations);
};

const StructuredTableMultiSelect = React.memo(function StructuredTableMultiSelect({
    availableTables = [],
    selectedTables = [],
    onSelectionChange
}) {
    const [query, setQuery] = useState('');
    const [expanded, setExpanded] = useState(false);

    const selectedSet = useMemo(() => new Set(selectedTables), [selectedTables]);

    const handleTableSelect = useCallback((table) => {
        const hasSelected = selectedSet.has(table);
        const next = hasSelected
            ? selectedTables.filter((t) => t !== table)
            : [...selectedTables, table];
        onSelectionChange(next);
        setQuery('');
    }, [onSelectionChange, selectedSet, selectedTables]);

    const handleRemoveTable = useCallback((tag) => {
        onSelectionChange(selectedTables.filter((t) => t !== tag));
    }, [onSelectionChange, selectedTables]);

    const renderTableItem = useCallback((table, { handleClick, modifiers }) => {
        if (!modifiers.matchesPredicate) return null;
        const selected = selectedSet.has(table);
        return (
            <MenuItem
                key={table}
                text={table}
                icon={selected ? "tick" : "blank"}
                className={selected ? "structured-table-menu-item is-selected" : "structured-table-menu-item"}
                active={Boolean(modifiers.active)}
                shouldDismissPopover={false}
                onClick={handleClick}
            />
        );
    }, [selectedSet]);

    const filterTable = useCallback((nextQuery, table) => {
        return String(table || '').toLowerCase().includes(nextQuery.trim().toLowerCase());
    }, []);

    // Display logic
    const VISIBLE_LIMIT = 20;
    const totalSelected = selectedTables.length;
    const hiddenCount = totalSelected - VISIBLE_LIMIT;
    const shouldTruncate = !expanded && hiddenCount > 0;

    const getTagProps = useCallback((_value, index) => {
        if (shouldTruncate && index >= VISIBLE_LIMIT) {
            return { style: { display: 'none' } };
        }
        return { minimal: true, intent: Intent.PRIMARY };
    }, [shouldTruncate]);

    const renderRightElement = useMemo(() => {
        if (!shouldTruncate && totalSelected <= VISIBLE_LIMIT && !expanded) return undefined;
        // If expanded, show Collapse button. If collapsed and has hidden items, show Expand component.
        // Actually, Blueprint TagInput rightElement is static. We can use it for the toggle.

        if (expanded && totalSelected > VISIBLE_LIMIT) {
            return (
                <Button
                    minimal
                    small
                    className="details-toggle-btn"
                    text="收起"
                    onClick={(e) => { e.stopPropagation(); setExpanded(false); }}
                    style={{ margin: '2px' }}
                />
            );
        }

        if (!expanded && totalSelected > VISIBLE_LIMIT) {
            return (
                <Button
                    minimal
                    small
                    className="details-toggle-btn"
                    text={`+${hiddenCount} 更多`}
                    onClick={(e) => { e.stopPropagation(); setExpanded(true); }}
                    style={{ margin: '2px' }}
                />
            );
        }
        return undefined;
    }, [expanded, totalSelected, hiddenCount, shouldTruncate]);

    return (
        <div className="search-field structured-table-select">
            <Icon icon="search" size={14} className="search-field-icon" />
            <MultiSelect
                items={availableTables}
                selectedItems={selectedTables}
                itemRenderer={renderTableItem}
                itemPredicate={filterTable}
                onItemSelect={handleTableSelect}
                onRemove={handleRemoveTable}
                query={query}
                onQueryChange={setQuery}
                scrollToActiveItem={false}
                tagRenderer={(item) => item}
                noResults={<MenuItem disabled text="未找到表" />}
                fill
                resetOnSelect={true}
                placeholder="选择数据库表..."
                tagInputProps={{
                    inputProps: { placeholder: "搜索表名..." },
                    tagProps: getTagProps,
                    rightElement: renderRightElement
                }}
                popoverProps={{
                    minimal: true,
                    popoverClassName: 'structured-table-select-popover'
                }}
            />
        </div>
    );
});

const STRUCTURED_RELATION_RULES = [
    {
        sourceTable: 'Orders',
        targetTable: 'Products',
        sourceEntity: '订单(Orders)',
        targetEntity: '产品(Products)',
        verb: '包含',
        columnHints: ['product', 'productid', 'product_id', 'productname', 'product_name']
    },
    {
        sourceTable: 'Orders',
        targetTable: 'Admin_Users',
        sourceEntity: '用户(Admin_Users)',
        targetEntity: '订单(Orders)',
        verb: '下单',
        columnHints: ['customer', 'customerid', 'customer_id', 'userid', 'user_id', 'user']
    },
    {
        sourceTable: 'Log_Entries',
        targetTable: 'Admin_Users',
        sourceEntity: '用户(Admin_Users)',
        targetEntity: '日志(Log_Entries)',
        verb: '创建',
        columnHints: ['actor', 'user', 'userid', 'user_id', 'username']
    },
    {
        sourceTable: 'System_Config',
        targetTable: 'Admin_Users',
        sourceEntity: '用户(Admin_Users)',
        targetEntity: '配置(System_Config)',
        verb: '修改',
        columnHints: ['updatedby', 'modifiedby', 'user', 'userid', 'user_id']
    }
];

const inferStructuredRelations = (selectedTables = [], tablesMap = {}) => {
    const relations = new Set();
    const tableSet = new Set(selectedTables);
    STRUCTURED_RELATION_RULES.forEach((rule) => {
        if (!tableSet.has(rule.sourceTable) || !tableSet.has(rule.targetTable)) return;
        const columns = (tablesMap?.[rule.sourceTable]?.columns || []).map((col) => String(col).toLowerCase());
        if (columns.length === 0) return;
        const matched = rule.columnHints.some((hint) => columns.some((col) => col.includes(hint)));
        if (matched) {
            relations.add(`${rule.sourceEntity}-${rule.verb}-${rule.targetEntity}`);
        }
    });
    return Array.from(relations);
};

const getDisplayName = (name = '') => {
    const normalized = name.replace(/\\/g, '/');
    const parts = normalized.split('/');
    return parts[parts.length - 1] || name;
};

const resolveFolderName = (name = '') => {
    const normalized = name.replace(/\\/g, '/');
    if (normalized.includes('/')) {
        const [folder] = normalized.split('/');
        if (folder) return folder;
    }
    if (name.includes('场景')) return '业务场景';
    if (name.includes('操作') || name.includes('流程')) return '业务操作';
    if (name.includes('术语') || name.includes('词')) return '业务术语';
    let sum = 0;
    for (const ch of name) sum += ch.charCodeAt(0);
    return FOLDER_BUCKETS[sum % FOLDER_BUCKETS.length];
};

const formatSize = (bytes) => {
    if (bytes < 1024) return `${bytes} B`;
    const kb = bytes / 1024;
    if (kb < 1024) return `${kb.toFixed(1)} KB`;
    const mb = kb / 1024;
    return `${mb.toFixed(1)} MB`;
};

const formatDateTime = (value) => {
    if (!value) return '';
    const raw = String(value).trim();
    if (!raw) return '';

    const hasTimezone = /([zZ]|[+-]\d{2}:?\d{2})$/.test(raw);
    const hasTimePart = raw.includes('T') || raw.includes(' ');
    const normalized = (!hasTimezone && hasTimePart)
        ? raw.replace(' ', 'T') + 'Z'
        : raw;

    const date = new Date(normalized);
    if (Number.isNaN(date.getTime())) {
        return raw.replace('T', ' ').replace('Z', '').split('.')[0];
    }
    const pad = (num) => String(num).padStart(2, '0');
    const yyyy = date.getFullYear();
    const mm = pad(date.getMonth() + 1);
    const dd = pad(date.getDate());
    const hh = pad(date.getHours());
    const min = pad(date.getMinutes());
    const ss = pad(date.getSeconds());
    return `${yyyy}-${mm}-${dd} ${hh}:${min}:${ss}`;
};

const countChars = (text) => {
    if (!text) return 0;
    return text.replace(/\s+/g, '').length;
};

const formatElapsedTime = (seconds) => {
    const safe = Math.max(0, Number(seconds) || 0);
    const mm = String(Math.floor(safe / 60)).padStart(2, '0');
    const ss = String(safe % 60).padStart(2, '0');
    return `${mm}:${ss}`;
};

const escapeHtml = (value = '') => (
    String(value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;')
);

const renderInlineMarkdown = (value = '') => {
    let html = escapeHtml(value);
    html = html.replace(
        /\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g,
        '<a href="$2" target="_blank" rel="noreferrer noopener">$1</a>'
    );
    html = html.replace(/`([^`]+)`/g, '<code>$1</code>');
    html = html.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
    html = html.replace(/\*([^*]+)\*/g, '<em>$1</em>');
    html = html.replace(/~~([^~]+)~~/g, '<del>$1</del>');
    return html;
};

const renderMarkdownToHtml = (markdown = '') => {
    const lines = String(markdown || '').replace(/\r\n/g, '\n').split('\n');
    const html = [];
    let inCodeBlock = false;
    let codeLang = '';
    let codeLines = [];
    const listStack = []; // [{ type: 'ul' | 'ol', indent: number, liOpen: boolean }]

    const closeCurrentLi = () => {
        const top = listStack[listStack.length - 1];
        if (top?.liOpen) {
            html.push('</li>');
            top.liOpen = false;
        }
    };

    const openList = (type, indent) => {
        html.push(`<${type}>`);
        listStack.push({ type, indent, liOpen: false });
    };

    const closeTopList = () => {
        if (listStack.length === 0) return;
        closeCurrentLi();
        const top = listStack.pop();
        html.push(`</${top.type}>`);
    };

    const closeAllLists = () => {
        while (listStack.length > 0) closeTopList();
    };

    const flushCodeBlock = () => {
        if (!inCodeBlock) return;
        const langClass = codeLang ? ` class="language-${escapeHtml(codeLang)}"` : '';
        html.push(`<pre><code${langClass}>${escapeHtml(codeLines.join('\n'))}</code></pre>`);
        inCodeBlock = false;
        codeLang = '';
        codeLines = [];
    };

    const ensureListLevel = (type, indent) => {
        if (listStack.length === 0) {
            openList(type, indent);
            return;
        }
        while (listStack.length > 0 && indent < listStack[listStack.length - 1].indent) {
            closeTopList();
        }
        if (listStack.length === 0) {
            openList(type, indent);
            return;
        }

        const top = listStack[listStack.length - 1];
        if (indent > top.indent) {
            const from = top.indent + 1;
            for (let level = from; level <= indent; level++) {
                openList(type, level);
            }
            return;
        }

        if (top.type !== type) {
            closeTopList();
            openList(type, indent);
        }
    };

    lines.forEach((rawLine) => {
        const line = rawLine ?? '';
        const trimmed = line.trim();

        if (trimmed.startsWith('```')) {
            if (inCodeBlock) {
                flushCodeBlock();
            } else {
                closeAllLists();
                inCodeBlock = true;
                codeLang = trimmed.slice(3).trim();
                codeLines = [];
            }
            return;
        }

        if (inCodeBlock) {
            codeLines.push(line);
            return;
        }

        if (!trimmed) {
            closeAllLists();
            return;
        }

        const heading = trimmed.match(/^(#{1,6})\s+(.+)$/);
        if (heading) {
            closeAllLists();
            const level = heading[1].length;
            html.push(`<h${level}>${renderInlineMarkdown(heading[2])}</h${level}>`);
            return;
        }

        const quote = trimmed.match(/^>\s?(.+)$/);
        if (quote) {
            closeAllLists();
            html.push(`<blockquote>${renderInlineMarkdown(quote[1])}</blockquote>`);
            return;
        }

        const listItemMatch = line.match(/^(\s*)([-*+]|\d+\.)\s+(.+)$/);
        if (listItemMatch) {
            const leading = (listItemMatch[1] || '').replace(/\t/g, '    ').length;
            const indent = Math.floor(leading / 2);
            const marker = listItemMatch[2];
            const content = listItemMatch[3];
            const type = /^\d+\.$/.test(marker) ? 'ol' : 'ul';

            ensureListLevel(type, indent);
            closeCurrentLi();
            html.push(`<li>${renderInlineMarkdown(content)}`);
            const top = listStack[listStack.length - 1];
            if (top) top.liOpen = true;
            return;
        }

        closeAllLists();
        html.push(`<p>${renderInlineMarkdown(line)}</p>`);
    });

    if (inCodeBlock) flushCodeBlock();
    closeAllLists();
    return html.join('\n');
};

const DataImport = ({ landingMode = 'import' }) => {
    const navigate = useNavigate();
    const normalizedLandingMode = landingMode === 'selection' ? 'selection' : 'import';
    const isDataImportLanding = normalizedLandingMode === 'import';
    const isDataSelectionLanding = normalizedLandingMode === 'selection';
    const [view, setView] = useState('landing'); // 'landing', 'structured', 'unstructured', 'history-sql'
    const [dbStatus, setDbStatus] = useState(null); // 'success', 'error', 'loading', null

    const [databaseTables, setDatabaseTables] = useState({});
    const [markdownFiles, setMarkdownFiles] = useState([]);
    const [planningFilesHydrated, setPlanningFilesHydrated] = useState(false);
    const [uploadFile, setUploadFile] = useState(null);
    const [uploading, setUploading] = useState(false);
    const [fileQuery, setFileQuery] = useState('');
    const [previewQuery, setPreviewQuery] = useState('');
    const [selectedMdFileId, setSelectedMdFileId] = useState(null);
    const [mdEditMode, setMdEditMode] = useState(false);
    const [mdDraftContent, setMdDraftContent] = useState('');
    const [mdSaving, setMdSaving] = useState(false);
    const [folderDialogOpen, setFolderDialogOpen] = useState(false);
    const [newFolderName, setNewFolderName] = useState('');
    const [fileDialogOpen, setFileDialogOpen] = useState(false);
    const [newFileName, setNewFileName] = useState('');
    const [newFileFolder, setNewFileFolder] = useState('');
    const [newFileContent, setNewFileContent] = useState('');
    const [dbConfig, setDbConfig] = useState({
        dbType: 'mysql',
        host: 'localhost',
        port: 3306,
        username: 'root',
        password: '',
        database: ''
    });
    const [dbConnections, setDbConnections] = useState([]);
    const [selectedConnectionId, setSelectedConnectionId] = useState('');
    const [serverTableConnectionId, setServerTableConnectionId] = useState('');
    const [historySqlConfig, setHistorySqlConfig] = useState({
        configured: false,
        connection_id: 0,
        table_name: '',
        sql_column: '',
        updated_at: '',
        table_exists: false,
        sql_column_exists: false,
        error: ''
    });
    const [historySqlForm, setHistorySqlForm] = useState({
        connectionId: '',
        tableName: '',
        sqlColumn: ''
    });
    const [historySqlTables, setHistorySqlTables] = useState([]);
    const [historySqlLoading, setHistorySqlLoading] = useState(false);
    const [historySqlSaving, setHistorySqlSaving] = useState(false);
    const [historySqlStats, setHistorySqlStats] = useState({
        configured: false,
        matched_query_count: 0,
        total_query_count: 0,
        selected_table_count: 0
    });
    const pageSize = 50;
    const [pageIndex, setPageIndex] = useState(0);
    const [availableTables, setAvailableTables] = useState([]);
    const [structuredTablesLoading, setStructuredTablesLoading] = useState(false);
    const [tablesSource, setTablesSource] = useState('server'); // 'server' | 'db'
    const [connectionTables, setConnectionTables] = useState({});

    // 结构化数据相关状态
    const [selectedTables, setSelectedTables] = useState([]);
    const [currentPreviewTable, setCurrentPreviewTable] = useState('');
    const [tableConnectionMap, setTableConnectionMap] = useState({}); // 表名 -> connection_id 映射

    // 列编辑覆盖状态
    const [tableColumnOverrides, setTableColumnOverrides] = useState({});
    const [columnEditorOpen, setColumnEditorOpen] = useState(false);
    const [columnEditorTable, setColumnEditorTable] = useState('');
    const [columnEditorLoading, setColumnEditorLoading] = useState(false);
    const [columnEditorColumns, setColumnEditorColumns] = useState([]);
    const [columnEditorSelected, setColumnEditorSelected] = useState(new Set());
    const [columnEditorRenames, setColumnEditorRenames] = useState({});

    // Markdown 预览相关状态
    const [mdPreviewOpen, setMdPreviewOpen] = useState(false);
    const [currentMdFile, setCurrentMdFile] = useState(null);
    const [previewInfoExpanded, setPreviewInfoExpanded] = useState(false);

    // 本体建模文档编辑状态
    const [ontologyDocEditOpen, setOntologyDocEditOpen] = useState(false);
    const [ontologyDocContent, setOntologyDocContent] = useState('');
    const [ontologyDocOriginal, setOntologyDocOriginal] = useState('');
    const [ontologyDocLoading, setOntologyDocLoading] = useState(false);
    const [ontologyDocSaving, setOntologyDocSaving] = useState(false);

    // AI优化相关状态
    const [aiSuggestion, setAiSuggestion] = useState('');
    const [aiOptimizing, setAiOptimizing] = useState(false);
    const [aiDiffDialogOpen, setAiDiffDialogOpen] = useState(false);
    const [optimizedContent, setOptimizedContent] = useState('');
    const [optimizedDocs, setOptimizedDocs] = useState([]);
    const [aiDiffDocId, setAiDiffDocId] = useState(null);
    const [aiDiffQuery, setAiDiffQuery] = useState('');
    const [aiTargetDocIds, setAiTargetDocIds] = useState([]);
    const [aiDocPickerOpen, setAiDocPickerOpen] = useState(false);
    const [aiDocPickerQuery, setAiDocPickerQuery] = useState('');
    const [isStreaming, setIsStreaming] = useState(false);
    const [aiProgress, setAiProgress] = useState({ elapsed: 0, status: '初始化...' });
    const [fusionLoading, setFusionLoading] = useState(false);
    const [fusionProgress, setFusionProgress] = useState({ elapsed: 0, status: '准备分析...' });
    const [fusionResult, setFusionResult] = useState({ summary: '', markdown: '' });
    const [fusionHistory, setFusionHistory] = useState([]);
    const [fusionDocs, setFusionDocs] = useState([]);
    const [fusionFolders, setFusionFolders] = useState([]);
    const [hasLastFusion, setHasLastFusion] = useState(false);
    const [structuredEntities, setStructuredEntities] = useState([]);
    const [structuredRelations, setStructuredRelations] = useState([]);
    const [unstructuredEntities, setUnstructuredEntities] = useState([]);
    const [unstructuredRelations, setUnstructuredRelations] = useState([]);
    const [fusionEntities, setFusionEntities] = useState([]);
    const [fusionRelations, setFusionRelations] = useState([]);
    const [planningState, setPlanningState] = useState({
        selectedTables: [],
        selectedFileIds: [],
        conceptNodes: [],
        conceptGraph: {}
    });
    const [planningMessages, setPlanningMessages] = useState([]);
    const [planningInput, setPlanningInput] = useState('');
    const [planningInputHeight, setPlanningInputHeight] = useState(PLANNING_INPUT_MIN_HEIGHT);
    const [planningTableQuery, setPlanningTableQuery] = useState('');
    const [planningFileQuery, setPlanningFileQuery] = useState('');
    const planningInputRef = useRef(null);
    const planningChatScrollRef = useRef(null);
    const [planningSending, setPlanningSending] = useState(false);
    const [planningStreamingAssistantMessage, setPlanningStreamingAssistantMessage] = useState('');
    const [clearPlanningChatConfirmOpen, setClearPlanningChatConfirmOpen] = useState(false);
    const [conceptDialogOpen, setConceptDialogOpen] = useState(false);
    const [conceptNodesDraft, setConceptNodesDraft] = useState([]);
    const [newConceptNode, setNewConceptNode] = useState('');
    const [newConceptNodeType, setNewConceptNodeType] = useState('concept');
    const [conceptGraphDraft, setConceptGraphDraft] = useState({ nodes: [], edges: [] });
    const [selectedConceptNodeId, setSelectedConceptNodeId] = useState('');
    const [selectedConceptEdgeId, setSelectedConceptEdgeId] = useState('');
    const [newRelationSourceId, setNewRelationSourceId] = useState('');
    const [newRelationTargetId, setNewRelationTargetId] = useState('');
    const [newRelationPredicate, setNewRelationPredicate] = useState('');
    const [buildingOntology, setBuildingOntology] = useState(false);
    const [generatingConceptGraph, setGeneratingConceptGraph] = useState(false);
    const [modelingDraftElapsed, setModelingDraftElapsed] = useState(0);
    const conceptCanvasRef = useRef(null);
    const conceptDragRef = useRef({
        active: false,
        nodeId: '',
        offsetX: 0,
        offsetY: 0
    });
    const availablePlanningFileIds = useMemo(
        () => normalizeNumericIds(markdownFiles.map((file) => file?.id)),
        [markdownFiles]
    );
    const availablePlanningFileIdSet = useMemo(
        () => new Set(availablePlanningFileIds),
        [availablePlanningFileIds]
    );
    const effectivePlanningSelectedFileIds = useMemo(
        () => normalizeNumericIds(planningState.selectedFileIds).filter((id) => availablePlanningFileIdSet.has(id)),
        [planningState.selectedFileIds, availablePlanningFileIdSet]
    );
    const effectivePlanningSelectedFileIdSet = useMemo(
        () => new Set(effectivePlanningSelectedFileIds),
        [effectivePlanningSelectedFileIds]
    );

    const handleReturnToLanding = async () => {
        setView('landing');
        setPreviewInfoExpanded(false);
        setConnectionTables({});
        const connections = await fetchConnections();
        const preferredConnectionId = String(selectedConnectionId || connections?.[0]?.id || '');
        if (!selectedConnectionId && preferredConnectionId) {
            setSelectedConnectionId(preferredConnectionId);
        }
        await Promise.all([
            refreshFiles({ includeContent: false }),
            loadHistorySqlConfig(),
            loadServerTables()
        ]);
    };

    useEffect(() => {
        setHasLastFusion(false);
        setFusionDocs([]);
        setFusionFolders([]);
        setSelectedMdFileId(null);
    }, []);

    const mapSelectedTablesToEntities = () => {
        return selectedTables.map((table) => TABLE_ENTITY_MAP[table] || `${table}(${table})`);
    };

    const buildDbPayload = () => ({
        db_type: dbConfig.dbType,
        host: dbConfig.host,
        port: Number(dbConfig.port) || 0,
        username: dbConfig.username,
        password: dbConfig.password,
        database: dbConfig.database
    });

    const savePlanningState = async (state) => {
        try {
            await authFetch(`${API_BASE_URL}/api/planning/state`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    selected_tables: state.selectedTables || [],
                    selected_file_ids: normalizeNumericIds(state.selectedFileIds || []),
                    concept_nodes: state.conceptNodes || [],
                    concept_graph: state.conceptGraph || {}
                })
            });
        } catch {
            // ignore
        }
    };

    const loadPlanningAssistant = async () => {
        try {
            const [stateResp, chatResp] = await Promise.all([
                authFetch(`${API_BASE_URL}/api/planning/state`),
                authFetch(`${API_BASE_URL}/api/planning/chat/messages`)
            ]);
            let loadedState = {
                selectedTables: [],
                selectedFileIds: [],
                conceptNodes: [],
                conceptGraph: {}
            };
            let loadedMessages = [];
            if (stateResp.ok) {
                const data = await stateResp.json();
                loadedState = {
                    selectedTables: data.selected_tables || [],
                    selectedFileIds: normalizeNumericIds(data.selected_file_ids || []),
                    conceptNodes: data.concept_nodes || [],
                    conceptGraph: data.concept_graph || {}
                };
                setPlanningState(loadedState);
            }
            if (chatResp.ok) {
                const data = await chatResp.json();
                loadedMessages = data.messages || [];
                setPlanningMessages(loadedMessages);
            }

        } catch {
            // ignore
        }
    };

    useEffect(() => {
        loadPlanningAssistant();
        loadHistorySqlConfig();
    }, []);

    useEffect(() => {
        refreshHistorySqlStats(planningState.selectedTables);
    }, [planningState.selectedTables]);

    useEffect(() => {
        if (!planningFilesHydrated) return;
        const normalizedSelected = normalizeNumericIds(planningState.selectedFileIds);
        const prunedSelected = normalizedSelected.filter((id) => availablePlanningFileIdSet.has(id));
        if (areNumberArraysEqual(normalizedSelected, prunedSelected)) return;
        const next = {
            ...planningState,
            selectedFileIds: prunedSelected
        };
        setPlanningState(next);
        void savePlanningState(next);
    }, [planningState, availablePlanningFileIdSet, planningFilesHydrated]);

    const adjustPlanningInputHeight = useCallback(() => {
        const input = planningInputRef.current;
        if (!input) return;
        input.style.height = `${PLANNING_INPUT_MIN_HEIGHT}px`;
        const nextHeight = Math.min(
            PLANNING_INPUT_MAX_HEIGHT,
            Math.max(PLANNING_INPUT_MIN_HEIGHT, input.scrollHeight)
        );
        input.style.height = `${nextHeight}px`;
        setPlanningInputHeight(nextHeight);
    }, []);

    useEffect(() => {
        adjustPlanningInputHeight();
    }, [planningInput, adjustPlanningInputHeight]);

    useEffect(() => {
        const el = planningChatScrollRef.current;
        if (!el) return;
        el.scrollTop = el.scrollHeight;
    }, [planningMessages, planningSending, planningStreamingAssistantMessage]);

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

    const sendPlanningMessage = async (customMessage = null) => {
        const message = (customMessage ?? planningInput).trim();
        if (!message || planningSending) return;
        const tempUserMessageId = `tmp-planning-user-${Date.now()}`;
        setPlanningMessages((prev) => [
            ...prev,
            {
                id: tempUserMessageId,
                role: 'user',
                content: message,
                created_at: new Date().toISOString()
            }
        ]);
        setPlanningStreamingAssistantMessage('');
        setPlanningSending(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/planning/chat/stream`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ message })
            });
            if (!resp.ok) {
                throw new Error(await getErrorDetail(resp, '选择规划对话失败'));
            }
            if (!resp.body) {
                throw new Error('流式响应不可用');
            }

            const reader = resp.body.getReader();
            const decoder = new TextDecoder('utf-8');
            let buffer = '';
            let finalData = null;

            while (true) {
                const { done, value } = await reader.read();
                if (done) break;

                buffer += decoder.decode(value, { stream: true });
                const lines = buffer.split('\n');
                buffer = lines.pop() || '';

                for (const raw of lines) {
                    const line = raw.trim();
                    if (!line) continue;
                    let payloadData;
                    try {
                        payloadData = JSON.parse(line);
                    } catch {
                        continue;
                    }
                    const event = payloadData?.event;
                    const data = payloadData?.data;
                    if (event === 'assistant_delta') {
                        setPlanningStreamingAssistantMessage((prev) => `${prev}${String(data || '')}`);
                    } else if (event === 'final') {
                        finalData = data || {};
                    } else if (event === 'error') {
                        throw new Error(data?.detail ? String(data.detail) : '选择规划对话失败');
                    }
                }
            }

            const tail = buffer.trim();
            if (tail) {
                try {
                    const tailPayload = JSON.parse(tail);
                    if (tailPayload?.event === 'final') {
                        finalData = tailPayload.data || {};
                    } else if (tailPayload?.event === 'error') {
                        throw new Error(tailPayload?.data?.detail || '选择规划对话失败');
                    }
                } catch {
                    // ignore tail parse errors
                }
            }

            if (!finalData) {
                throw new Error('流式响应未返回最终结果');
            }

            const next = {
                selectedTables: finalData.selected_tables || [],
                selectedFileIds: normalizeNumericIds(finalData.selected_file_ids || []),
                conceptNodes: finalData.concept_nodes || [],
                conceptGraph: finalData.concept_graph || planningState.conceptGraph || {}
            };
            setPlanningState(next);
            setPlanningInput('');
            await loadPlanningAssistant();
        } catch (error) {
            setPlanningMessages((prev) => prev.filter((item) => item.id !== tempUserMessageId));
            const errText = error?.message || "选择规划对话失败";
            if (handleModelApiConfigError(errText, 'AI优化数据选择失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                return;
            }
            showAppToast({
                message: errText,
                intent: Intent.DANGER,
                icon: "error"
            });
        } finally {
            setPlanningStreamingAssistantMessage('');
            setPlanningSending(false);
        }
    };

    const handleClearPlanningChat = async () => {
        if (planningSending || planningMessages.length === 0) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/planning/chat/messages`, {
                method: 'DELETE'
            });
            if (!resp.ok) throw new Error('clear failed');
            setPlanningMessages([]);
            setPlanningInput('');
            setPlanningStreamingAssistantMessage('');
            showAppToast({ message: "已清空对话", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "清空对话失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const openClearPlanningChatConfirm = () => {
        if (planningSending || planningMessages.length === 0) return;
        setClearPlanningChatConfirmOpen(true);
    };

    const confirmClearPlanningChat = async () => {
        setClearPlanningChatConfirmOpen(false);
        await handleClearPlanningChat();
    };

    const applyPlanningSelection = async (patch) => {
        const normalizedPatch = { ...patch };
        if (Object.prototype.hasOwnProperty.call(normalizedPatch, 'selectedFileIds')) {
            normalizedPatch.selectedFileIds = normalizeNumericIds(normalizedPatch.selectedFileIds);
        }
        const next = {
            ...planningState,
            ...normalizedPatch
        };
        setPlanningState(next);
        await savePlanningState(next);
    };

    const togglePlanningTable = async (tableName) => {
        const has = planningState.selectedTables.includes(tableName);
        const selectedTables = has
            ? planningState.selectedTables.filter((t) => t !== tableName)
            : [...planningState.selectedTables, tableName];
        await applyPlanningSelection({ selectedTables });
    };

    const selectAllPlanningTables = async () => {
        const query = planningTableQuery.trim().toLowerCase();
        const candidates = (query ? availableTables.filter((table) =>
            String(table || '').toLowerCase().includes(query)
        ) : availableTables)
            .map((table) => String(table || '').trim())
            .filter(Boolean);
        if (candidates.length === 0) return;

        const merged = [...planningState.selectedTables];
        const seen = new Set(merged.map((item) => String(item || '').toLowerCase()));
        candidates.forEach((item) => {
            const key = item.toLowerCase();
            if (!seen.has(key)) {
                seen.add(key);
                merged.push(item);
            }
        });
        await applyPlanningSelection({ selectedTables: merged });
    };

    const clearPlanningTables = async () => {
        if (planningState.selectedTables.length === 0) return;
        await applyPlanningSelection({ selectedTables: [] });
    };

    const togglePlanningFile = async (fileId) => {
        const normalizedId = Number(fileId);
        if (!Number.isFinite(normalizedId)) return;
        const current = normalizeNumericIds(planningState.selectedFileIds)
            .filter((id) => availablePlanningFileIdSet.has(id));
        const has = current.includes(normalizedId);
        const selectedFileIds = has
            ? current.filter((id) => id !== normalizedId)
            : [...current, normalizedId];
        await applyPlanningSelection({ selectedFileIds });
    };

    const selectAllPlanningFiles = async () => {
        const query = planningFileQuery.trim().toLowerCase();
        const candidates = (query ? markdownFiles.filter((file) =>
            String(file?.name || '').toLowerCase().includes(query)
        ) : markdownFiles)
            .map((file) => Number(file?.id))
            .filter((id) => Number.isFinite(id));
        if (candidates.length === 0) return;

        const merged = normalizeNumericIds(planningState.selectedFileIds)
            .filter((id) => availablePlanningFileIdSet.has(id));
        const seen = new Set(merged);
        candidates.forEach((item) => {
            if (!seen.has(item)) {
                seen.add(item);
                merged.push(item);
            }
        });
        await applyPlanningSelection({ selectedFileIds: merged });
    };

    const clearPlanningFiles = async () => {
        if (effectivePlanningSelectedFileIds.length === 0) return;
        await applyPlanningSelection({ selectedFileIds: [] });
    };

    const openColumnEditor = async (tableName) => {
        setColumnEditorTable(tableName);
        setColumnEditorOpen(true);
        const cached = databaseTables[tableName];
        const initEditor = (cols) => {
            setColumnEditorColumns(cols);
            const override = tableColumnOverrides[tableName];
            if (override) {
                setColumnEditorSelected(new Set(override.selectedColumns || cols));
                setColumnEditorRenames({ ...(override.renamedColumns || {}) });
            } else {
                setColumnEditorSelected(new Set(cols));
                setColumnEditorRenames({});
            }
        };
        if (cached?.columns?.length > 0) {
            initEditor(cached.columns);
            setColumnEditorLoading(false);
            return;
        }
        setColumnEditorLoading(true);
        try {
            let resp;
            if (tablesSource === 'db') {
                resp = await authFetch(`${API_BASE_URL}/api/db/preview`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ ...buildDbPayload(), table_name: tableName, limit: 5 })
                });
            } else {
                resp = await authFetch(buildServerPreviewUrl(tableName));
            }
            if (resp.ok) {
                const data = await resp.json();
                const cols = data.columns || [];
                setDatabaseTables((prev) => ({ ...prev, [tableName]: { columns: cols, data: data.data || [] } }));
                initEditor(cols);
            }
        } catch {
            // ignore
        } finally {
            setColumnEditorLoading(false);
        }
    };

    const saveColumnOverrides = () => {
        if (!columnEditorTable) return;
        const allSelected = columnEditorSelected.size === columnEditorColumns.length
            && columnEditorColumns.every((c) => columnEditorSelected.has(c));
        const hasRenames = Object.keys(columnEditorRenames).some(
            (k) => columnEditorRenames[k] && columnEditorRenames[k] !== k
        );
        if (allSelected && !hasRenames) {
            setTableColumnOverrides((prev) => {
                const next = { ...prev };
                delete next[columnEditorTable];
                return next;
            });
        } else {
            setTableColumnOverrides((prev) => ({
                ...prev,
                [columnEditorTable]: {
                    selectedColumns: Array.from(columnEditorSelected),
                    renamedColumns: Object.fromEntries(
                        Object.entries(columnEditorRenames).filter(([k, v]) => v && v !== k)
                    )
                }
            }));
        }
        setColumnEditorOpen(false);
        showAppToast({ message: `表 ${columnEditorTable} 的列配置已保存`, intent: Intent.SUCCESS, icon: 'tick' });
    };

    const clearColumnOverride = (tableName) => {
        setTableColumnOverrides((prev) => {
            const next = { ...prev };
            delete next[tableName];
            return next;
        });
    };

    const normalizeConceptGraphDraft = useCallback((rawGraph = {}) => {
        const graphPart = rawGraph?.graph && typeof rawGraph.graph === 'object' ? rawGraph.graph : rawGraph;
        const rawNodes = Array.isArray(graphPart?.nodes) ? graphPart.nodes : [];
        const rawEdges = Array.isArray(graphPart?.edges) ? graphPart.edges : [];

        const nodes = [];
        const seenNodeIds = new Set();
        rawNodes.forEach((item, index) => {
            const baseType = String(item?.type || 'concept');
            const nodeType = CONCEPT_NODE_META[baseType] ? baseType : 'concept';
            const fallbackId = `node_${index + 1}`;
            const id = String(item?.id || fallbackId);
            if (seenNodeIds.has(id)) return;
            seenNodeIds.add(id);
            const meta = CONCEPT_NODE_META[nodeType];
            const levelRaw = Number(item?.level);
            const level = Number.isFinite(levelRaw) ? levelRaw : meta.level;
            const xRaw = Number(item?.x);
            const yRaw = Number(item?.y);
            nodes.push({
                id,
                label: String(item?.label || `未命名节点${index + 1}`),
                type: nodeType,
                color: String(item?.color || meta.color),
                level,
                x: Number.isFinite(xRaw) ? xRaw : null,
                y: Number.isFinite(yRaw) ? yRaw : null,
                related_fields: Array.isArray(item?.related_fields) ? item.related_fields : [],
                file_id: item?.file_id ?? null,
                content_summary: String(item?.content_summary || '')
            });
        });

        const edges = [];
        const seenEdges = new Set();
        rawEdges.forEach((item, index) => {
            const source = String(item?.source || '');
            const target = String(item?.target || '');
            if (!source || !target || !seenNodeIds.has(source) || !seenNodeIds.has(target)) return;
            const predicate = String(item?.predicate || '关联').trim() || '关联';
            const dedupeKey = `${source}__${target}__${predicate}`;
            if (seenEdges.has(dedupeKey)) return;
            seenEdges.add(dedupeKey);
            edges.push({
                id: String(item?.id || `edge_${index + 1}`),
                source,
                target,
                predicate
            });
        });

        return { nodes, edges };
    }, []);

    const applyConceptAutoLayout = useCallback((graphDraft) => {
        const nodes = Array.isArray(graphDraft?.nodes) ? graphDraft.nodes : [];
        const edges = Array.isArray(graphDraft?.edges) ? graphDraft.edges : [];
        if (nodes.length === 0) return { nodes: [], edges };

        const grouped = new Map();
        nodes.forEach((node) => {
            const explicitLevel = Number(node?.level);
            let level = Number.isFinite(explicitLevel) ? explicitLevel : 2;
            if (!Number.isFinite(explicitLevel)) {
                const nodeType = String(node?.type || '').toLowerCase();
                if (nodeType === 'abstract') level = 0;
                else if (nodeType === 'concept') level = 1;
                else level = 2;
            }
            if (!grouped.has(level)) grouped.set(level, []);
            grouped.get(level).push(node);
        });

        const sortedLevels = Array.from(grouped.keys()).sort((a, b) => a - b);
        const layoutNodes = [];
        const horizontalPadding = 66;
        const verticalPadding = 52;
        const layerGap = 176;
        const intraRowGap = 112;
        const nodeGap = 32;
        const maxColumnsByLevel = {
            0: 3,
            1: 8,
            2: 10,
            3: 8
        };

        sortedLevels.forEach((level) => {
            const layerNodes = [...(grouped.get(level) || [])].sort((a, b) => {
                const idA = String(a?.id || '').toLowerCase();
                const idB = String(b?.id || '').toLowerCase();
                const rootA = idA.includes('root') ? 1 : 0;
                const rootB = idB.includes('root') ? 1 : 0;
                if (rootA !== rootB) return rootB - rootA;
                const typeA = String(a?.type || '');
                const typeB = String(b?.type || '');
                if (typeA !== typeB) return typeA.localeCompare(typeB, 'zh');
                return String(a?.label || '').localeCompare(String(b?.label || ''), 'zh');
            });

            const maxColumns = maxColumnsByLevel[level] || 8;
            const rows = Math.max(1, Math.ceil(layerNodes.length / maxColumns));
            for (let row = 0; row < rows; row += 1) {
                const startIdx = row * maxColumns;
                const rowItems = layerNodes.slice(startIdx, startIdx + maxColumns);
                const rowWidth = rowItems.reduce((sum, node, index) => {
                    const dims = getConceptNodeDimensions(node);
                    return sum + dims.width + (index > 0 ? nodeGap : 0);
                }, 0);
                const startX = Math.max(horizontalPadding, (CONCEPT_CANVAS_BASE_WIDTH - rowWidth) / 2);
                const rowY = verticalPadding + (level * layerGap) + (row * intraRowGap);

                let cursorX = startX;
                rowItems.forEach((node) => {
                    const dims = getConceptNodeDimensions(node);
                    const nextX = cursorX;
                    const nextY = rowY;
                    layoutNodes.push({
                        ...node,
                        level,
                        x: nextX,
                        y: nextY
                    });
                    cursorX += dims.width + nodeGap;
                });
            }
        });
        return { nodes: layoutNodes, edges };
    }, []);

    const getDerivedConceptNodesFromGraph = useCallback((graphDraft) => {
        const items = Array.isArray(graphDraft?.nodes) ? graphDraft.nodes : [];
        const seen = new Set();
        const result = [];
        items.forEach((node) => {
            const type = String(node?.type || '').toLowerCase();
            const label = String(node?.label || '').trim();
            if (!label) return;
            if (type === 'document' || type === 'abstract') return;
            const key = label.toLowerCase();
            if (seen.has(key)) return;
            seen.add(key);
            result.push(label);
        });
        return result;
    }, []);

    const handleAddConceptNode = () => {
        const value = newConceptNode.trim();
        if (!value) return;
        const duplicate = conceptGraphDraft.nodes.some((node) => String(node?.label || '').trim().toLowerCase() === value.toLowerCase());
        if (duplicate) {
            showAppToast({ message: '节点已存在，请勿重复新增', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        const nodeType = CONCEPT_NODE_META[newConceptNodeType] ? newConceptNodeType : 'concept';
        const typeMeta = CONCEPT_NODE_META[nodeType];
        const fallbackDims = getConceptNodeDimensions({ label: value, type: nodeType });
        const fallbackX = 120 + ((conceptGraphDraft.nodes.length % 6) * (fallbackDims.width + 24));
        const fallbackY = 140 + (Math.floor(conceptGraphDraft.nodes.length / 6) * 120);
        const nodeId = `custom_${Date.now()}`;
        const next = {
            nodes: [
                ...conceptGraphDraft.nodes,
                {
                    id: nodeId,
                    label: value,
                    type: nodeType,
                    color: typeMeta.color,
                    level: typeMeta.level,
                    x: fallbackX,
                    y: fallbackY,
                    related_fields: [],
                    file_id: null,
                    content_summary: ''
                }
            ],
            edges: [...conceptGraphDraft.edges]
        };
        setConceptGraphDraft(next);
        setSelectedConceptNodeId(nodeId);
        setSelectedConceptEdgeId('');
        setNewConceptNode('');
    };

    const updateConceptNode = (nodeId, patch) => {
        setConceptGraphDraft((prev) => ({
            nodes: prev.nodes.map((node) => {
                if (node.id !== nodeId) return node;
                const nextType = patch.type ?? node.type;
                const typeMeta = CONCEPT_NODE_META[nextType] || CONCEPT_NODE_META.concept;
                return {
                    ...node,
                    ...patch,
                    type: nextType,
                    color: patch.color ?? node.color ?? typeMeta.color,
                    level: Number.isFinite(Number(patch.level)) ? Number(patch.level) : (node.level ?? typeMeta.level)
                };
            }),
            edges: prev.edges
        }));
    };

    const deleteConceptNode = (nodeId) => {
        setConceptGraphDraft((prev) => ({
            nodes: prev.nodes.filter((node) => node.id !== nodeId),
            edges: prev.edges.filter((edge) => edge.source !== nodeId && edge.target !== nodeId)
        }));
        if (selectedConceptNodeId === nodeId) setSelectedConceptNodeId('');
    };

    const addConceptEdge = () => {
        const source = String(newRelationSourceId || '').trim();
        const target = String(newRelationTargetId || '').trim();
        const predicate = String(newRelationPredicate || '').trim() || '关联';
        if (!source || !target || source === target) {
            showAppToast({ message: '请选择有效的起点和终点节点', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        const duplicate = conceptGraphDraft.edges.some((edge) =>
            edge.source === source && edge.target === target && String(edge.predicate || '') === predicate
        );
        if (duplicate) {
            showAppToast({ message: '该关系已存在', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        const edgeId = `custom_edge_${Date.now()}`;
        setConceptGraphDraft((prev) => ({
            nodes: prev.nodes,
            edges: [
                ...prev.edges,
                { id: edgeId, source, target, predicate }
            ]
        }));
        setSelectedConceptEdgeId(edgeId);
        setNewRelationPredicate('');
    };

    const updateConceptEdge = (edgeId, patch) => {
        setConceptGraphDraft((prev) => ({
            nodes: prev.nodes,
            edges: prev.edges.map((edge) => (edge.id === edgeId ? { ...edge, ...patch } : edge))
        }));
    };

    const deleteConceptEdge = (edgeId) => {
        setConceptGraphDraft((prev) => ({
            nodes: prev.nodes,
            edges: prev.edges.filter((edge) => edge.id !== edgeId)
        }));
        if (selectedConceptEdgeId === edgeId) setSelectedConceptEdgeId('');
    };

    const startConceptNodeDrag = (event, node) => {
        const canvasEl = conceptCanvasRef.current;
        if (!canvasEl) return;
        const rect = canvasEl.getBoundingClientRect();
        const x = Number(node?.x) || 0;
        const y = Number(node?.y) || 0;
        conceptDragRef.current = {
            active: true,
            nodeId: node.id,
            offsetX: event.clientX - rect.left - x,
            offsetY: event.clientY - rect.top - y
        };
        setSelectedConceptNodeId(node.id);
        setSelectedConceptEdgeId('');
    };

    useEffect(() => {
        if (!conceptDialogOpen) return undefined;

        const handleMouseMove = (event) => {
            const drag = conceptDragRef.current;
            if (!drag.active || !drag.nodeId) return;
            const canvasEl = conceptCanvasRef.current;
            if (!canvasEl) return;
            const rect = canvasEl.getBoundingClientRect();
            const nextX = event.clientX - rect.left - drag.offsetX;
            const nextY = event.clientY - rect.top - drag.offsetY;
            setConceptGraphDraft((prev) => ({
                nodes: prev.nodes.map((node) => (
                    node.id === drag.nodeId
                        ? { ...node, x: Math.max(18, nextX), y: Math.max(18, nextY) }
                        : node
                )),
                edges: prev.edges
            }));
        };

        const handleMouseUp = () => {
            if (conceptDragRef.current.active) {
                conceptDragRef.current = {
                    active: false,
                    nodeId: '',
                    offsetX: 0,
                    offsetY: 0
                };
            }
        };

        window.addEventListener('mousemove', handleMouseMove);
        window.addEventListener('mouseup', handleMouseUp);
        return () => {
            window.removeEventListener('mousemove', handleMouseMove);
            window.removeEventListener('mouseup', handleMouseUp);
        };
    }, [conceptDialogOpen]);

    const openConceptBuilderDialog = async () => {
        setGeneratingConceptGraph(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/planning/concept-nodes`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    selected_tables: planningState.selectedTables,
                    selected_file_ids: effectivePlanningSelectedFileIds,
                    concept_nodes: planningState.conceptNodes
                })
            });
            if (!resp.ok) throw new Error('concept nodes failed');
            const data = await resp.json();
            const nodes = data.concept_nodes || [];
            const conceptGraph = data.concept_graph || {};
            const normalizedGraph = applyConceptAutoLayout(normalizeConceptGraphDraft(conceptGraph));
            const derivedNodes = getDerivedConceptNodesFromGraph(normalizedGraph);

            setConceptNodesDraft(derivedNodes.length > 0 ? derivedNodes : nodes);
            setConceptGraphDraft(normalizedGraph);
            setSelectedConceptNodeId('');
            setSelectedConceptEdgeId('');
            setNewRelationSourceId('');
            setNewRelationTargetId('');
            setNewRelationPredicate('');
            setNewConceptNode('');
            setNewConceptNodeType('concept');

            setPlanningState((prev) => ({
                ...prev,
                conceptNodes: derivedNodes.length > 0 ? derivedNodes : nodes,
                conceptGraph
            }));
            setConceptDialogOpen(true);
        } catch {
            showAppToast({ message: "概念节点生成失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setGeneratingConceptGraph(false);
        }
    };

    useEffect(() => {
        if (!conceptDialogOpen) return;
        const derived = getDerivedConceptNodesFromGraph(conceptGraphDraft);
        setConceptNodesDraft(derived);
    }, [conceptGraphDraft, conceptDialogOpen, getDerivedConceptNodesFromGraph]);

    const handleBuildOntologyModel = async () => {
        const derivedConceptNodes = getDerivedConceptNodesFromGraph(conceptGraphDraft);
        if (derivedConceptNodes.length === 0) {
            showAppToast({ message: "请至少保留一个可建模的实体类型节点", intent: Intent.WARNING, icon: "warning-sign" });
            return;
        }

        const conceptGraphPayload = {
            ...(planningState.conceptGraph || {}),
            schema_version: 'concept-graph.v2',
            generated_at: new Date().toISOString(),
            graph: {
                nodes: conceptGraphDraft.nodes,
                edges: conceptGraphDraft.edges
            }
        };

        setBuildingOntology(true);
        try {
            const tableConnectionIds = {};
            planningState.selectedTables.forEach((tableName) => {
                const tableConnectionId = resolveTableConnectionId(tableName);
                if (tableConnectionId > 0) {
                    tableConnectionIds[tableName] = tableConnectionId;
                }
            });
            const hasTableMapping = Object.keys(tableConnectionIds).length > 0;
            const connectionNum = Number(serverTableConnectionId || 0);
            const payload = {
                selected_tables: planningState.selectedTables,
                selected_file_ids: effectivePlanningSelectedFileIds,
                concept_nodes: derivedConceptNodes,
                concept_graph: conceptGraphPayload
            };
            if (hasTableMapping) {
                payload.table_connection_ids = tableConnectionIds;
            }
            if (!hasTableMapping && connectionNum > 0) {
                payload.connection_id = connectionNum;
            }
            const resp = await authFetch(`${API_BASE_URL}/api/planning/build-ontology`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            if (!resp.ok) throw new Error('build ontology failed');
            const data = await resp.json();
            const next = {
                ...planningState,
                conceptNodes: derivedConceptNodes,
                conceptGraph: data?.concept_graph || conceptGraphPayload
            };
            setPlanningState(next);
            await savePlanningState(next);
            showAppToast({ message: "已构建本体建模图，正在跳转...", intent: Intent.SUCCESS, icon: "tick" });
            setConceptDialogOpen(false);
            navigate('/modeling');
        } catch {
            showAppToast({ message: "构建本体建模图失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setBuildingOntology(false);
        }
    };

    const closeConceptDialog = async () => {
        const derivedConceptNodes = getDerivedConceptNodesFromGraph(conceptGraphDraft);
        const conceptGraphPayload = {
            ...(planningState.conceptGraph || {}),
            schema_version: 'concept-graph.v2',
            generated_at: new Date().toISOString(),
            graph: {
                nodes: conceptGraphDraft.nodes,
                edges: conceptGraphDraft.edges
            }
        };
        const next = {
            ...planningState,
            conceptNodes: derivedConceptNodes,
            conceptGraph: conceptGraphPayload
        };
        setPlanningState(next);
        setConceptDialogOpen(false);
        await savePlanningState(next);
    };

    const fetchConnections = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/db/connections?_t=${Date.now()}`, {
                cache: 'no-store'
            });
            if (!resp.ok) return [];
            const data = await resp.json();
            const list = data.connections || [];
            setDbConnections(list);
            return list;
        } catch {
            return [];
        }
    };

    const loadServerTables = async (connectionIdValue = '') => {
        const connectionNum = Number(connectionIdValue || 0);
        const connectionQuery = connectionNum > 0 ? `&connection_id=${connectionNum}` : '';
        try {
            setStructuredTablesLoading(true);
            const resp = await authFetch(`${API_BASE_URL}/api/tables-with-connection?_t=${Date.now()}${connectionQuery}`, {
                cache: 'no-store'
            });
            if (!resp.ok) return [];
            const data = await resp.json();
            const tablesData = Array.isArray(data.tables) ? data.tables : [];

            // 提取表名和connection_id映射
            const tableNames = tablesData
                .map((t) => (typeof t === 'string' ? t : t?.name))
                .map((name) => String(name || '').trim())
                .filter(Boolean);
            const connectionMap = {};
            tablesData.forEach((t) => {
                if (typeof t === 'object' && t.name && t.connection_id) {
                    const normalizedName = String(t.name || '').trim();
                    if (!normalizedName) return;
                    connectionMap[normalizedName] = t.connection_id;
                    connectionMap[normalizedName.toLowerCase()] = t.connection_id;
                }
            });

            setAvailableTables(tableNames);
            setTablesSource('server');
            setServerTableConnectionId(connectionNum > 0 ? String(connectionNum) : '');
            setTableConnectionMap(connectionMap);
            setDatabaseTables({});
            setSelectedTables(tableNames.slice(0, MAX_STRUCTURED_TABLE_SELECTION));
            setCurrentPreviewTable(tableNames[0] || '');
            setPageIndex(0);
            return tableNames;
        } catch {
            return [];
        } finally {
            setStructuredTablesLoading(false);
        }
    };

    const resolveTableConnectionId = (tableName) => {
        const normalizedName = String(tableName || '').trim();
        if (!normalizedName) return 0;
        return Number(
            tableConnectionMap[normalizedName]
            || tableConnectionMap[normalizedName.toLowerCase()]
            || 0
        );
    };

    const loadHistorySqlTables = async (connectionIdValue) => {
        const connectionNum = Number(connectionIdValue || 0);
        if (!connectionNum) {
            setHistorySqlTables([]);
            return [];
        }
        try {
            setHistorySqlLoading(true);
            const resp = await authFetch(`${API_BASE_URL}/api/planning/history-sql/tables?connection_id=${connectionNum}`);
            if (!resp.ok) throw new Error(await getErrorDetail(resp, '读取历史SQL数据表失败'));
            const data = await resp.json();
            const tables = Array.isArray(data.tables) ? data.tables : [];
            setHistorySqlTables(tables);
            return tables;
        } catch (error) {
            setHistorySqlTables([]);
            showAppToast({ message: error?.message || '读取历史SQL数据表失败', intent: Intent.DANGER, icon: 'error' });
            return [];
        } finally {
            setHistorySqlLoading(false);
        }
    };

    const loadHistorySqlConfig = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/planning/history-sql/config?_t=${Date.now()}`, {
                cache: 'no-store'
            });
            if (!resp.ok) return;
            const data = await resp.json();
            setHistorySqlConfig({
                configured: Boolean(data.configured),
                connection_id: Number(data.connection_id || 0),
                table_name: String(data.table_name || ''),
                sql_column: String(data.sql_column || ''),
                updated_at: String(data.updated_at || ''),
                table_exists: Boolean(data.table_exists),
                sql_column_exists: Boolean(data.sql_column_exists),
                error: String(data.error || '')
            });
            setHistorySqlForm({
                connectionId: data.connection_id ? String(data.connection_id) : '',
                tableName: String(data.table_name || ''),
                sqlColumn: String(data.sql_column || '')
            });
            if (data.connection_id) {
                await loadHistorySqlTables(data.connection_id);
            } else {
                setHistorySqlTables([]);
            }
        } catch {
            // ignore
        }
    };

    const refreshHistorySqlStats = async (tables = planningState.selectedTables) => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/planning/history-sql/stats`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ selected_tables: tables || [] })
            });
            if (!resp.ok) return;
            const data = await resp.json();
            setHistorySqlStats({
                configured: Boolean(data.configured),
                matched_query_count: Number(data.matched_query_count || 0),
                total_query_count: Number(data.total_query_count || 0),
                selected_table_count: Number(data.selected_table_count || 0)
            });
        } catch {
            // ignore
        }
    };

    const handleSaveHistorySqlConfig = async () => {
        const connectionNum = Number(historySqlForm.connectionId || 0);
        const tableName = (historySqlForm.tableName || '').trim();
        if (!connectionNum) {
            showAppToast({ message: '请先选择数据库连接', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        if (!tableName) {
            showAppToast({ message: '请先选择历史SQL数据表', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        try {
            setHistorySqlSaving(true);
            const resp = await authFetch(`${API_BASE_URL}/api/planning/history-sql/config`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    connection_id: connectionNum,
                    table_name: tableName
                })
            });
            if (!resp.ok) throw new Error(await getErrorDetail(resp, '保存历史SQL配置失败'));
            const data = await resp.json();
            setHistorySqlConfig({
                configured: Boolean(data.configured),
                connection_id: Number(data.connection_id || 0),
                table_name: String(data.table_name || ''),
                sql_column: String(data.sql_column || ''),
                updated_at: String(data.updated_at || ''),
                table_exists: true,
                sql_column_exists: true,
                error: ''
            });
            setHistorySqlForm((prev) => ({
                ...prev,
                connectionId: String(data.connection_id || ''),
                tableName: String(data.table_name || ''),
                sqlColumn: String(data.sql_column || '')
            }));
            await refreshHistorySqlStats(planningState.selectedTables);
            showAppToast({ message: '历史SQL配置已保存', intent: Intent.SUCCESS, icon: 'tick' });
        } catch (error) {
            showAppToast({ message: error?.message || '保存历史SQL配置失败', intent: Intent.DANGER, icon: 'error' });
        } finally {
            setHistorySqlSaving(false);
        }
    };

    const [executeModelingController, setExecuteModelingController] = useState(null);

    const handleOpenExecuteOntologyModeling = async () => {
        if (planningState.selectedTables.length === 0 && effectivePlanningSelectedFileIds.length === 0) {
            showAppToast({ message: '请先选择结构化数据表或非结构化文档', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }

        setGeneratingConceptGraph(true);
        const controller = new AbortController();
        setExecuteModelingController(controller);
        try {
            const timeoutId = setTimeout(() => controller.abort(), EXECUTE_MODELING_TIMEOUT_MS);

            // 构建表和connection_id的映射
            const tableConnectionIds = {};
            planningState.selectedTables.forEach(tableName => {
                const tableConnectionId = resolveTableConnectionId(tableName);
                if (tableConnectionId > 0) {
                    tableConnectionIds[tableName] = tableConnectionId;
                }
            });

            // 优先传递表级别映射；仅在无映射时回退到单一connection_id
            const hasTableMapping = Object.keys(tableConnectionIds).length > 0;
            const connectionNum = Number(serverTableConnectionId || historySqlConfig?.connection_id || 0);

            const payload = {
                selected_tables: planningState.selectedTables,
                selected_file_ids: effectivePlanningSelectedFileIds
            };

            if (hasTableMapping) {
                payload.table_connection_ids = tableConnectionIds;
            }
            if (!hasTableMapping && connectionNum > 0) {
                payload.connection_id = connectionNum;
            }

            if (Object.keys(tableColumnOverrides).length > 0) {
                payload.column_overrides = tableColumnOverrides;
            }
            let resp;
            try {
                resp = await authFetch(`${API_BASE_URL}/api/planning/modeling/execute`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload),
                    signal: controller.signal
                });
            } finally {
                clearTimeout(timeoutId);
            }
            if (!resp.ok) throw new Error(await getErrorDetail(resp, '执行本体建模失败'));

            const data = await resp.json();
            const nextConceptNodes = (Array.isArray(data?.execution_json?.entity_types) ? data.execution_json.entity_types : [])
                .map((item) => String(item?.entity_type_zh || item?.entity_type || '').trim())
                .filter(Boolean);
            const nextState = {
                ...planningState,
                conceptNodes: nextConceptNodes,
                conceptGraph: {}
            };
            setPlanningState(nextState);
            await savePlanningState(nextState);

            showAppToast({ message: '本体建模执行完成，正在跳转...', intent: Intent.SUCCESS, icon: 'tick' });
            navigate('/modeling');
        } catch (error) {
            if (error?.name === 'AbortError' || error?.message?.includes('The user aborted a request')) {
                showAppToast({
                    message: '已为您停止执行本体建模。',
                    intent: Intent.WARNING,
                    icon: 'warning-sign'
                });
            } else {
                const errText = error?.message || '执行本体建模失败';
                if (handleModelApiConfigError(errText, '执行本体建模失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                    return;
                }
                showAppToast({ message: errText, intent: Intent.DANGER, icon: 'error' });
            }
        } finally {
            setGeneratingConceptGraph(false);
            setExecuteModelingController(null);
        }
    };

    const handleCancelExecuteModeling = () => {
        if (executeModelingController) {
            executeModelingController.abort();
        }
        setGeneratingConceptGraph(false);
    };

    useEffect(() => {
        if (!generatingConceptGraph) {
            setModelingDraftElapsed(0);
            return;
        }
        const startAt = Date.now();
        setModelingDraftElapsed(0);
        const timer = setInterval(() => {
            setModelingDraftElapsed(Math.floor((Date.now() - startAt) / 1000));
        }, 1000);
        return () => clearInterval(timer);
    }, [generatingConceptGraph]);

    useEffect(() => {
        let isMounted = true;
        const bootstrap = async () => {
            if (!isMounted) return;
            const connections = await fetchConnections();
            if (!isMounted) return;
            const preferredConnectionId = String(selectedConnectionId || connections?.[0]?.id || '');
            if (!selectedConnectionId && preferredConnectionId) {
                setSelectedConnectionId(preferredConnectionId);
            }
            await loadServerTables();
        };

        bootstrap();

        return () => {
            isMounted = false;
        };
    }, [hasLastFusion]);

    useEffect(() => {
        let cancelled = false;
        const fetchTablesByConnection = async (conn, retry = 1) => {
            let attempt = 0;
            while (attempt <= retry) {
                try {
                    const resp = await authFetch(`${API_BASE_URL}/api/db/tables`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            db_type: conn.db_type,
                            host: conn.host,
                            port: conn.port,
                            username: conn.username,
                            password: conn.password,
                            database: conn.database
                        })
                    });
                    if (!resp.ok) throw new Error('load tables failed');
                    const data = await resp.json();
                    return Array.isArray(data.tables) ? data.tables : [];
                } catch (error) {
                    attempt += 1;
                    if (attempt > retry) {
                        throw error;
                    }
                }
            }
            return [];
        };
        const loadTablesForConnections = async () => {
            for (const conn of dbConnections) {
                setConnectionTables((prev) => ({
                    ...prev,
                    [conn.id]: { loading: true, tables: [], error: '' }
                }));
                try {
                    const tables = await fetchTablesByConnection(conn, 1);
                    if (cancelled) return;
                    setConnectionTables((prev) => ({
                        ...prev,
                        [conn.id]: { loading: false, tables, error: '' }
                    }));
                } catch {
                    if (cancelled) return;
                    setConnectionTables((prev) => ({
                        ...prev,
                        [conn.id]: { loading: false, tables: [], error: '加载失败' }
                    }));
                }
            }
        };
        if (dbConnections.length > 0) {
            loadTablesForConnections();
        } else {
            setConnectionTables({});
        }
        return () => {
            cancelled = true;
        };
    }, [dbConnections]);

    const loadOntologyDoc = async () => {
        setOntologyDocLoading(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/doc`);
            if (!resp.ok) throw new Error('load failed');
            const data = await resp.json();
            const content = data.content || '';
            setOntologyDocContent(content);
            setOntologyDocOriginal(content);
        } catch {
            showAppToast({ message: "加载本体建模文档失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setOntologyDocLoading(false);
        }
    };

    const handleSaveOntologyDoc = async () => {
        if (ontologyDocSaving) return;
        setOntologyDocSaving(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/ontology/doc`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ content: ontologyDocContent })
            });
            if (!resp.ok) throw new Error('save failed');
            const data = await resp.json();
            const content = data.content ?? ontologyDocContent;
            setOntologyDocContent(content);
            setOntologyDocOriginal(content);
            setOntologyDocEditOpen(false);
            showAppToast({ message: "本体建模文档已保存", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "保存本体建模文档失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setOntologyDocSaving(false);
        }
    };

    useEffect(() => {
        if (!ontologyDocEditOpen) return;
        loadOntologyDoc();
    }, [ontologyDocEditOpen]);

    // AI优化
    const handleAiOptimize = async () => {
        if (!aiSuggestion.trim()) return;
        setAiOptimizing(true);
        setAiProgress({ elapsed: 0, status: '准备上下文数据...' });
        setIsStreaming(false);
        setOptimizedDocs([]);
        setAiDiffDocId(null);

        // 启动计时器
        const startTime = Date.now();
        const statusMessages = [
            '准备上下文数据...',
            '分析结构化数据...',
            '读取非结构化文档...',
            '构建提示词...',
            '发送请求到 AI...',
            'AI 正在思考...',
            '生成优化建议...',
            '整理输出内容...'
        ];
        let statusIndex = 0;

        const progressInterval = setInterval(() => {
            const elapsed = Math.floor((Date.now() - startTime) / 1000);
            if (elapsed > 0 && elapsed % 3 === 0 && statusIndex < statusMessages.length - 1) {
                statusIndex++;
            }
            setAiProgress({
                elapsed,
                status: statusMessages[statusIndex]
            });
        }, 1000);

        try {
            const targetDocs = fusionDocs.filter((doc) => aiTargetDocIds.includes(doc.id));
            if (targetDocs.length === 0) {
                showAppToast({ message: "请选择至少一个融合文档进行优化", intent: Intent.WARNING, icon: "warning-sign" });
                clearInterval(progressInterval);
                setAiOptimizing(false);
                return;
            }

            const structuredTables = selectedTables.length > 0 ? selectedTables : availableTables;
            const structuredTableContext = structuredTables.length > 0
                ? structuredTables.map((table) => `- ${table}`).join('\n')
                : '（暂无）';

            const structuredExtractContext = `实体类型识别：${structuredEntities.join('、')}\n关系抽取：${structuredRelations.join('；')}`;
            const unstructuredExtractContext = `实体类型识别：${unstructuredEntities.join('、')}\n关系抽取：${unstructuredRelations.join('；')}`;

            const currentFusionContext = `实体类型识别：${fusionEntityOrder.join('、')}\n关系抽取：${Object.values(fusionRelationsByEntity).flat().join('；')}`;

            const unstructuredContext = markdownFiles.length
                ? markdownFiles.map((file) => `### 文件: ${file.name}\n${file.content}`).join('\n\n---\n\n')
                : '（暂无）';

            const previousFusionDocs = fusionDocs.length
                ? fusionDocs
                    .map((file) => `### 文件夹: ${file.folder}\n#### 文件: ${file.name}\n${file.content}`)
                    .join('\n\n---\n\n')
                : '（暂无）';

            const targetDocList = targetDocs.map((file) => `${file.folder}/${file.name}`).join('\n');

            const outputOrder = targetDocs.map((file) => `${file.folder}::${file.name}`).join('\n');

            const systemPrompt = `You are a knowledge engineering expert. Optimize ONLY the selected documents.

Output rules (strict):
1. Output plain text only. No JSON, no explanations.
2. Output documents strictly in this format, in the exact order given:
<<<FILE folder::name>>>
...optimized Markdown content...
<<<END_FILE>>>
3. Only output the documents listed. Do not add or remove files.
4. Do not wrap content in code fences.`;

            const userPrompt = `## 1. Structured Tables
${structuredTableContext}

## 2. Unstructured Markdown (Full Content)
${unstructuredContext}

## 3. Structured Extraction
${structuredExtractContext}

## 4. Unstructured Extraction
${unstructuredExtractContext}

## 5. Current Fusion Result
${currentFusionContext}

## 6. Previous Fusion Docs
${previousFusionDocs}

## 7. Documents to Optimize (Ordered)
${outputOrder}

## 8. User Instructions
${aiSuggestion}

Please output optimized documents in the required format.`;

            const orderedKeys = targetDocs.map((doc) => `${doc.folder}::${doc.name}`);
            const docContentMap = new Map(orderedKeys.map((key) => [key, null]));
            const updateOptimizedDocs = () => {
                setOptimizedDocs(orderedKeys.map((key) => {
                    const [folder, name] = key.split('::');
                    return { folder, name, content: docContentMap.get(key) };
                }));
            };


            const response = await authFetch(`${API_BASE_URL}/api/ai/optimize`, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify({
                    messages: [
                        { role: 'system', content: systemPrompt },
                        { role: 'user', content: userPrompt }
                    ],
                    temperature: 0.6,
                    max_tokens: 4000,
                    stream: false
                })
            });

            if (!response.ok) {
                let detail = '';
                try {
                    detail = await response.text();
                } catch {
                    detail = '';
                }
                const suffix = detail ? ` - ${detail}` : '';
                throw new Error(`API request failed: ${response.status} ${response.statusText}${suffix}`);
            }

            const data = await response.json();
            const content = data?.choices?.[0]?.message?.content || data?.choices?.[0]?.text || '';
            const fullText = content || '';
            if (!fullText.trim()) {
                throw new Error('AI returned no content');
            }

            let filled = false;
            const markerRegex = /<<<FILE\s+([^>]+)>>>\s*([\s\S]*?)\s*<<<END_FILE>>>/g;
            const markerMatches = [...fullText.matchAll(markerRegex)];
            if (markerMatches.length > 0) {
                const allowedKeys = new Set(orderedKeys);
                markerMatches.forEach((match) => {
                    const header = (match[1] || '').trim();
                    const body = match[2] || '';
                    const parts = header.split('::');
                    const key = `${(parts[0] || '').trim()}::${(parts[1] || '').trim()}`;
                    if (allowedKeys.has(key)) {
                        docContentMap.set(key, body);
                        filled = true;
                    }
                });
            }

            if (!filled && orderedKeys.length === 1) {
                docContentMap.set(orderedKeys[0], fullText.trim());
                filled = true;
            }

            if (!filled) {
                let parsed;
                try {
                    parsed = JSON.parse(fullText);
                } catch {
                    const jsonMatch = fullText.match(/\{[\s\S]*\}/);
                    parsed = jsonMatch ? JSON.parse(jsonMatch[0]) : null;
                }
                if (parsed && Array.isArray(parsed.files)) {
                    const allowedKeys = new Set(orderedKeys);
                    parsed.files
                        .filter((doc) => allowedKeys.has(`${doc.folder}::${doc.name}`))
                        .forEach((doc) => {
                            docContentMap.set(`${doc.folder}::${doc.name}`, doc.content || '');
                        });
                }
            }

            updateOptimizedDocs();
            setIsStreaming(false);
            setAiDiffDialogOpen(true);
        } catch (error) {
            console.error('AI优化失败:', error);
            showAppToast({
                message: `AI优化失败: ${error.message}`,
                intent: Intent.DANGER,
                icon: "error",
                timeout: 5000
            });
        } finally {
            clearInterval(progressInterval);
            setAiOptimizing(false);
        }
    };

    // 接受AI优化
    const handleAcceptOptimization = () => {
        const optimizedKeys = new Set(optimizedDocs.map((doc) => `${doc.folder}::${doc.name}`));
        const list = fusionDocs.filter((doc) => optimizedKeys.has(`${doc.folder}::${doc.name}`));
        if (list.length === 0) {
            setAiDiffDialogOpen(false);
            setOptimizedDocs([]);
            setAiDiffDocId(null);
            return;
        }
        const current = list.find((doc) => doc.id === aiDiffDocId) || list[0];
        if (!current) {
            setAiDiffDocId(list[0]?.id || null);
            return;
        }
        const key = `${current.folder}::${current.name}`;
        const nextContent = optimizedDocMap.get(key);
        if (nextContent == null || nextContent === current.content) {
            const remaining = optimizedDocs.filter((doc) => `${doc.folder}::${doc.name}` !== key);
            setOptimizedDocs(remaining);
            if (remaining.length === 0) {
                setAiDiffDialogOpen(false);
                setAiSuggestion('');
                setAiDiffDocId(null);
            } else {
                const nextKey = `${remaining[0].folder}::${remaining[0].name}`;
                const nextDoc = fusionDocs.find((doc) => `${doc.folder}::${doc.name}` === nextKey);
                setAiDiffDocId(nextDoc?.id || null);
            }
            return;
        }
        const nowIso = new Date().toISOString();
        setFusionDocs((prev) => prev.map((doc) => {
            if (`${doc.folder}::${doc.name}` !== key) return doc;
            return {
                ...doc,
                content: nextContent,
                size: formatSize((nextContent || '').length),
                modified: formatDateTime(nowIso),
                wordCount: countChars(nextContent || ''),
            };
        }));
        const remaining = optimizedDocs.filter((doc) => `${doc.folder}::${doc.name}` !== key);
        setOptimizedDocs(remaining);
        if (remaining.length === 0) {
            setAiDiffDialogOpen(false);
            setAiSuggestion('');
            setAiDiffDocId(null);
        } else {
            const nextKey = `${remaining[0].folder}::${remaining[0].name}`;
            const nextDoc = fusionDocs.find((doc) => `${doc.folder}::${doc.name}` === nextKey);
            setAiDiffDocId(nextDoc?.id || null);
        }
    };

    // 拒绝AI优化
    const handleRejectOptimization = () => {
        const optimizedKeys = new Set(optimizedDocs.map((doc) => `${doc.folder}::${doc.name}`));
        const list = fusionDocs.filter((doc) => optimizedKeys.has(`${doc.folder}::${doc.name}`));
        if (list.length === 0) {
            setAiDiffDialogOpen(false);
            setOptimizedDocs([]);
            setAiDiffDocId(null);
            return;
        }
        const current = list.find((doc) => doc.id === aiDiffDocId) || list[0];
        if (!current) {
            setAiDiffDocId(list[0]?.id || null);
            return;
        }
        const key = `${current.folder}::${current.name}`;
        const remainingDocs = optimizedDocs.filter((doc) => `${doc.folder}::${doc.name}` !== key);
        setOptimizedDocs(remainingDocs);
        if (remainingDocs.length === 0) {
            setAiDiffDialogOpen(false);
            setAiDiffDocId(null);
        } else {
            const nextKey = `${remainingDocs[0].folder}::${remainingDocs[0].name}`;
            const nextDoc = fusionDocs.find((doc) => `${doc.folder}::${doc.name}` === nextKey);
            setAiDiffDocId(nextDoc?.id || null);
        }
    };

    const buildStructuredContext = (tablesSnapshot = databaseTables) => {
        return selectedTables.map((tableName) => {
            const tableData = tablesSnapshot[tableName];
            if (!tableData) return '';
            const override = tableColumnOverrides[tableName];
            let columns = tableData.columns || [];
            if (override?.selectedColumns?.length > 0) {
                columns = columns.filter((c) => override.selectedColumns.includes(c));
            }
            const renamedColumns = columns.map((c) => override?.renamedColumns?.[c] || c);
            const sampleRow = tableData.data?.[0];
            let sample = '无';
            if (sampleRow) {
                const filteredSample = {};
                (tableData.columns || []).forEach((col, i) => {
                    if (!override?.selectedColumns?.length || override.selectedColumns.includes(col)) {
                        const key = override?.renamedColumns?.[col] || col;
                        filteredSample[key] = sampleRow[i];
                    }
                });
                sample = JSON.stringify(filteredSample);
            }
            return `- 表: ${tableName}\n  字段: ${renamedColumns.join(', ')}\n  样例: ${sample}`;
        }).join('\n');
    };

    const buildUnstructuredContext = () => {
        return markdownFiles.map((file) => `### 文件: ${file.name}\n${file.content}`).join('\n\n---\n\n');
    };

    const handleFusionAnalyze = async () => {
        const baseUrl = API_BASE_URL;
        if (selectedTables.length === 0) {
            showAppToast({ message: "请先选择结构化数据表再进行融合分析", intent: Intent.WARNING, icon: "warning-sign" });
            return;
        }
        const mappedStructuredEntities = mapSelectedTablesToEntities();
        if (mappedStructuredEntities.length > 0) {
            setStructuredEntities(mappedStructuredEntities);
        }

        const ensureTablePreviews = async () => {
            const missing = selectedTables.filter((table) => !databaseTables[table]);
            if (missing.length === 0) return { ...databaseTables };
            const updates = {};
            await Promise.all(
                missing.map(async (tableName) => {
                    try {
                        let resp;
                        if (tablesSource === 'db') {
                            resp = await authFetch(`${API_BASE_URL}/api/db/preview`, {
                                method: 'POST',
                                headers: { 'Content-Type': 'application/json' },
                                body: JSON.stringify({ ...buildDbPayload(), table_name: tableName, limit: 50 })
                            });
                        } else {
                            resp = await authFetch(buildServerPreviewUrl(tableName));
                        }
                        if (!resp.ok) return;
                        const data = await resp.json();
                        updates[tableName] = {
                            columns: data.columns || [],
                            data: data.data || []
                        };
                    } catch {
                        // ignore
                    }
                })
            );
            if (Object.keys(updates).length > 0) {
                setDatabaseTables((prev) => ({ ...prev, ...updates }));
            }
            return { ...databaseTables, ...updates };
        };

        const tablesSnapshot = await ensureTablePreviews();
        const structuredContext = buildStructuredContext(tablesSnapshot);
        const unstructuredContext = buildUnstructuredContext();
        if (!structuredContext && !unstructuredContext) {
            showAppToast({ message: "当前没有可分析的数据", intent: Intent.WARNING, icon: "warning-sign" });
            return;
        }

        const startTime = Date.now();
        const statusMessages = [
            '准备分析...',
            '解析结构化数据...',
            '解析非结构化文档...',
            '融合上下文...',
            '模型推理中...',
            '生成结论...',
            '整理输出...'
        ];
        let statusIndex = 0;
        const progressInterval = setInterval(() => {
            const elapsed = Math.floor((Date.now() - startTime) / 1000);
            if (elapsed > 0 && elapsed % 3 === 0 && statusIndex < statusMessages.length - 1) {
                statusIndex++;
            }
            setFusionProgress({ elapsed, status: statusMessages[statusIndex] });
        }, 1000);

        setFusionLoading(true);

        try {
            const callAi = async (messages, maxTokens = 2000) => {
                const resp = await authFetch(`${baseUrl}/api/ai/optimize`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        messages,
                        temperature: 0.3,
                        max_tokens: maxTokens,
                        stream: false
                    })
                });
                if (!resp.ok) {
                    throw new Error(`AI请求失败: ${resp.status}`);
                }
                const data = await resp.json();
                return data?.choices?.[0]?.message?.content || '';
            };

            const normalizeRelationText = (value) => {
                let text = String(value || '').trim();
                if (!text) return '';
                text = text.replace(/[–—]/g, '-');
                text = text.replace(/\s*→\s*/g, '-');
                text = text.replace(/\s*->\s*/g, '-');
                text = text.replace(/\s*-\s*/g, '-');
                return text;
            };

            const normalizeList = (value, transform = (item) => String(item)) => {
                if (!Array.isArray(value)) return [];
                return value.map((item) => transform(item).trim()).filter(Boolean);
            };

            const parseJsonSafely = (raw) => {
                if (!raw) return null;
                let text = String(raw).trim();
                if (text.startsWith('```')) {
                    text = text.replace(/^```(?:json)?/i, '').replace(/```$/i, '').trim();
                }
                try {
                    return JSON.parse(text);
                } catch {
                    const start = text.indexOf('{');
                    const end = text.lastIndexOf('}');
                    if (start !== -1 && end !== -1 && end > start) {
                        try {
                            return JSON.parse(text.slice(start, end + 1));
                        } catch {
                            return null;
                        }
                    }
                }
                return null;
            };

            // Step 1: 结构化实体 = 选中表名映射
            const structuredEntitiesFinal = mappedStructuredEntities;
            if (structuredEntitiesFinal.length > 0) setStructuredEntities(structuredEntitiesFinal);

            // Step 2: 结构化关系 = 基于字段/样例的显式规则推断
            const structuredRelationsFinal = inferStructuredRelations(selectedTables, tablesSnapshot);
            if (structuredRelationsFinal.length > 0) setStructuredRelations(structuredRelationsFinal);

            // Step 3: 非结构化补充（仅关系增删改，不允许改变实体）
            const markdownEvidenceText = markdownFiles.map((file) => file?.content || '').join('\n');
            const aliasMap = buildEntityAliasMap(structuredEntitiesFinal);
            const structuredRelationSet = new Set(structuredRelationsFinal);

            const extractedUnstructuredRelations = filterRelationsByEvidence(
                extractRelationsFromMarkdown(markdownFiles)
                    .map(normalizeRelationText)
                    .map((rel) => normalizeRelationEntities(rel, aliasMap))
                    .filter(Boolean),
                markdownEvidenceText
            );

            const unstructuredSystemPrompt = `你是一名知识工程分析师，需要基于非结构化文档内容，并结合已知结构化实体/关系，找出“新增/删除/替换”的关系。\n\n输出要求：\n1. 仅输出 JSON，不要输出解释文本\n2. JSON 结构：{ \"add_relations\": [\"A-关系-B\"], \"remove_relations\": [\"A-关系-B\"], \"modify_relations\": [{\"from\":\"A-旧关系-B\",\"to\":\"A-新关系-B\"}] }\n3. 仅输出“补充/删除/替换”的关系，不要输出实体列表。\n4. 关系必须来自文档明确语句，且关系两端必须属于已给出的结构化实体。\n5. 若无补充，可返回空数组。`;
            const unstructuredUserPrompt = `# 已有结构化实体\n${structuredEntitiesFinal.join('、') || '无'}\n\n# 已有结构化关系\n${structuredRelationsFinal.join('；') || '无'}\n\n# 非结构化数据（.md 全量内容）\n${unstructuredContext}\n\n请输出补充/删除/替换的关系。`;

            const unstructuredContent = await callAi([
                { role: 'system', content: unstructuredSystemPrompt },
                { role: 'user', content: unstructuredUserPrompt }
            ], 1600);

            const unstructuredParsed = parseJsonSafely(unstructuredContent) || {};
            const addRelationsNext = filterRelationsByEvidence(
                normalizeList(unstructuredParsed.add_relations, normalizeRelationText)
                    .map((rel) => normalizeRelationEntities(rel, aliasMap))
                    .filter(Boolean),
                markdownEvidenceText
            );
            const removeRelationsNext = filterRelationsByEvidence(
                normalizeList(unstructuredParsed.remove_relations, normalizeRelationText)
                    .map((rel) => normalizeRelationEntities(rel, aliasMap))
                    .filter(Boolean),
                markdownEvidenceText
            );
            const modifyRelationsNext = (Array.isArray(unstructuredParsed.modify_relations) ? unstructuredParsed.modify_relations : [])
                .map((item) => ({
                    from: normalizeRelationEntities(normalizeRelationText(item?.from || ''), aliasMap),
                    to: normalizeRelationEntities(normalizeRelationText(item?.to || ''), aliasMap),
                    source: 'ai'
                }))
                .filter((item) => item.from && item.to);

            const addRelationCandidates = new Set([...extractedUnstructuredRelations, ...addRelationsNext]);

            const splitToKey = (rel) => {
                const parts = splitRelationParts(rel);
                if (!parts) return '';
                return `${parts.left}||${parts.right}`;
            };

            const structuredByKey = new Map();
            structuredRelationsFinal.forEach((rel) => {
                const key = splitToKey(rel);
                if (key && !structuredByKey.has(key)) structuredByKey.set(key, rel);
            });

            const modifyList = [...modifyRelationsNext];
            const addList = [];

            addRelationCandidates.forEach((rel) => {
                if (!rel) return;
                const key = splitToKey(rel);
                const structuredRel = structuredByKey.get(key);
                if (structuredRel && structuredRel !== rel) {
                    modifyList.push({ from: structuredRel, to: rel, source: 'derived' });
                } else if (!structuredRelationSet.has(rel)) {
                    addList.push(rel);
                }
            });

            const removeList = removeRelationsNext.filter((rel) => structuredRelationSet.has(rel));

            const scoreModify = (item) => {
                let score = 0;
                if (item.source === 'ai') score += 2;
                if (item.source === 'derived') score += 1;
                if (extractedUnstructuredRelations.includes(item.to)) score += 3;
                if (addRelationsNext.includes(item.to)) score += 1;
                return score;
            };

            const bestModifyMap = new Map();
            modifyList.forEach((item) => {
                if (!item?.from || !item?.to) return;
                if (item.from === item.to) return;
                if (!structuredRelationSet.has(item.from)) return;
                if (removeList.includes(item.from)) return;
                const current = bestModifyMap.get(item.from);
                if (!current || scoreModify(item) > scoreModify(current)) {
                    bestModifyMap.set(item.from, item);
                }
            });

            const uniqueModifyList = Array.from(bestModifyMap.values()).map(({ from, to }) => ({ from, to }));

            const unstructuredRelationsDisplay = [
                ...addList.map((rel) => `新增: ${rel}`),
                ...removeList.map((rel) => `删除: ${rel}`),
                ...uniqueModifyList.map((pair) => `修改: ${pair.from} => ${pair.to}`)
            ];
            setUnstructuredRelations(unstructuredRelationsDisplay);

            const unstructuredEntitiesFinal = structuredEntitiesFinal;
            setUnstructuredEntities(unstructuredEntitiesFinal);
            const unstructuredEntitiesForSave = unstructuredEntitiesFinal;
            const unstructuredRelationsForSave = unstructuredRelationsDisplay;

            // Step 4: 融合结果 = 结构化关系 + 非结构化增删改后的结果
            const effectiveRelations = structuredRelationsFinal
                .filter((rel) => !removeList.includes(rel))
                .map((rel) => {
                    const modified = uniqueModifyList.find((item) => item.from === rel);
                    return modified ? modified.to : rel;
                });
            addList.forEach((rel) => {
                if (!effectiveRelations.includes(rel)) effectiveRelations.push(rel);
            });

            const mergedEntities = Array.from(new Set([...structuredEntitiesFinal]));
            if (mergedEntities.length > 0) setFusionEntities(mergedEntities);

            const mergedRelations = Array.from(new Set([...effectiveRelations]));
            if (mergedRelations.length > 0) setFusionRelations(mergedRelations);

            const summary = mergedEntities.length > 0
                ? `融合完成：结构化关系 ${structuredRelationsFinal.length} 条，补充新增 ${addList.length} 条，删除 ${removeList.length} 条，修改 ${uniqueModifyList.length} 条。`
                : '分析完成';
            const markdown = '';

            if (fusionResult?.summary || fusionResult?.markdown) {
                setFusionHistory((prev) => [
                    {
                        id: Date.now(),
                        created_at: new Date().toISOString(),
                        summary: fusionResult.summary,
                        markdown: fusionResult.markdown
                    },
                    ...prev
                ]);
            }

            setFusionResult({ summary, markdown });
            setHasLastFusion(true);

            const docs = Array.isArray(unstructuredParsed?.docs) ? unstructuredParsed.docs : (Array.isArray(unstructuredParsed?.files) ? unstructuredParsed.files : []);
            const docList = docs.filter((doc) => doc && doc.folder && doc.name);
            if (docList.length > 0) {
                const nowIso = new Date().toISOString();
                const docSeed = Date.now();
                setFusionDocs((prev) => {
                    const byKey = new Map(prev.map((doc) => [`${doc.folder}::${doc.name}`, doc]));
                    docList.forEach((doc, idx) => {
                        const folder = String(doc.folder || '').trim();
                        const name = String(doc.name || '').trim();
                        if (!folder || !name) return;
                        const key = `${folder}::${name}`;
                        const existing = byKey.get(key);
                        const contentText = String(doc.content || '');
                        byKey.set(key, {
                            id: existing?.id ?? (docSeed + idx + 1),
                            folder,
                            name,
                            size: formatSize(contentText.length),
                            modified: formatDateTime(nowIso),
                            wordCount: countChars(contentText),
                            content: contentText,
                        });
                    });
                    return Array.from(byKey.values()).sort((a, b) => `${a.folder}::${a.name}`.localeCompare(`${b.folder}::${b.name}`));
                });

                const folderSeed = Date.now();
                setFusionFolders((prev) => {
                    const byKey = new Map();
                    prev.forEach((folder) => {
                        const nameKey = String(folder?.name || '').trim().toLowerCase();
                        if (!nameKey) return;
                        byKey.set(nameKey, folder);
                    });
                    docList.forEach((doc, idx) => {
                        const folderName = String(doc.folder || '').trim();
                        const key = folderName.toLowerCase();
                        if (!folderName || byKey.has(key)) return;
                        byKey.set(key, {
                            id: folderSeed + idx + 1,
                            name: folderName,
                            created_at: nowIso,
                        });
                    });
                    return Array.from(byKey.values()).sort((a, b) => String(a.name || '').localeCompare(String(b.name || '')));
                });
            }

            try {
                await authFetch(`${baseUrl}/api/ontology/model`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        name: `fusion-${Date.now()}`,
                        data: { summary, markdown }
                    })
                });
            } catch {
                // ignore
            }
        } catch (error) {
            showAppToast({ message: `数据融合失败: ${error.message}`, intent: Intent.DANGER, icon: "error" });
        } finally {
            clearInterval(progressInterval);
            setFusionLoading(false);
        }
    };

    // 计算文本差异
    const computeDiff = (oldText, newText) => {
        const oldLines = oldText.split('\n');
        const newLines = newText.split('\n');

        // 简单的 LCS (最长公共子序列) 差异算法
        const lcsMatrix = [];
        for (let i = 0; i <= oldLines.length; i++) {
            lcsMatrix[i] = [];
            for (let j = 0; j <= newLines.length; j++) {
                if (i === 0 || j === 0) {
                    lcsMatrix[i][j] = 0;
                } else if (oldLines[i - 1] === newLines[j - 1]) {
                    lcsMatrix[i][j] = lcsMatrix[i - 1][j - 1] + 1;
                } else {
                    lcsMatrix[i][j] = Math.max(lcsMatrix[i - 1][j], lcsMatrix[i][j - 1]);
                }
            }
        }

        // 回溯找出差异
        const diff = [];
        let i = oldLines.length;
        let j = newLines.length;

        while (i > 0 || j > 0) {
            if (i > 0 && j > 0 && oldLines[i - 1] === newLines[j - 1]) {
                diff.unshift({ type: 'same', oldLine: i, newLine: j, text: oldLines[i - 1] });
                i--;
                j--;
            } else if (j > 0 && (i === 0 || lcsMatrix[i][j - 1] >= lcsMatrix[i - 1][j])) {
                diff.unshift({ type: 'add', newLine: j, text: newLines[j - 1] });
                j--;
            } else {
                diff.unshift({ type: 'delete', oldLine: i, text: oldLines[i - 1] });
                i--;
            }
        }

        return diff;
    };

    // 渲染差异视图
    const renderDiffView = () => {
        if (optimizedDocs.length === 0) return null;
        const current = optimizedDocList.find((file) => file.id === aiDiffDocId) || optimizedDocList[0];
        if (!current) {
            return <div style={{ padding: '20px', color: 'var(--text-subtle)' }}>暂无可对比的文档</div>;
        }

        const key = `${current.folder}::${current.name}`;
        const oldContent = current.content || '';
        const hasOptimized = optimizedDocMap.has(key);
        const newContent = hasOptimized ? (optimizedDocMap.get(key) ?? '') : oldContent;
        const diff = computeDiff(oldContent, newContent);

        return (
            <div style={{ display: 'grid', gridTemplateColumns: '260px 1fr 1fr', flex: 1, overflow: 'hidden' }}>
                {/* 左侧：文件树 */}
                <div style={{ borderRight: '1px solid var(--border)', background: 'var(--surface-alt)', display: 'flex', flexDirection: 'column' }}>
                    <div style={{ padding: '12px', borderBottom: '1px solid var(--border)' }}>
                        <div className="search-field">
                            <Icon icon="search" size={14} className="search-field-icon" />
                            <input
                                className="bp5-input"
                                type="text"
                                placeholder="搜索文档..."
                                value={aiDiffQuery}
                                onChange={(e) => setAiDiffQuery(e.target.value)}
                            />
                        </div>
                    </div>
                    <div style={{ flex: 1, overflowY: 'auto', padding: '12px' }}>
                        {aiDiffFolderEntries.length === 0 ? (
                            <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>暂无文档</div>
                        ) : (
                            aiDiffFolderEntries.map(({ folder, files }) => (
                                <div key={folder} style={{ marginBottom: '12px' }}>
                                    <div style={{ display: 'flex', alignItems: 'center', gap: '6px', fontSize: '12px', color: 'var(--text-subtle)', marginBottom: '6px' }}>
                                        <Icon icon="folder-close" size={12} color="var(--text-subtle)" />
                                        <span>{folder}</span>
                                    </div>
                                    <div style={{ display: 'flex', flexDirection: 'column', gap: '4px' }}>
                                        {files.map((file) => (
                                            <div
                                                key={file.id}
                                                onClick={() => setAiDiffDocId(file.id)}
                                                style={{
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    gap: '8px',
                                                    padding: '6px 8px',
                                                    borderRadius: '6px',
                                                    cursor: 'pointer',
                                                    background: aiDiffDocId === file.id ? 'var(--accent)' : 'transparent',
                                                    border: aiDiffDocId === file.id ? '1px solid var(--accent-border)' : '1px solid transparent'
                                                }}
                                            >
                                                <span style={markdownIconStyle(12)} />
                                                <span style={{ fontSize: '12px', color: 'var(--text)' }}>{file.displayName}</span>
                                            </div>
                                        ))}
                                    </div>
                                </div>
                            ))
                        )}
                    </div>
                </div>

                {/* 中间：原始文档 */}
                <div style={{ display: 'flex', flexDirection: 'column', borderRight: '1px solid var(--border)' }}>
                    <div style={{
                        padding: '12px 16px',
                        backgroundColor: 'var(--surface-muted)',
                        borderBottom: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        gap: '10px'
                    }}>
                        <Icon icon="document" color="var(--text)" />
                        <span style={{ fontWeight: 600, color: 'var(--text)' }}>原始文档</span>
                        <Tag minimal intent={Intent.NONE} style={{ backgroundColor: 'var(--surface-alt)', color: 'var(--text-muted)' }}>Before</Tag>
                    </div>
                    <div style={{
                        flex: 1,
                        overflow: 'auto',
                        backgroundColor: 'var(--surface-muted)',
                        fontFamily: '"Consolas", "Monaco", monospace',
                        fontSize: '12px',
                        lineHeight: '1.7'
                    }}>
                        {diff.map((item, index) => {
                            if (item.type === 'add') return null;
                            return (
                                <div
                                    key={`old-${index}`}
                                    style={{
                                        padding: '2px 16px',
                                        backgroundColor: item.type === 'delete' ? 'var(--surface-muted)' : 'transparent',
                                        borderLeft: item.type === 'delete' ? '3px solid var(--text)' : '3px solid transparent',
                                        display: 'flex',
                                        minHeight: '22px'
                                    }}
                                >
                                    <span style={{
                                        width: '40px',
                                        color: 'var(--text-subtle)',
                                        userSelect: 'none',
                                        textAlign: 'right',
                                        paddingRight: '10px',
                                        flexShrink: 0
                                    }}>
                                        {item.oldLine || ''}
                                    </span>
                                    <span style={{
                                        color: item.type === 'delete' ? 'var(--text)' : 'var(--text)',
                                        whiteSpace: 'pre-wrap',
                                        wordBreak: 'break-word'
                                    }}>
                                        {item.type === 'delete' && <span style={{ color: 'var(--text)', marginRight: '5px' }}>?</span>}
                                        {item.text}
                                    </span>
                                </div>
                            );
                        })}
                    </div>
                </div>

                {/* 右侧：优化后文档 */}
                <div style={{ display: 'flex', flexDirection: 'column' }}>
                    <div style={{
                        padding: '12px 16px',
                        backgroundColor: 'var(--accent)',
                        borderBottom: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        gap: '10px'
                    }}>
                        <Icon icon="document" color="var(--text)" />
                        <span style={{ fontWeight: 600, color: 'var(--text)' }}>AI 优化后</span>
                        <Tag minimal intent={Intent.NONE} style={{ backgroundColor: 'var(--surface-alt)', color: 'var(--text-muted)' }}>After</Tag>
                        <Tag minimal intent={Intent.NONE} icon="lightbulb" style={{ backgroundColor: 'var(--surface-alt)', color: 'var(--text-muted)' }}>AI Generated</Tag>
                    </div>
                    <div style={{
                        flex: 1,
                        overflow: 'auto',
                        backgroundColor: 'var(--surface-muted)',
                        fontFamily: '"Consolas", "Monaco", monospace',
                        fontSize: '12px',
                        lineHeight: '1.7'
                    }}>
                        {diff.map((item, index) => {
                            if (item.type === 'delete') return null;
                            return (
                                <div
                                    key={`new-${index}`}
                                    style={{
                                        padding: '2px 16px',
                                        backgroundColor: item.type === 'add' ? 'var(--accent)' : 'transparent',
                                        borderLeft: item.type === 'add' ? '3px solid var(--text)' : '3px solid transparent',
                                        display: 'flex',
                                        minHeight: '22px'
                                    }}
                                >
                                    <span style={{
                                        width: '40px',
                                        color: 'var(--text-subtle)',
                                        userSelect: 'none',
                                        textAlign: 'right',
                                        paddingRight: '10px',
                                        flexShrink: 0
                                    }}>
                                        {item.newLine || ''}
                                    </span>
                                    <span style={{
                                        color: item.type === 'add' ? 'var(--text)' : 'var(--text)',
                                        whiteSpace: 'pre-wrap',
                                        wordBreak: 'break-word'
                                    }}>
                                        {item.type === 'add' && <span style={{ color: 'var(--text)', marginRight: '5px' }}>+</span>}
                                        {item.text}
                                    </span>
                                </div>
                            );
                        })}
                    </div>
                </div>
            </div>
        );
    };

    // Breadcrumbs Logic
    const getBreadcrumbs = () => {
        const landingTitle = isDataSelectionLanding ? "本体数据选择" : "数据导入";
        const base = [
            { text: "Home", onClick: () => navigate('/') },
            {
                text: landingTitle,
                onClick: view !== 'landing' ? handleReturnToLanding : undefined,
                className: view === 'landing' ? 'breadcrumb-current' : ''
            }
        ];

        if (view === 'structured') {
            base.push({ text: "结构化数据配置", className: 'breadcrumb-current' });
        } else if (view === 'unstructured') {
            base.push({ text: "非结构化数据配置", className: 'breadcrumb-current' });
        } else if (view === 'history-sql') {
            base.push({ text: "历史SQL数据配置", className: 'breadcrumb-current' });
        }
        return base;
    };

    // Handlers
    const handlePing = () => {
        const baseUrl = API_BASE_URL; setDbStatus('loading');
        fetch(`${baseUrl}/api/db/ping`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(buildDbPayload())
        })
            .then((resp) => {
                if (!resp.ok) throw new Error('ping failed');
                return resp.json();
            })
            .then(() => {
                setDbStatus('success');
                showAppToast({ message: "连接成功！", intent: Intent.SUCCESS, icon: "tick" });
            })
            .catch(() => {
                setDbStatus('error');
                showAppToast({ message: "连接失败！", intent: Intent.DANGER, icon: "error" });
            });
    };

    const loadDbTables = async () => {
        try {
            setStructuredTablesLoading(true);
            const baseUrl = API_BASE_URL; const resp = await authFetch(`${baseUrl}/api/db/tables`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(buildDbPayload())
            });
            if (!resp.ok) throw new Error('load tables failed');
            const data = await resp.json();
            const tables = data.tables || [];
            setAvailableTables(tables);
            setTablesSource('db');
            setServerTableConnectionId('');
            setDatabaseTables({});
            setSelectedTables(tables.slice(0, MAX_STRUCTURED_TABLE_SELECTION));
            setCurrentPreviewTable(tables[0] || '');
        } finally {
            setStructuredTablesLoading(false);
        }
    };

    const handleSaveDbConfig = async () => {
        try {
            const baseUrl = API_BASE_URL;
            if (baseUrl) {
                const resp = await authFetch(`${baseUrl}/api/db/connections`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(buildDbPayload())
                });
                if (resp.ok) {
                    const data = await resp.json();
                    setSelectedConnectionId(String(data.id || ''));
                    await fetchConnections();
                }
            }
            await loadDbTables();
            showAppToast({ message: "配置已保存并加载表结构", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "加载表结构失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const handleSelectConnection = async (id) => {
        setSelectedConnectionId(id);
        const found = dbConnections.find((c) => String(c.id) === String(id));
        if (!found) return;
        let mappedDbType = found.db_type;
        if (mappedDbType === 'postgres') mappedDbType = 'postgresql';
        setDbConfig({
            dbType: mappedDbType,
            host: found.host,
            port: found.port,
            username: found.username,
            password: found.password,
            database: found.database
        });
        setTablesSource('server');
        setDatabaseTables({});
        setPageIndex(0);
        setPreviewInfoExpanded(false);
        await loadServerTables();
    };

    const refreshFiles = async (options = {}) => {
        const includeContent = Boolean(options?.includeContent);
        const baseUrl = API_BASE_URL; try {
            const resp = await authFetch(`${baseUrl}/api/files`);
            if (!resp.ok) return;
            const data = await resp.json();
            const files = data.files || [];
            const enriched = await Promise.all(
                files.map(async (file) => {
                    const fileId = Number(file?.id);
                    if (!Number.isFinite(fileId)) return null;
                    const baseInfo = {
                        id: fileId,
                        name: file.name,
                        size: formatSize(file.size || 0),
                        modified: formatDateTime(file.updated_at || file.created_at),
                        wordCount: Number(file.word_count) || 0,
                        content: ''
                    };
                    if (!includeContent) {
                        return baseInfo;
                    }
                    try {
                        const r = await authFetch(`${baseUrl}/api/files/${fileId}`);
                        if (!r.ok) return baseInfo;
                        const contentData = await r.json();
                        const contentText = contentData.content || '';
                        return {
                            ...baseInfo,
                            content: contentText,
                            wordCount: countChars(contentText)
                        };
                    } catch {
                        return baseInfo;
                    }
                })
            );
            setMarkdownFiles(enriched.filter(Boolean));
            setPlanningFilesHydrated(true);
        } catch {
            // ignore
        }
    };

    const buildServerPreviewUrl = (tableName, connectionIdValue = '') => {
        const explicitConnectionNum = Number(connectionIdValue || 0);
        const tableMappedConnectionNum = resolveTableConnectionId(tableName);
        const fallbackConnectionNum = Number(serverTableConnectionId || 0);
        const connectionNum = explicitConnectionNum || tableMappedConnectionNum || fallbackConnectionNum;
        const connectionQuery = connectionNum > 0 ? `?connection_id=${connectionNum}` : '';
        return `${API_BASE_URL}/api/tables/${encodeURIComponent(tableName)}/preview${connectionQuery}`;
    };

    useEffect(() => {
        if (view === 'landing') {
            setFileQuery('');
            setPreviewQuery('');
            refreshFiles({ includeContent: false });
            return;
        }
        if (view === 'unstructured') {
            setFileQuery('');
            setPreviewQuery('');
            refreshFiles({ includeContent: true });
        }
    }, [view]);

    useEffect(() => {
        if (view !== 'structured') return;
        fetchConnections();
    }, [view]);

    useEffect(() => {
        if (view !== 'history-sql') return;
        fetchConnections();
        loadHistorySqlConfig();
    }, [view]);

    useEffect(() => {
        if (fusionDocs.length === 0) {
            setSelectedMdFileId(null);
            return;
        }
        const exists = selectedMdFileId && fusionDocs.some((file) => file.id === selectedMdFileId);
        if (!exists) {
            setSelectedMdFileId(fusionDocs[0].id);
        }
    }, [fusionDocs, selectedMdFileId]);

    useEffect(() => {
        if (fusionDocs.length === 0) {
            setAiTargetDocIds([]);
            return;
        }
        if (aiTargetDocIds.length === 0) {
            if (!aiDocPickerOpen) {
                setAiTargetDocIds(fusionDocs.map((doc) => doc.id));
            }
            return;
        }
        const existingIds = new Set(fusionDocs.map((doc) => doc.id));
        const next = aiTargetDocIds.filter((id) => existingIds.has(id));
        if (next.length !== aiTargetDocIds.length) {
            setAiTargetDocIds(next);
        }
    }, [fusionDocs, aiTargetDocIds, aiDocPickerOpen]);

    const closeAiDocPicker = () => {
        setAiDocPickerOpen(false);
        if (aiTargetDocIds.length === 0 && fusionDocs.length > 0) {
            setAiTargetDocIds(fusionDocs.map((doc) => doc.id));
        }
    };

    useEffect(() => {
        if (newFileFolder) return;
        if (fusionFolders.length > 0) {
            setNewFileFolder(fusionFolders[0].name);
            return;
        }
        const derived = Array.from(
            new Set(
                fusionDocs
                    .map((file) => file.folder)
                    .filter((name) => name && String(name).trim())
            )
        );
        if (derived.length > 0) {
            setNewFileFolder(derived[0]);
        }
    }, [fusionFolders, fusionDocs, newFileFolder]);

    useEffect(() => {
        const current = fusionDocs.find((file) => file.id === selectedMdFileId) || null;
        if (current && !mdEditMode) {
            setMdDraftContent(current.content || '');
        }
    }, [fusionDocs, selectedMdFileId, mdEditMode]);

    const handleFileUpload = async () => {
        if (!uploadFile) return;
        const baseUrl = API_BASE_URL; setUploading(true);
        try {
            const form = new FormData();
            form.append('file', uploadFile);
            const resp = await authFetch(`${baseUrl}/api/files/upload`, {
                method: 'POST',
                body: form
            });
            if (!resp.ok) {
                throw new Error('upload failed');
            }
            showAppToast({ message: "文件上传成功", intent: Intent.SUCCESS, icon: "tick" });
            setUploadFile(null);
            await refreshFiles({ includeContent: view === 'unstructured' });
        } catch (err) {
            showAppToast({ message: "文件上传失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setUploading(false);
        }
    };

    // 处理表选择变更
    const handleTableSelectionChange = useCallback((values) => {
        const normalizedValues = Array.isArray(values) ? values : [];
        const nextValues = normalizedValues.length > MAX_STRUCTURED_TABLE_SELECTION
            ? normalizedValues.slice(0, MAX_STRUCTURED_TABLE_SELECTION)
            : normalizedValues;

        if (normalizedValues.length > MAX_STRUCTURED_TABLE_SELECTION) {
            showAppToast({
                message: `最多只能选择 ${MAX_STRUCTURED_TABLE_SELECTION} 张数据库表`,
                intent: Intent.WARNING,
                icon: "warning-sign"
            });
        }

        setSelectedTables(nextValues);
        setPageIndex(0);
        // 如果当前预览的表被移除，切换到第一个可用表
        if (nextValues.length === 0) {
            setCurrentPreviewTable('');
            return;
        }
        if (!nextValues.includes(currentPreviewTable)) {
            setCurrentPreviewTable(nextValues[0]);
        }
    }, [currentPreviewTable]);

    const handleDeleteFile = async (file) => {
        if (!file?.id) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/files/${file.id}`, {
                method: 'DELETE'
            });
            if (!resp.ok) {
                throw new Error('delete failed');
            }
            setMarkdownFiles((prev) => prev.filter((item) => item.id !== file.id));
            showAppToast({ message: "文件已删除", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文件删除失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const handleStartEditMd = () => {
        if (!selectedMdFile) return;
        setMdDraftContent(selectedMdFile.content || '');
        setMdEditMode(true);
    };

    const handleCancelEditMd = () => {
        setMdEditMode(false);
        setMdDraftContent(selectedMdFile?.content || '');
    };

    const refreshFusionDocs = async () => {
        setFusionDocs((prev) => prev.map((file) => {
            const contentText = String(file?.content || '');
            return {
                ...file,
                size: formatSize(contentText.length),
                modified: String(file?.modified || formatDateTime(new Date().toISOString())),
                wordCount: countChars(contentText),
            };
        }));
    };

    const refreshFusionFolders = async () => {
        setFusionFolders((prev) => {
            const dedup = new Map();
            prev.forEach((folder) => {
                const name = String(folder?.name || '').trim();
                const key = name.toLowerCase();
                if (!name || dedup.has(key)) return;
                dedup.set(key, folder);
            });
            return Array.from(dedup.values());
        });
    };

    const handleSaveMdContent = async () => {
        if (!selectedMdFile) return;
        setMdSaving(true);
        try {
            const nowIso = new Date().toISOString();
            setFusionDocs((prev) => prev.map((file) => {
                if (file.id !== selectedMdFile.id) return file;
                const contentText = String(mdDraftContent || '');
                return {
                    ...file,
                    content: contentText,
                    size: formatSize(contentText.length),
                    modified: formatDateTime(nowIso),
                    wordCount: countChars(contentText),
                };
            }));
            setMdEditMode(false);
            showAppToast({ message: "文档已保存", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文档保存失败", intent: Intent.DANGER, icon: "error" });
        } finally {
            setMdSaving(false);
        }
    };

    const handleCreateFolder = async () => {
        const name = newFolderName.trim();
        if (!name) return;
        try {
            const exists = fusionFolders.some((folder) => String(folder?.name || '').trim().toLowerCase() === name.toLowerCase());
            if (exists) {
                showAppToast({ message: "文件夹已存在", intent: Intent.WARNING, icon: "warning-sign" });
                return;
            }
            const nowIso = new Date().toISOString();
            setFusionFolders((prev) => [
                ...prev,
                { id: Date.now(), name, created_at: nowIso },
            ]);
            setNewFolderName('');
            setFolderDialogOpen(false);
            showAppToast({ message: "文件夹已创建", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文件夹创建失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const handleDeleteFolder = async (folder) => {
        if (!folder) return;
        const confirmed = window.confirm(`确定删除文件夹「${folder.name}」及其下所有文件吗？`);
        if (!confirmed) return;
        try {
            const folderName = String(folder?.name || '').trim();
            setFusionFolders((prev) => prev.filter((item) => item.id !== folder.id));
            setFusionDocs((prev) => prev.filter((item) => String(item?.folder || '').trim() !== folderName));
            showAppToast({ message: "文件夹已删除", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文件夹删除失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const handleCreateDoc = async () => {
        const folder = newFileFolder.trim();
        const name = newFileName.trim();
        if (!folder || !name) return;
        try {
            const docName = name.endsWith('.md') ? name : `${name}.md`;
            const exists = fusionDocs.some(
                (doc) => String(doc?.folder || '').trim().toLowerCase() === folder.toLowerCase()
                    && String(doc?.name || '').trim().toLowerCase() === docName.toLowerCase()
            );
            if (exists) {
                showAppToast({ message: "文档已存在", intent: Intent.WARNING, icon: "warning-sign" });
                return;
            }
            const nowIso = new Date().toISOString();
            const contentText = String(newFileContent || '');
            setFusionDocs((prev) => [
                ...prev,
                {
                    id: Date.now(),
                    folder,
                    name: docName,
                    size: formatSize(contentText.length),
                    modified: formatDateTime(nowIso),
                    wordCount: countChars(contentText),
                    content: contentText,
                },
            ]);
            setFusionFolders((prev) => {
                const hasFolder = prev.some((item) => String(item?.name || '').trim().toLowerCase() === folder.toLowerCase());
                if (hasFolder) return prev;
                return [...prev, { id: Date.now() + 1, name: folder, created_at: nowIso }];
            });
            setHasLastFusion(true);
            setNewFileName('');
            setNewFileContent('');
            setFileDialogOpen(false);
            showAppToast({ message: "文档已创建", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文档创建失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const handleDeleteFusionDoc = async (file) => {
        if (!file?.id) return;
        const confirmed = window.confirm(`确定删除文档「${file.name}」吗？`);
        if (!confirmed) return;
        try {
            setFusionDocs((prev) => prev.filter((item) => item.id !== file.id));
            showAppToast({ message: "文档已删除", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "文档删除失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    const toggleAiTargetDoc = (id) => {
        setAiTargetDocIds((prev) => (prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id]));
    };

    const selectAllAiDocs = () => {
        setAiTargetDocIds(fusionDocs.map((doc) => doc.id));
    };

    const clearAiDocs = () => {
        setAiTargetDocIds([]);
    };

    const handleExportSelectedDoc = () => {
        if (!selectedMdFile) return;
        const content = selectedMdFile.content || '';
        const blob = new Blob([content], { type: 'text/markdown;charset=utf-8' });
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = getDisplayName(selectedMdFile.name || 'document.md');
        document.body.appendChild(link);
        link.click();
        link.remove();
        URL.revokeObjectURL(url);
    };

    const handleDeleteConnection = async (id) => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/db/connections/${id}`, {
                method: 'DELETE'
            });
            if (!resp.ok) {
                throw new Error('delete failed');
            }
            const deletedConnection = dbConnections.find((c) => String(c.id) === String(id)) || null;
            const nextConnections = dbConnections.filter((c) => String(c.id) !== String(id));
            setDbConnections(nextConnections);
            setConnectionTables((prev) => {
                const next = { ...prev };
                delete next[id];
                return next;
            });
            const normalizeDbType = (value) => (value === 'postgres' ? 'postgresql' : value);
            const deletingSelected = String(selectedConnectionId) === String(id);
            const deletingActiveDb = Boolean(
                deletedConnection &&
                tablesSource === 'db' &&
                normalizeDbType(deletedConnection.db_type) === normalizeDbType(dbConfig.dbType) &&
                String(deletedConnection.host || '') === String(dbConfig.host || '') &&
                String(deletedConnection.port || '') === String(dbConfig.port || '') &&
                String(deletedConnection.username || '') === String(dbConfig.username || '') &&
                String(deletedConnection.database || '') === String(dbConfig.database || '')
            );
            const shouldResetDbPreview = tablesSource === 'db' && (deletingSelected || deletingActiveDb || nextConnections.length === 0);
            const fallbackConnectionId = String(nextConnections?.[0]?.id || '');

            if (deletingSelected) {
                setSelectedConnectionId(fallbackConnectionId);
            }
            if (shouldResetDbPreview) {
                setAvailableTables([]);
                setSelectedTables([]);
                setCurrentPreviewTable('');
                setDatabaseTables({});
                setTablesSource('server');
                setPageIndex(0);
                setPreviewInfoExpanded(false);
                await loadServerTables();
            }
            showAppToast({ message: "已删除连接", intent: Intent.SUCCESS, icon: "tick" });
        } catch {
            showAppToast({ message: "删除失败", intent: Intent.DANGER, icon: "error" });
        }
    };

    useEffect(() => {
        if (!currentPreviewTable) return;
        if (databaseTables[currentPreviewTable]) return;
        let canceled = false;
        const fetchPreview = async () => {
            try {
                const baseUrl = API_BASE_URL;
                let resp;
                if (tablesSource === 'db') {
                    resp = await authFetch(`${baseUrl}/api/db/preview`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ ...buildDbPayload(), table_name: currentPreviewTable, limit: 50 })
                    });
                } else {
                    resp = await authFetch(buildServerPreviewUrl(currentPreviewTable));
                }
                if (!resp.ok) return;
                const data = await resp.json();
                if (canceled) return;
                setDatabaseTables((prev) => ({
                    ...prev,
                    [currentPreviewTable]: {
                        columns: data.columns || [],
                        data: data.data || []
                    }
                }));
            } catch {
                // ignore
            }
        };
        fetchPreview();
        return () => {
            canceled = true;
        };
    }, [currentPreviewTable, tablesSource, databaseTables, serverTableConnectionId]);

    // 获取当前表的数据
    const getCurrentTableData = () => {
        const table = databaseTables[currentPreviewTable] || { columns: [], data: [] };
        const start = pageIndex * pageSize;
        const end = start + pageSize;
        return {
            columns: table.columns || [],
            data: (table.data || []).slice(start, end),
            total: (table.data || []).length
        };
    };

    // 单元格渲染器
    const cellRenderer = (columnIndex) => (rowIndex) => {
        const tableData = getCurrentTableData();
        const rawValue = tableData.data[rowIndex]?.[columnIndex];
        let value = rawValue ?? '';

        // 处理对象类型的值（如多语言对象），优先使用中文值，其次英文值。
        if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
            value = value.zh_CN || value.en_US || JSON.stringify(value);
        }

        // 状态列特殊渲染
        if (tableData.columns[columnIndex] === '状态' ||
            tableData.columns[columnIndex] === '订单状态') {
            const statusColors = {
                'Active': 'var(--text)',
                'Inactive': 'var(--text-muted)',
                '在售': 'var(--text)',
                '缺货': 'var(--text)',
                '已完成': 'var(--text)',
                '已发货': 'var(--text)',
                '待发货': 'var(--text-muted)',
                '处理中': 'var(--text-muted)'
            };
            return (
                <Cell>
                    <span style={{ color: statusColors[value] || 'var(--text)', fontWeight: 500 }}>
                        {value}
                    </span>
                </Cell>
            );
        }

        return <Cell>{String(value)}</Cell>;
    };

    // 打开 Markdown 预览
    const handleOpenMdPreview = async (file) => {
        if (!file) return;
        setCurrentMdFile(file);
        setMdPreviewOpen(true);

        const hasContent = Boolean((file.content || '').trim());
        if (hasContent || !file.id) return;

        try {
            const resp = await authFetch(`${API_BASE_URL}/api/files/${file.id}`);
            if (!resp.ok) return;
            const data = await resp.json();
            const contentText = data.content || '';
            const nextWordCount = countChars(contentText);
            setMarkdownFiles((prev) =>
                prev.map((item) =>
                    item.id === file.id
                        ? { ...item, content: contentText, wordCount: nextWordCount }
                        : item
                )
            );
            setCurrentMdFile((prev) =>
                prev && prev.id === file.id
                    ? { ...prev, content: contentText, wordCount: nextWordCount }
                    : prev
            );
        } catch {
            // ignore
        }
    };

    const isAiDisabled = !aiSuggestion.trim() || aiOptimizing || aiTargetDocIds.length === 0;
    const isFusionDisabled = fusionLoading;
    const isPreviewLoading = selectedTables.length > 0 && currentPreviewTable && !databaseTables[currentPreviewTable];
    const filteredMarkdownFiles = markdownFiles.filter((file) =>
        file.name.toLowerCase().includes(fileQuery.trim().toLowerCase())
    );
    const planningTableQueryNormalized = planningTableQuery.trim().toLowerCase();
    const planningFileQueryNormalized = planningFileQuery.trim().toLowerCase();
    const filteredPlanningTables = availableTables.filter((table) =>
        String(table || '').toLowerCase().includes(planningTableQueryNormalized)
    );
    const filteredPlanningFiles = markdownFiles.filter((file) =>
        String(file?.name || '').toLowerCase().includes(planningFileQueryNormalized)
    );
    const selectedMdFile = fusionDocs.find((file) => file.id === selectedMdFileId) || null;
    const plannedSelectedFiles = markdownFiles.filter((file) =>
        effectivePlanningSelectedFileIdSet.has(Number(file?.id))
    );
    const selectedPlanningFileCount = effectivePlanningSelectedFileIds.length;
    const currentMdRenderedHtml = useMemo(
        () => renderMarkdownToHtml(currentMdFile?.content || ''),
        [currentMdFile?.content]
    );
    const currentTableData = useMemo(
        () => getCurrentTableData(),
        [databaseTables, currentPreviewTable, pageIndex, pageSize]
    );
    const totalPageCount = Math.max(1, Math.ceil((currentTableData.total || 0) / pageSize));
    const currentPageNumber = Math.min(pageIndex + 1, totalPageCount);
    const previewTableRowHeight = 35;
    const conceptNodeMap = useMemo(() => {
        const map = new Map();
        (conceptGraphDraft.nodes || []).forEach((node) => {
            map.set(node.id, node);
        });
        return map;
    }, [conceptGraphDraft.nodes]);
    const selectedConceptNode = useMemo(
        () => conceptGraphDraft.nodes.find((node) => node.id === selectedConceptNodeId) || null,
        [conceptGraphDraft.nodes, selectedConceptNodeId]
    );
    const selectedConceptEdge = useMemo(
        () => conceptGraphDraft.edges.find((edge) => edge.id === selectedConceptEdgeId) || null,
        [conceptGraphDraft.edges, selectedConceptEdgeId]
    );
    const conceptCanvasSize = useMemo(() => {
        const nodes = conceptGraphDraft.nodes || [];
        if (nodes.length === 0) {
            return { width: CONCEPT_CANVAS_BASE_WIDTH, height: CONCEPT_CANVAS_BASE_HEIGHT };
        }
        const maxX = Math.max(...nodes.map((node) => {
            const dims = getConceptNodeDimensions(node);
            return (Number(node?.x) || 0) + dims.width;
        }));
        const maxY = Math.max(...nodes.map((node) => {
            const dims = getConceptNodeDimensions(node);
            return (Number(node?.y) || 0) + dims.height;
        }));
        return {
            width: Math.max(CONCEPT_CANVAS_BASE_WIDTH, maxX + 170),
            height: Math.max(CONCEPT_CANVAS_BASE_HEIGHT, maxY + 190)
        };
    }, [conceptGraphDraft.nodes]);
    const conceptRenderedEdges = useMemo(() => {
        const edges = conceptGraphDraft.edges || [];
        return edges
            .map((edge) => {
                const source = conceptNodeMap.get(edge.source);
                const target = conceptNodeMap.get(edge.target);
                if (!source || !target) return null;
                const sourceDims = getConceptNodeDimensions(source);
                const targetDims = getConceptNodeDimensions(target);

                const sourceCenterX = (Number(source.x) || 0) + sourceDims.width / 2;
                const sourceCenterY = (Number(source.y) || 0) + sourceDims.height / 2;
                const targetCenterX = (Number(target.x) || 0) + targetDims.width / 2;
                const targetCenterY = (Number(target.y) || 0) + targetDims.height / 2;

                const dx = targetCenterX - sourceCenterX;
                const dy = targetCenterY - sourceCenterY;
                const horizontal = Math.abs(dx) >= Math.abs(dy);

                const x1 = sourceCenterX + (horizontal ? Math.sign(dx || 1) * sourceDims.width / 2 : 0);
                const y1 = sourceCenterY + (horizontal ? 0 : Math.sign(dy || 1) * sourceDims.height / 2);
                const x2 = targetCenterX - (horizontal ? Math.sign(dx || 1) * targetDims.width / 2 : 0);
                const y2 = targetCenterY - (horizontal ? 0 : Math.sign(dy || 1) * targetDims.height / 2);

                const sameLayer = Math.abs(dy) < 42;
                const curve = sameLayer
                    ? Math.min(170, Math.max(72, Math.abs(dx) * 0.28))
                    : Math.min(220, Math.max(66, Math.abs(dy) * 0.4));
                const curveDirection = sameLayer ? (dy >= 0 ? 1 : -1) : (dy >= 0 ? 1 : -1);

                const c1x = x1;
                const c1y = y1 + (curve * curveDirection);
                const c2x = x2;
                const c2y = y2 - (curve * curveDirection);
                const path = `M ${x1} ${y1} C ${c1x} ${c1y}, ${c2x} ${c2y}, ${x2} ${y2}`;
                const midX = getBezierPoint(x1, c1x, c2x, x2, 0.5);
                const midY = getBezierPoint(y1, c1y, c2y, y2, 0.5);
                const palette = getConceptEdgePalette(edge, source, target);
                return { edge, source, target, x1, y1, x2, y2, c1x, c1y, c2x, c2y, path, midX, midY, palette };
            })
            .filter(Boolean);
    }, [conceptGraphDraft.edges, conceptNodeMap]);

    const mdFolderEntries = useMemo(() => {
        const map = new Map();
        const query = previewQuery.trim().toLowerCase();
        const seenFolders = new Set();
        const seenFiles = new Set();

        fusionFolders.forEach((folder) => {
            if (!folder?.name) return;
            if (seenFolders.has(folder.name)) return;
            seenFolders.add(folder.name);
            if (!map.has(folder.name)) {
                map.set(folder.name, []);
            }
        });

        fusionDocs.forEach((file) => {
            const displayName = getDisplayName(file.name);
            if (query && !displayName.toLowerCase().includes(query)) return;
            const folder = file.folder || resolveFolderName(file.name);
            const key = `${folder}::${displayName}`.toLowerCase();
            if (seenFiles.has(key)) return;
            seenFiles.add(key);
            const entry = { ...file, displayName };
            if (!map.has(folder)) map.set(folder, []);
            map.get(folder).push(entry);
        });
        return Array.from(map.entries()).map(([folder, files]) => ({
            folder,
            files: files.sort((a, b) => a.displayName.localeCompare(b.displayName, 'zh'))
        }));
    }, [fusionDocs, fusionFolders, previewQuery]);

    const availableFolderOptions = useMemo(() => {
        if (fusionFolders.length > 0) return fusionFolders;
        const names = Array.from(
            new Set(
                fusionDocs
                    .map((file) => file.folder)
                    .filter((name) => name && String(name).trim())
            )
        );
        return names.map((name, idx) => ({ id: `derived-${idx}-${name}`, name }));
    }, [fusionFolders, fusionDocs]);

    const renderOrderedRelations = (entityOrder, relationsByEntity) => {
        const tags = [];
        const keys = Array.isArray(entityOrder) ? [...entityOrder] : [];
        Object.keys(relationsByEntity || {}).forEach((key) => {
            if (!keys.includes(key)) keys.push(key);
        });
        keys.forEach((entity) => {
            const items = relationsByEntity?.[entity] || [];
            items.forEach((text) => {
                tags.push(
                    <Tag key={`${entity}-${text}`} minimal style={getEntityTagStyle(entity)}>
                        {text}
                    </Tag>
                );
            });
        });
        if (tags.length === 0) {
            return <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>暂无关系</div>;
        }
        return <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px' }}>{tags}</div>;
    };

    const unstructuredRelationGroups = useMemo(() => {
        const groups = { 新增: [], 修改: [], 删除: [], 其他: [] };
        unstructuredRelations.forEach((rel) => {
            const { kind, text } = splitRelationChange(rel);
            if (!text) return;
            if (!groups[kind]) groups[kind] = [];
            groups[kind].push(text);
        });
        return groups;
    }, [unstructuredRelations]);

    const fusionEntityOrder = fusionEntities;
    const fusionRelationsByEntity = useMemo(
        () => buildRelationsByEntity(fusionRelations),
        [fusionRelations]
    );

    const fusionEntityCount = fusionEntityOrder.length;
    const fusionRelationCount = Object.values(fusionRelationsByEntity).reduce((sum, items) => sum + items.length, 0);
    const fusionDocCount = markdownFiles.length;

    const optimizedDocMap = useMemo(() => {
        const map = new Map();
        optimizedDocs.forEach((doc) => {
            const key = `${doc.folder}::${doc.name}`;
            map.set(key, doc.content ?? null);
        });
        return map;
    }, [optimizedDocs]);

    const optimizedDocKeys = useMemo(() => {
        return new Set(optimizedDocs.map((doc) => `${doc.folder}::${doc.name}`));
    }, [optimizedDocs]);

    const optimizedDocList = useMemo(() => {
        if (optimizedDocKeys.size === 0) return [];
        return fusionDocs.filter((doc) => optimizedDocKeys.has(`${doc.folder}::${doc.name}`));
    }, [fusionDocs, optimizedDocKeys]);

    const aiDiffFolderEntries = useMemo(() => {
        const map = new Map();
        const query = aiDiffQuery.trim().toLowerCase();
        optimizedDocList.forEach((file) => {
            const displayName = getDisplayName(file.name);
            if (query && !displayName.toLowerCase().includes(query)) return;
            const folder = file.folder || resolveFolderName(file.name);
            if (!map.has(folder)) map.set(folder, []);
            map.get(folder).push({ ...file, displayName });
        });
        return Array.from(map.entries()).map(([folder, files]) => ({
            folder,
            files: files.sort((a, b) => a.displayName.localeCompare(b.displayName, 'zh'))
        }));
    }, [optimizedDocList, aiDiffQuery]);

    useEffect(() => {
        if (!aiDiffDialogOpen) return;
        if (aiDiffFolderEntries.length === 0) return;
        if (aiDiffDocId && optimizedDocList.some((doc) => doc.id === aiDiffDocId)) return;
        const firstFile = aiDiffFolderEntries[0]?.files?.[0];
        if (!firstFile) return;
        setAiDiffDocId(firstFile.id);
    }, [aiDiffDialogOpen, aiDiffFolderEntries, aiDiffDocId, optimizedDocList]);

    const aiPickerEntries = useMemo(() => {
        const map = new Map();
        const query = aiDocPickerQuery.trim().toLowerCase();
        fusionDocs.forEach((file) => {
            const displayName = getDisplayName(file.name);
            if (query && !displayName.toLowerCase().includes(query)) return;
            const folder = file.folder || resolveFolderName(file.name);
            if (!map.has(folder)) map.set(folder, []);
            map.get(folder).push({ ...file, displayName });
        });
        return Array.from(map.entries()).map(([folder, files]) => ({
            folder,
            files: files.sort((a, b) => a.displayName.localeCompare(b.displayName, 'zh'))
        }));
    }, [fusionDocs, aiDocPickerQuery]);

    // Sub-components
    const LandingView = () => (
        <div
            className="animate-fade-in"
            style={{ height: '100%', display: 'flex', flexDirection: 'column', minHeight: 0 }}
        >
            {isDataImportLanding && (
                <>
                    {/* Top Action Bar */}
                    <div style={{ display: 'flex', gap: '15px', marginBottom: '25px', flexWrap: 'wrap' }}>
                        <div
                            onClick={() => setView('structured')}
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                gap: '12px',
                                padding: '12px 20px',
                                backgroundColor: 'var(--surface)',
                                border: '1px solid var(--border)',
                                borderRadius: '8px',
                                cursor: 'pointer',
                                transition: 'all 0.2s ease',
                                boxShadow: '0 1px 2px rgba(0, 0, 0, 0.04)'
                            }}
                            onMouseEnter={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface-muted)';
                                e.currentTarget.style.transform = 'translateY(-2px)';
                                e.currentTarget.style.boxShadow = '0 2px 6px rgba(0, 0, 0, 0.06)';
                            }}
                            onMouseLeave={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface)';
                                e.currentTarget.style.transform = 'translateY(0)';
                                e.currentTarget.style.boxShadow = '0 1px 2px rgba(0, 0, 0, 0.04)';
                            }}
                        >
                            <div style={{
                                width: '36px',
                                height: '36px',
                                borderRadius: '8px',
                                backgroundColor: 'transparent',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center'
                            }}>
                                <span style={structuredIconStyle(18)} />
                            </div>
                            <div>
                                <div style={{ color: 'var(--text)', fontWeight: 600, fontSize: '14px' }}>结构化数据配置</div>
                                <div style={{ color: 'var(--text-muted)', fontSize: '12px' }}>配置数据库连接</div>
                            </div>
                            <Icon icon="chevron-right" color="var(--text-subtle)" style={{ marginLeft: '8px' }} />
                        </div>

                        <div
                            onClick={() => setView('unstructured')}
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                gap: '12px',
                                padding: '12px 20px',
                                backgroundColor: 'var(--surface)',
                                border: '1px solid var(--border)',
                                borderRadius: '8px',
                                cursor: 'pointer',
                                transition: 'all 0.2s ease',
                                boxShadow: '0 1px 2px rgba(0, 0, 0, 0.04)'
                            }}
                            onMouseEnter={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface-muted)';
                                e.currentTarget.style.transform = 'translateY(-2px)';
                                e.currentTarget.style.boxShadow = '0 2px 6px rgba(0, 0, 0, 0.06)';
                            }}
                            onMouseLeave={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface)';
                                e.currentTarget.style.transform = 'translateY(0)';
                                e.currentTarget.style.boxShadow = '0 1px 2px rgba(0, 0, 0, 0.04)';
                            }}
                        >
                            <div style={{
                                width: '36px',
                                height: '36px',
                                borderRadius: '8px',
                                backgroundColor: 'transparent',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center'
                            }}>
                                <span style={markdownIconStyle(18)} />
                            </div>
                            <div>
                                <div style={{ color: 'var(--text)', fontWeight: 600, fontSize: '14px' }}>非结构化数据配置</div>
                                <div style={{ color: 'var(--text-muted)', fontSize: '12px' }}>上传文档文件</div>
                            </div>
                            <Icon icon="chevron-right" color="var(--text-subtle)" style={{ marginLeft: '8px' }} />
                        </div>

                        <div
                            onClick={() => setView('history-sql')}
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                gap: '12px',
                                padding: '12px 20px',
                                backgroundColor: 'var(--surface)',
                                border: '1px solid var(--border)',
                                borderRadius: '8px',
                                cursor: 'pointer',
                                transition: 'all 0.2s ease',
                                boxShadow: '0 1px 2px rgba(0, 0, 0, 0.04)'
                            }}
                            onMouseEnter={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface-muted)';
                                e.currentTarget.style.transform = 'translateY(-2px)';
                                e.currentTarget.style.boxShadow = '0 2px 6px rgba(0, 0, 0, 0.06)';
                            }}
                            onMouseLeave={(e) => {
                                e.currentTarget.style.backgroundColor = 'var(--surface)';
                                e.currentTarget.style.transform = 'translateY(0)';
                                e.currentTarget.style.boxShadow = '0 1px 2px rgba(0, 0, 0, 0.04)';
                            }}
                        >
                            <div style={{
                                width: '36px',
                                height: '36px',
                                borderRadius: '8px',
                                backgroundColor: 'transparent',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center',
                                lineHeight: 0
                            }}>
                                <div style={{
                                    width: '18px',
                                    height: '18px',
                                    display: 'flex',
                                    alignItems: 'center',
                                    justifyContent: 'center'
                                }}>
                                    <Icon icon="history" size={16} color="var(--accent-strong)" style={{ margin: 0, padding: 0 }} />
                                </div>
                            </div>
                            <div>
                                <div style={{ color: 'var(--text)', fontWeight: 600, fontSize: '14px' }}>历史SQL数据配置</div>
                                <div style={{ color: 'var(--text-muted)', fontSize: '12px' }}>指定历史SQL所在数据库表</div>
                            </div>
                            <Icon icon="chevron-right" color="var(--text-subtle)" style={{ marginLeft: '8px' }} />
                        </div>
                    </div>

                    {/* Two Column Layout */}
                    <div style={{ display: 'flex', gap: '20px', flex: 1, minHeight: 0, alignItems: 'stretch', marginBottom: '20px' }}>
                        {/* 左侧：结构化数据区域 */}
                        <Card
                            elevation={Elevation.ONE}
                            style={{
                                flex: 1,
                                display: 'flex',
                                flexDirection: 'column',
                                minWidth: 0,
                                minHeight: 0,
                                padding: '20px',
                                border: '1px solid var(--border)',
                                borderRadius: '8px'
                            }}
                        >
                            <div style={{ display: 'flex', alignItems: 'center', marginBottom: '15px' }}>
                                <span style={{ ...structuredIconStyle(20), marginRight: '10px' }} />
                                <h4 className="bp5-heading" style={{ margin: 0, color: 'var(--text)' }}>结构化数据</h4>
                            </div>

                            {/* 元数据选择 */}
                            <div style={{ marginBottom: '20px' }}>
                                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '8px' }}>
                                    <span style={{ fontWeight: 500, color: 'var(--text-muted)', fontSize: '13px' }}>
                                        <Icon icon="th" size={12} style={{ marginRight: '6px' }} />
                                        数据库表
                                    </span>
                                    <div style={{ display: 'flex', gap: '6px', alignItems: 'center' }}>
                                        <Button
                                            small
                                            minimal
                                            icon={<span style={clearAllIconStyle(12)} />}
                                            text="清空"
                                            onClick={() => handleTableSelectionChange([])}
                                            disabled={selectedTables.length === 0 || structuredTablesLoading}
                                        />
                                    </div>
                                </div>
                                {structuredTablesLoading ? (
                                    <div
                                        style={{
                                            border: '1px dashed var(--border)',
                                            borderRadius: '8px',
                                            minHeight: '64px',
                                            display: 'flex',
                                            alignItems: 'center',
                                            justifyContent: 'center',
                                            gap: '10px',
                                            color: 'var(--text-subtle)',
                                            background: 'rgba(148, 163, 184, 0.06)'
                                        }}
                                    >
                                        <Spinner size={18} />
                                        <span>正在加载结构化数据表...</span>
                                    </div>
                                ) : (
                                    <StructuredTableMultiSelect
                                        availableTables={availableTables}
                                        selectedTables={selectedTables}
                                        onSelectionChange={handleTableSelectionChange}
                                    />
                                )}
                            </div>

                            <div style={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
                                {/* 表切换按钮 */}
                                <div style={{ marginBottom: '15px' }}>
                                    <div style={{ marginBottom: '8px', fontWeight: 500, color: 'var(--text-muted)', fontSize: '13px' }}>
                                        <Icon icon="eye-open" size={12} style={{ marginRight: '6px' }} />
                                        数据预览 - 选择表
                                    </div>
                                    <ButtonGroup
                                        minimal
                                        style={{
                                            display: 'flex',
                                            flexWrap: 'wrap',
                                            gap: '6px',
                                            overflow: 'visible',
                                            paddingBottom: '2px'
                                        }}
                                    >
                                        {structuredTablesLoading ? (
                                            <div
                                                style={{
                                                    width: '100%',
                                                    minHeight: '40px',
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    gap: '8px',
                                                    color: 'var(--text-subtle)'
                                                }}
                                            >
                                                <Spinner size={16} />
                                                <span>正在准备可预览数据表...</span>
                                            </div>
                                        ) : (() => {
                                            const VISIBLE_LIMIT = 20;
                                            const total = selectedTables.length;
                                            const hiddenCount = total - VISIBLE_LIMIT;
                                            const shouldTruncate = !previewInfoExpanded && hiddenCount > 0;
                                            const displayTables = shouldTruncate ? selectedTables.slice(0, VISIBLE_LIMIT) : selectedTables;

                                            return (
                                                <>
                                                    {displayTables.map(table => (
                                                        <Button
                                                            key={table}
                                                            text={table}
                                                            active={currentPreviewTable === table}
                                                            intent={currentPreviewTable === table ? Intent.PRIMARY : Intent.NONE}
                                                            onClick={() => {
                                                                setCurrentPreviewTable(table);
                                                                setPageIndex(0);
                                                            }}
                                                            small
                                                            style={{
                                                                borderRadius: '15px',
                                                                marginRight: '0',
                                                                marginBottom: '0'
                                                            }}
                                                        />
                                                    ))}
                                                    {shouldTruncate && (
                                                        <Button
                                                            minimal
                                                            small
                                                            className="details-toggle-btn"
                                                            text={`+${hiddenCount} 更多`}
                                                            onClick={() => setPreviewInfoExpanded(true)}
                                                            style={{ borderRadius: '15px', color: 'var(--primary)' }}
                                                        />
                                                    )}
                                                    {previewInfoExpanded && total > VISIBLE_LIMIT && (
                                                        <Button
                                                            minimal
                                                            small
                                                            className="details-toggle-btn"
                                                            text="收起"
                                                            onClick={() => setPreviewInfoExpanded(false)}
                                                            style={{ borderRadius: '15px', color: 'var(--primary)' }}
                                                        />
                                                    )}
                                                </>
                                            );
                                        })()}
                                    </ButtonGroup>
                                </div>

                                {/* 数据预览表格 - 使用 Blueprint Table */}
                                <div style={{
                                    border: '1px solid var(--border)',
                                    borderRadius: '6px',
                                    overflow: 'hidden',
                                    height: '100%',
                                    minHeight: 0,
                                    width: '100%',
                                    maxWidth: '100%',
                                    flex: '1 1 auto'
                                }}>
                                    {isPreviewLoading ? (
                                        <div style={{
                                            display: 'flex',
                                            flexDirection: 'column',
                                            alignItems: 'center',
                                            justifyContent: 'center',
                                            height: '100%',
                                            color: 'var(--text-subtle)'
                                        }}>
                                            <Icon icon="refresh" size={40} style={{ marginBottom: '10px', animation: 'spin 1s linear infinite' }} />
                                            <span>正在加载数据预览...</span>
                                        </div>
                                    ) : selectedTables.length > 0 && databaseTables[currentPreviewTable] ? (
                                        <div style={{ width: '100%', height: '100%', maxWidth: '100%', overflow: 'hidden' }}>
                                            <Table2
                                                numRows={currentTableData.data.length}
                                                defaultRowHeight={previewTableRowHeight}
                                                enableRowHeader={true}
                                                enableColumnResizing={true}
                                                cellRendererDependencies={[currentPreviewTable, pageIndex, pageSize]}
                                                style={{ height: '100%', width: '100%', maxWidth: '100%' }}
                                                enableGhostCells={false}
                                            >
                                                {currentTableData.columns.map((colName, index) => (
                                                    <Column
                                                        key={colName}
                                                        name={colName}
                                                        cellRenderer={cellRenderer(index)}
                                                    />
                                                ))}
                                            </Table2>
                                        </div>
                                    ) : structuredTablesLoading ? (
                                        <div style={{
                                            display: 'flex',
                                            flexDirection: 'column',
                                            alignItems: 'center',
                                            justifyContent: 'center',
                                            height: '100%',
                                            color: 'var(--text-subtle)'
                                        }}>
                                            <Spinner size={28} style={{ marginBottom: '10px' }} />
                                            <span>正在加载结构化数据...</span>
                                        </div>
                                    ) : (
                                        <div style={{
                                            display: 'flex',
                                            flexDirection: 'column',
                                            alignItems: 'center',
                                            justifyContent: 'center',
                                            height: '100%',
                                            color: 'var(--text-subtle)'
                                        }}>
                                            <Icon icon="th-disconnect" size={40} style={{ marginBottom: '10px' }} />
                                            <span>请选择要预览的数据库表</span>
                                        </div>
                                    )}
                                </div>

                                <div
                                    style={{
                                        marginTop: '8px',
                                        minHeight: '74px',
                                        display: 'flex',
                                        flexDirection: 'column',
                                        justifyContent: 'space-between'
                                    }}
                                >
                                    <div style={{ minHeight: '32px' }}>
                                        {selectedTables.length > 0 && databaseTables[currentPreviewTable] && (
                                            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                                                <span style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>
                                                    共 {currentTableData.total} 行
                                                </span>
                                                <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
                                                    <Button
                                                        small
                                                        outlined
                                                        intent={Intent.PRIMARY}
                                                        icon="chevron-left"
                                                        disabled={currentPageNumber <= 1}
                                                        style={{ minWidth: '30px', borderRadius: '7px' }}
                                                        onClick={() => setPageIndex((p) => Math.max(0, p - 1))}
                                                    />
                                                    <span style={{ fontSize: '12px', color: 'var(--text-muted)' }}>
                                                        第 {currentPageNumber} 页 / 共 {totalPageCount} 页
                                                    </span>
                                                    <Button
                                                        small
                                                        outlined
                                                        intent={Intent.PRIMARY}
                                                        icon="chevron-right"
                                                        disabled={currentPageNumber >= totalPageCount}
                                                        style={{ minWidth: '30px', borderRadius: '7px' }}
                                                        onClick={() => setPageIndex((p) => Math.min(totalPageCount - 1, p + 1))}
                                                    />
                                                    <Tag minimal intent={Intent.NONE}>
                                                        {pageSize} / 页
                                                    </Tag>
                                                </div>
                                            </div>
                                        )}
                                    </div>

                                    <div style={{ display: 'flex', justifyContent: 'flex-end' }}>
                                        <Tag minimal intent={Intent.NONE}>
                                            <Icon icon="info-sign" size={12} style={{ marginRight: '5px' }} />
                                            共 {selectedTables.length} 张表 | 当前预览: {currentPreviewTable}
                                        </Tag>
                                    </div>
                                </div>
                            </div>
                        </Card>

                        {/* 右侧：非结构化数据区域 */}
                        <Card
                            elevation={Elevation.ONE}
                            style={{
                                flex: 1,
                                display: 'flex',
                                flexDirection: 'column',
                                minWidth: 0,
                                minHeight: 0,
                                padding: '20px',
                                border: '1px solid var(--border)',
                                borderRadius: '8px'
                            }}
                        >
                            <div style={{ display: 'flex', alignItems: 'center', marginBottom: '15px' }}>
                                <span style={{ ...markdownIconStyle(20), marginRight: '10px' }} />
                                <h4 className="bp5-heading" style={{ margin: 0, color: 'var(--text)' }}>非结构化数据</h4>
                            </div>

                            <div style={{ marginBottom: '15px' }}>
                                <span style={{ fontWeight: 500, color: 'var(--text-muted)', fontSize: '13px' }}>
                                    <Icon icon="manual" size={12} style={{ marginRight: '6px' }} />
                                    Markdown 文件列表
                                </span>
                                <div className="search-field" style={{ marginTop: '8px' }}>
                                    <Icon icon="search" size={14} className="search-field-icon" />
                                    <input
                                        className="bp5-input"
                                        type="text"
                                        placeholder="搜索 .md 文件..."
                                        value={fileQuery}
                                        onChange={(e) => setFileQuery(e.target.value)}
                                    />
                                </div>
                            </div>

                            <div style={{ marginTop: '10px', display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>

                                {/* Markdown 文件列表 */}
                                <div style={{
                                    minHeight: 0,
                                    flex: '1 1 auto',
                                    overflowY: 'auto',
                                    border: '1px solid var(--border)',
                                    borderRadius: '6px'
                                }}>
                                    {filteredMarkdownFiles.length > 0 ? (
                                        filteredMarkdownFiles.map((file, index) => (
                                            <div
                                                key={file.id || file.name}
                                                style={{
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    padding: '12px 15px',
                                                    borderBottom: index < filteredMarkdownFiles.length - 1 ? '1px solid var(--border)' : 'none',
                                                    transition: 'background-color 0.2s',
                                                    cursor: 'pointer',
                                                    backgroundColor: index % 2 === 0 ? 'var(--surface-muted)' : 'var(--surface)'
                                                }}
                                                onMouseEnter={(e) => e.currentTarget.style.backgroundColor = 'var(--accent)'}
                                                onMouseLeave={(e) => e.currentTarget.style.backgroundColor = index % 2 === 0 ? 'var(--surface-muted)' : 'var(--surface)'}
                                            >
                                                <div style={{
                                                    width: '36px',
                                                    height: '36px',
                                                    borderRadius: '8px',
                                                    backgroundColor: 'transparent',
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    justifyContent: 'center',
                                                    marginRight: '12px'
                                                }}>
                                                    <span style={markdownIconStyle(18)} />
                                                </div>
                                                <div style={{ flex: 1 }}>
                                                    <div style={{
                                                        fontWeight: 500,
                                                        color: 'var(--text)',
                                                        marginBottom: '2px',
                                                        fontSize: '14px'
                                                    }}>
                                                        {file.name}
                                                    </div>
                                                    <div
                                                        className="file-meta"
                                                        style={{
                                                            fontSize: '12px',
                                                            color: 'var(--text-subtle)',
                                                            display: 'flex',
                                                            gap: '15px'
                                                        }}
                                                    >
                                                        <span className="file-meta-item"><Icon icon="document" size={12} className="file-meta-icon" />{file.size}</span>
                                                        <span className="file-meta-item"><Icon icon="time" size={12} className="file-meta-icon" />{file.modified}</span>
                                                        <span className="file-meta-item"><Icon icon="properties" size={12} className="file-meta-icon" />字数 {file.wordCount || 0}</span>
                                                    </div>
                                                </div>
                                                <Button
                                                    minimal
                                                    small
                                                    icon="eye-open"
                                                    intent={Intent.PRIMARY}
                                                    onClick={(e) => {
                                                        e.stopPropagation();
                                                        handleOpenMdPreview(file);
                                                    }}
                                                />
                                            </div>
                                        ))
                                    ) : (
                                        <div style={{
                                            display: 'flex',
                                            alignItems: 'center',
                                            justifyContent: 'center',
                                            height: '100%',
                                            minHeight: '120px',
                                            color: 'var(--text-subtle)'
                                        }}>
                                            未找到匹配的文件
                                        </div>
                                    )}
                                </div>

                                <div
                                    style={{
                                        marginTop: '8px',
                                        minHeight: '74px',
                                        display: 'flex',
                                        flexDirection: 'column',
                                        justifyContent: 'space-between'
                                    }}
                                >
                                    <div style={{ minHeight: '32px' }} />

                                    <div style={{ display: 'flex', justifyContent: 'flex-end' }}>
                                        <Tag minimal intent={Intent.NONE}>
                                            <Icon icon="document" size={12} style={{ marginRight: '5px' }} />
                                            共 {markdownFiles.length} 个文件
                                            {fileQuery.trim() ? `，匹配 ${filteredMarkdownFiles.length}` : ''}
                                        </Tag>
                                    </div>
                                </div>
                            </div>
                        </Card>
                    </div>
                </>
            )}

            {/* 数据融合结果卡片 */}
            {isDataSelectionLanding && (
                <Card
                    elevation={Elevation.ONE}
                    style={{
                        marginTop: 0,
                        padding: '10px',
                        flex: 1,
                        minHeight: 0,
                        display: 'flex',
                        flexDirection: 'column',
                        overflow: 'hidden',
                        border: '1px solid var(--border)',
                        borderRadius: '10px',
                        background: 'var(--surface)'
                    }}
                >
                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '14px' }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '10px' }}>
                            <div style={{
                                width: '34px',
                                height: '34px',
                                borderRadius: '8px',
                                background: 'var(--accent)',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center'
                            }}>
                                <img
                                    src={dataFusionIcon}
                                    alt="数据选择规划"
                                    style={{ width: '18px', height: '18px', filter: FUSION_ICON_FILTER }}
                                />
                            </div>
                            <div>
                                <h4 className="bp5-heading" style={{ margin: 0, color: 'var(--text)' }}>数据选择规划</h4>
                                <div style={{ fontSize: '12px', color: 'var(--text-subtle)', marginTop: '2px' }}>
                                    基于胜任力问题逐步优化候选数据库表和 .md 文档
                                </div>
                            </div>
                        </div>
                        <Button
                            outlined
                            intent={Intent.PRIMARY}
                            icon="automatic-updates"
                            onClick={() => sendPlanningMessage('请结合当前胜任力问题给出下一步推荐，并优化表与文档选择。')}
                            disabled={planningSending}
                        >
                            一键获取建议
                        </Button>
                    </div>

                    <div style={{ display: 'grid', gridTemplateColumns: 'minmax(0, 1fr) minmax(0, 1fr)', gap: '20px', flex: 1, minHeight: 0 }}>
                        <div style={{
                            border: '1px solid var(--border)',
                            borderRadius: '10px',
                            background: 'linear-gradient(180deg, var(--surface) 0%, var(--surface-muted) 100%)',
                            padding: '12px',
                            display: 'flex',
                            flexDirection: 'column',
                            minHeight: 0,
                            height: '100%',
                            overflow: 'hidden'
                        }}>
                            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '8px' }}>
                                <div style={{ display: 'inline-flex', alignItems: 'center', gap: '8px', color: 'var(--text)' }}>
                                    <Icon icon="chat" size={14} />
                                    <span style={{ fontWeight: 600 }}>AI 优化</span>
                                </div>
                                <div style={{ display: 'inline-flex', alignItems: 'center', gap: '8px' }}>
                                    <Tag minimal intent={Intent.NONE}>当前对话 {planningMessages.length} 条</Tag>
                                    <Button
                                        small
                                        outlined
                                        intent={Intent.PRIMARY}
                                        icon="clean"
                                        disabled={planningSending || planningMessages.length === 0}
                                        onClick={openClearPlanningChatConfirm}
                                    >
                                        清空对话
                                    </Button>
                                </div>
                            </div>

                            <div style={{
                                flex: 1,
                                minHeight: 0,
                                maxHeight: '100%',
                                overflowY: 'auto',
                                display: 'flex',
                                flexDirection: 'column',
                                gap: '8px',
                                paddingRight: '2px',
                                paddingBottom: '12px'
                            }} ref={planningChatScrollRef}>
                                {planningMessages.length === 0 && !planningSending ? (
                                    <div style={{ fontSize: '13px', color: 'var(--text-subtle)' }}>
                                        暂无对话，建议先发送“请推荐与当前胜任力问题相关的数据”。
                                    </div>
                                ) : (
                                    <>
                                        {planningMessages.map((msg) => (
                                            <div
                                                key={msg.id}
                                                style={{
                                                    alignSelf: msg.role === 'user' ? 'flex-end' : 'flex-start',
                                                    maxWidth: '92%',
                                                    border: '1px solid var(--border)',
                                                    borderRadius: '10px',
                                                    padding: '8px 10px',
                                                    background: msg.role === 'user' ? 'var(--accent)' : 'var(--surface)'
                                                }}
                                            >
                                                <div style={{ fontSize: '11px', color: 'var(--text-subtle)', marginBottom: '3px' }}>
                                                    {msg.role === 'user' ? '你' : 'AI 助手'}
                                                </div>
                                                <div style={{ fontSize: '13px', color: 'var(--text)', lineHeight: '1.7', whiteSpace: 'pre-wrap' }}>
                                                    {msg.content}
                                                </div>
                                            </div>
                                        ))}
                                        {planningSending && (
                                            planningStreamingAssistantMessage ? (
                                                <div
                                                    style={{
                                                        alignSelf: 'flex-start',
                                                        maxWidth: '92%',
                                                        border: '1px solid var(--border)',
                                                        borderRadius: '10px',
                                                        padding: '8px 10px',
                                                        background: 'var(--surface)'
                                                    }}
                                                >
                                                    <div style={{ fontSize: '11px', color: 'var(--text-subtle)', marginBottom: '3px' }}>
                                                        AI 助手
                                                    </div>
                                                    <div style={{ fontSize: '13px', color: 'var(--text)', lineHeight: '1.7', whiteSpace: 'pre-wrap' }}>
                                                        {planningStreamingAssistantMessage}
                                                    </div>
                                                </div>
                                            ) : (
                                                <div
                                                    style={{
                                                        alignSelf: 'flex-start',
                                                        maxWidth: '92%',
                                                        border: '1px solid var(--border)',
                                                        borderRadius: '10px',
                                                        padding: '8px 10px',
                                                        background: 'var(--surface)'
                                                    }}
                                                >
                                                    <div style={{ fontSize: '11px', color: 'var(--text-subtle)', marginBottom: '3px' }}>
                                                        AI 助手
                                                    </div>
                                                    <div className="typing-dots" aria-label="LLM 正在输入">
                                                        <span />
                                                        <span />
                                                        <span />
                                                    </div>
                                                </div>
                                            )
                                        )}
                                    </>
                                )}
                            </div>

                            <div style={{ marginTop: '10px', display: 'grid', gridTemplateColumns: 'minmax(0, 1fr) 136px', gap: '10px', alignItems: 'stretch' }}>
                                <TextArea
                                    inputRef={planningInputRef}
                                    fill
                                    growVertically={false}
                                    rows={1}
                                    style={{
                                        height: `${planningInputHeight}px`,
                                        minHeight: `${PLANNING_INPUT_MIN_HEIGHT}px`,
                                        maxHeight: `${PLANNING_INPUT_MAX_HEIGHT}px`,
                                        lineHeight: '1.5',
                                        borderRadius: '8px',
                                        resize: 'none',
                                        overflowY: planningInputHeight >= PLANNING_INPUT_MAX_HEIGHT ? 'auto' : 'hidden',
                                        fontSize: '13px',
                                        padding: '10px 12px'
                                    }}
                                    value={planningInput}
                                    placeholder="描述你的意见，例如：加入 Orders 表，移除风险评估文档..."
                                    onChange={(e) => setPlanningInput(e.target.value)}
                                    onKeyDown={(e) => {
                                        if (e.key === 'Enter' && !e.shiftKey) {
                                            e.preventDefault();
                                            sendPlanningMessage();
                                        }
                                    }}
                                />
                                <Button
                                    intent={Intent.PRIMARY}
                                    icon="send-message"
                                    disabled={!planningInput.trim() || planningSending}
                                    style={{
                                        height: `${planningInputHeight}px`,
                                        minWidth: '136px',
                                        borderRadius: '8px',
                                        display: 'inline-flex',
                                        alignItems: 'center',
                                        justifyContent: 'center',
                                        fontWeight: 600,
                                        fontSize: '14px'
                                    }}
                                    onClick={() => sendPlanningMessage()}
                                >
                                    发送
                                </Button>
                            </div>
                        </div>

                        <div style={{
                            border: '1px solid var(--border)',
                            borderRadius: '10px',
                            background: 'linear-gradient(180deg, var(--surface) 0%, var(--surface-muted) 100%)',
                            padding: '12px',
                            display: 'flex',
                            flexDirection: 'column',
                            minHeight: 0,
                            height: '100%',
                            overflow: 'hidden'
                        }}>
                            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '8px' }}>
                                <div style={{ display: 'inline-flex', alignItems: 'center', gap: '8px', color: 'var(--text)' }}>
                                    <Icon icon="th" size={14} />
                                    <span style={{ fontWeight: 600 }}>数据编辑</span>
                                </div>
                                <div style={{ display: 'inline-flex', alignItems: 'center', gap: '6px' }}>
                                    <Tag minimal intent={Intent.NONE}>
                                        已选择 {planningState.selectedTables.length} 表 / {selectedPlanningFileCount} 文档
                                    </Tag>
                                    <Tag minimal intent={historySqlStats.configured ? Intent.PRIMARY : Intent.NONE}>
                                        涉及历史SQL {historySqlStats.matched_query_count || 0} 条
                                    </Tag>
                                </div>
                            </div>

                            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '12px', flex: 1, minHeight: 0 }}>
                                <div style={{
                                    border: '1px solid var(--border)',
                                    borderRadius: '8px',
                                    padding: '10px',
                                    display: 'flex',
                                    flexDirection: 'column',
                                    minHeight: 0,
                                    background: 'var(--surface)'
                                }}>
                                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', marginBottom: '8px', flexWrap: 'wrap' }}>
                                        <div style={{ display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' }}>
                                            <span style={{ fontSize: '12px', color: 'var(--text-subtle)', whiteSpace: 'nowrap' }}>可选数据库表</span>
                                            <Tag minimal intent={Intent.NONE}>共 {availableTables.length} 个</Tag>
                                            {structuredTablesLoading && <Tag minimal intent={Intent.PRIMARY}>加载中</Tag>}
                                        </div>
                                        <div style={{ display: 'inline-flex', alignItems: 'center', gap: '4px', flexWrap: 'wrap' }}>
                                            <Button
                                                small
                                                minimal
                                                icon="endorsed"
                                                onClick={selectAllPlanningTables}
                                                disabled={filteredPlanningTables.length === 0 || structuredTablesLoading}
                                            >
                                                全选
                                            </Button>
                                            <Button
                                                small
                                                minimal
                                                icon="clean"
                                                onClick={clearPlanningTables}
                                                disabled={planningState.selectedTables.length === 0}
                                            >
                                                清空
                                            </Button>
                                        </div>
                                    </div>
                                    <InputGroup
                                        leftIcon="search"
                                        placeholder="搜索数据库表..."
                                        value={planningTableQuery}
                                        onChange={(e) => setPlanningTableQuery(e.target.value)}
                                        disabled={structuredTablesLoading}
                                    />
                                    <div style={{ marginTop: '8px', display: 'flex', flexDirection: 'column', gap: '6px', overflowY: 'auto', minHeight: 0, paddingRight: '2px', paddingLeft: '2px', paddingTop: '2px', paddingBottom: '4px' }}>
                                        {structuredTablesLoading ? (
                                            <div
                                                style={{
                                                    minHeight: '120px',
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    justifyContent: 'center',
                                                    gap: '8px',
                                                    fontSize: '12px',
                                                    color: 'var(--text-subtle)'
                                                }}
                                            >
                                                <Spinner size={16} />
                                                <span>正在加载可选数据库表...</span>
                                            </div>
                                        ) : filteredPlanningTables.length === 0 ? (
                                            <div style={{ fontSize: '12px', color: 'var(--text-subtle)', padding: '8px 0' }}>未找到匹配的数据表</div>
                                        ) : filteredPlanningTables.map((table) => (
                                            <label
                                                key={table}
                                                style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '12px', color: 'var(--text)', paddingLeft: '1px', cursor: 'pointer', userSelect: 'none' }}
                                                onDoubleClick={(e) => { e.preventDefault(); openColumnEditor(table); }}
                                                title="双击编辑列"
                                            >
                                                <input
                                                    type="checkbox"
                                                    checked={planningState.selectedTables.includes(table)}
                                                    onChange={() => togglePlanningTable(table)}
                                                    style={{
                                                        width: '14px',
                                                        height: '14px',
                                                        margin: 0,
                                                        flexShrink: 0,
                                                        boxSizing: 'border-box',
                                                        accentColor: 'var(--accent-strong)'
                                                    }}
                                                />
                                                <span style={{ flex: 1 }}>{table}</span>
                                                {tableColumnOverrides[table] && (
                                                    <Tag
                                                        minimal
                                                        intent={Intent.WARNING}
                                                        style={{ fontSize: '10px', padding: '1px 5px', lineHeight: '14px' }}
                                                    >
                                                        已修改
                                                    </Tag>
                                                )}
                                            </label>
                                        ))}
                                    </div>
                                </div>

                                <div style={{
                                    border: '1px solid var(--border)',
                                    borderRadius: '8px',
                                    padding: '10px',
                                    display: 'flex',
                                    flexDirection: 'column',
                                    minHeight: 0,
                                    background: 'var(--surface)'
                                }}>
                                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: '8px', marginBottom: '8px', flexWrap: 'wrap' }}>
                                        <div style={{ display: 'inline-flex', alignItems: 'center', gap: '6px', flexWrap: 'wrap' }}>
                                            <span style={{ fontSize: '12px', color: 'var(--text-subtle)', whiteSpace: 'nowrap' }}>可选 .md 文档</span>
                                            <Tag minimal intent={Intent.NONE}>共 {markdownFiles.length} 个</Tag>
                                        </div>
                                        <div style={{ display: 'inline-flex', alignItems: 'center', gap: '4px', flexWrap: 'wrap' }}>
                                            <Button
                                                small
                                                minimal
                                                icon="endorsed"
                                                onClick={selectAllPlanningFiles}
                                                disabled={filteredPlanningFiles.length === 0}
                                            >
                                                全选
                                            </Button>
                                            <Button
                                                small
                                                minimal
                                                icon="clean"
                                                onClick={clearPlanningFiles}
                                                disabled={selectedPlanningFileCount === 0}
                                            >
                                                清空
                                            </Button>
                                        </div>
                                    </div>
                                    <InputGroup
                                        leftIcon="search"
                                        placeholder="搜索 .md 文档..."
                                        value={planningFileQuery}
                                        onChange={(e) => setPlanningFileQuery(e.target.value)}
                                    />
                                    <div style={{ marginTop: '8px', display: 'flex', flexDirection: 'column', gap: '6px', overflowY: 'auto', minHeight: 0, paddingRight: '2px', paddingLeft: '2px', paddingTop: '2px', paddingBottom: '4px' }}>
                                        {filteredPlanningFiles.length === 0 ? (
                                            <div style={{ fontSize: '12px', color: 'var(--text-subtle)', padding: '8px 0' }}>未找到匹配的文档</div>
                                        ) : filteredPlanningFiles.map((file) => (
                                            <label key={file.id} style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '12px', color: 'var(--text)', paddingLeft: '1px' }}>
                                                <input
                                                    type="checkbox"
                                                    checked={effectivePlanningSelectedFileIdSet.has(Number(file?.id))}
                                                    onChange={() => togglePlanningFile(file.id)}
                                                    style={{
                                                        width: '14px',
                                                        height: '14px',
                                                        margin: 0,
                                                        flexShrink: 0,
                                                        boxSizing: 'border-box',
                                                        accentColor: 'var(--accent-strong)'
                                                    }}
                                                />
                                                <span>{file.name}</span>
                                            </label>
                                        ))}
                                    </div>
                                </div>
                            </div>

                            <div style={{ marginTop: '10px', display: 'grid', gap: '8px' }}>
                                <div style={{ display: 'flex', alignItems: 'flex-start', gap: '6px' }}>
                                    <span style={{ fontSize: '12px', color: 'var(--text-subtle)', whiteSpace: 'nowrap', paddingTop: '2px' }}>当前已选表：</span>
                                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px', maxHeight: '80px', overflowY: 'auto' }}>
                                        {planningState.selectedTables.length === 0 ? (
                                            <Tag minimal intent={Intent.NONE}>暂无</Tag>
                                        ) : (
                                            <>
                                                {planningState.selectedTables.slice(0, 30).map((table) => (
                                                    <Tag key={table} minimal intent={Intent.PRIMARY}>{table}</Tag>
                                                ))}
                                                {planningState.selectedTables.length > 30 && (
                                                    <Tag minimal intent={Intent.NONE}>+ {planningState.selectedTables.length - 30} 更多</Tag>
                                                )}
                                            </>
                                        )}
                                    </div>
                                </div>
                                <div style={{ display: 'flex', alignItems: 'flex-start', gap: '6px' }}>
                                    <span style={{ fontSize: '12px', color: 'var(--text-subtle)', whiteSpace: 'nowrap', paddingTop: '2px' }}>当前已选文档：</span>
                                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px', maxHeight: '80px', overflowY: 'auto' }}>
                                        {plannedSelectedFiles.length === 0 ? (
                                            <Tag minimal intent={Intent.NONE}>暂无</Tag>
                                        ) : (
                                            <>
                                                {plannedSelectedFiles.slice(0, 30).map((file) => (
                                                    <Tag key={file.id} minimal intent={Intent.NONE}>{file.name}</Tag>
                                                ))}
                                                {plannedSelectedFiles.length > 30 && (
                                                    <Tag minimal intent={Intent.NONE}>+ {plannedSelectedFiles.length - 30} 更多</Tag>
                                                )}
                                            </>
                                        )}
                                    </div>
                                </div>
                            </div>

                            <div style={{ display: 'flex', justifyContent: 'flex-end', marginTop: '12px' }}>
                                <Button
                                    intent={Intent.PRIMARY}
                                    icon="play"
                                    loading={generatingConceptGraph}
                                    disabled={(planningState.selectedTables.length === 0 && selectedPlanningFileCount === 0) || generatingConceptGraph}
                                    onClick={handleOpenExecuteOntologyModeling}
                                >
                                    执行本体建模
                                </Button>
                            </div>
                        </div>
                    </div>
                </Card>
            )}
        </div>
    );

    const HistorySqlView = () => (
        <div className="animate-fade-in">
            <div style={{ display: 'flex', alignItems: 'center', gap: '12px', marginBottom: '20px' }}>
                <Button minimal icon="arrow-left" onClick={handleReturnToLanding}>
                    返回
                </Button>
                <h3 className="bp5-heading" style={{ margin: 0 }}>历史SQL数据配置</h3>
            </div>

            <div style={{ display: 'grid', gridTemplateColumns: '1.15fr 1fr', gap: '16px' }}>
                <Card elevation={Elevation.ONE} style={{ border: '1px solid var(--border)', borderRadius: '10px' }}>
                    <div style={{ fontSize: '13px', color: 'var(--text-subtle)', marginBottom: '12px', lineHeight: '1.6' }}>
                        配置历史SQL语句所在的数据库连接与数据表，用于“执行本体建模”时增强实体关系抽取。
                    </div>

                    <FormGroup label="数据库连接">
                        <div className="bp5-select bp5-fill">
                            <select
                                value={historySqlForm.connectionId}
                                onChange={async (e) => {
                                    const nextConnectionId = e.target.value;
                                    setHistorySqlForm((prev) => ({
                                        ...prev,
                                        connectionId: nextConnectionId,
                                        tableName: '',
                                        sqlColumn: ''
                                    }));
                                    if (nextConnectionId) {
                                        await loadHistorySqlTables(nextConnectionId);
                                    } else {
                                        setHistorySqlTables([]);
                                    }
                                }}
                            >
                                <option value="">请选择数据库连接</option>
                                {dbConnections.map((conn) => (
                                    <option key={conn.id} value={conn.id}>
                                        {conn.db_type}@{conn.host}:{conn.port}/{conn.database}
                                    </option>
                                ))}
                            </select>
                        </div>
                    </FormGroup>

                    <FormGroup label="历史SQL数据表">
                        <div className="bp5-select bp5-fill">
                            <select
                                value={historySqlForm.tableName}
                                disabled={!historySqlForm.connectionId || historySqlLoading}
                                onChange={(e) => setHistorySqlForm((prev) => ({ ...prev, tableName: e.target.value }))}
                            >
                                <option value="">
                                    {historySqlForm.connectionId ? (historySqlLoading ? '正在读取数据表...' : '请选择数据表') : '请先选择数据库连接'}
                                </option>
                                {historySqlTables.map((table) => (
                                    <option key={table} value={table}>
                                        {table}
                                    </option>
                                ))}
                            </select>
                        </div>
                    </FormGroup>

                    <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '12px' }}>
                        <Tag minimal intent={Intent.NONE}>
                            SQL语句字段：{historySqlForm.sqlColumn || historySqlConfig.sql_column || '自动识别'}
                        </Tag>
                        <Tag minimal intent={historySqlConfig.configured ? Intent.SUCCESS : Intent.NONE}>
                            {historySqlConfig.configured ? '已配置' : '未配置'}
                        </Tag>
                    </div>

                    <div style={{ display: 'flex', gap: '10px', alignItems: 'center' }}>
                        <Button
                            intent={Intent.PRIMARY}
                            icon="floppy-disk"
                            loading={historySqlSaving}
                            onClick={handleSaveHistorySqlConfig}
                        >
                            保存配置
                        </Button>
                        <Button
                            outlined
                            icon="refresh"
                            onClick={async () => {
                                await loadHistorySqlConfig();
                                await refreshHistorySqlStats(planningState.selectedTables);
                            }}
                        >
                            刷新状态
                        </Button>
                    </div>
                </Card>

                <Card elevation={Elevation.ONE} style={{ border: '1px solid var(--border)', borderRadius: '10px' }}>
                    <div style={{ fontWeight: 600, marginBottom: '10px', color: 'var(--text)' }}>当前配置状态</div>
                    <div style={{ display: 'grid', gap: '8px', fontSize: '13px', color: 'var(--text-muted)' }}>
                        <div>连接ID：{historySqlConfig.connection_id || '未配置'}</div>
                        <div>数据表：{historySqlConfig.table_name || '未配置'}</div>
                        <div>SQL字段：{historySqlConfig.sql_column || '未识别'}</div>
                        <div>更新时间：{historySqlConfig.updated_at ? formatDateTime(historySqlConfig.updated_at) : '未配置'}</div>
                        <div style={{ display: 'inline-flex', gap: '8px', alignItems: 'center', marginTop: '6px' }}>
                            <Tag minimal intent={historySqlConfig.table_exists ? Intent.SUCCESS : Intent.WARNING}>
                                {historySqlConfig.table_exists ? '数据表可用' : '数据表不可用'}
                            </Tag>
                            <Tag minimal intent={historySqlConfig.sql_column_exists ? Intent.SUCCESS : Intent.WARNING}>
                                {historySqlConfig.sql_column_exists ? 'SQL字段可用' : 'SQL字段不可用'}
                            </Tag>
                        </div>
                        {historySqlConfig.error ? (
                            <div style={{ color: 'var(--danger)' }}>提示：{historySqlConfig.error}</div>
                        ) : null}
                    </div>
                    <Divider style={{ margin: '12px 0' }} />
                    <div style={{ display: 'grid', gap: '8px', fontSize: '13px' }}>
                        <div style={{ color: 'var(--text)' }}>关联统计（基于当前“数据选择规划”已选表）</div>
                        <div style={{ color: 'var(--text-muted)' }}>
                            匹配历史SQL语句：{historySqlStats.matched_query_count || 0} 条
                        </div>
                        <div style={{ color: 'var(--text-muted)' }}>
                            历史SQL总语句：{historySqlStats.total_query_count || 0} 条
                        </div>
                    </div>
                </Card>
            </div>
        </div>
    );

    const StructuredView = () => (
        <div className="animate-fade-in">
            <div style={{ display: 'flex', alignItems: 'center', gap: '12px', marginBottom: '20px' }}>
                <Button minimal icon="arrow-left" onClick={handleReturnToLanding}>
                    返回
                </Button>
                <h3 className="bp5-heading" style={{ margin: 0 }}>数据库连接配置</h3>
            </div>

            <div className="db-config-grid">
                <div className="db-config-left">
                    <FormGroup label="最近连接" labelFor="recent-conn">
                        <div className="bp5-select bp5-fill">
                            <select
                                id="recent-conn"
                                value={selectedConnectionId}
                                onChange={(e) => handleSelectConnection(e.target.value)}
                            >
                                <option value="">选择历史连接</option>
                                {dbConnections.map((c) => (
                                    <option key={c.id} value={c.id}>
                                        {c.db_type}@{c.host}:{c.port}/{c.database}
                                    </option>
                                ))}
                            </select>
                        </div>
                    </FormGroup>

                    <FormGroup label="Database Type" labelFor="db-type">
                        <div className="bp5-select bp5-fill">
                            <select
                                id="db-type"
                                value={dbConfig.dbType}
                                onChange={(e) => setDbConfig({ ...dbConfig, dbType: e.target.value })}
                            >
                                <option value="mysql">MySQL</option>
                                <option value="postgresql">PostgreSQL</option>
                                <option value="sqlite">SQLite</option>
                            </select>
                        </div>
                    </FormGroup>

                    <FormGroup label="Host" labelFor="host-input">
                        <InputGroup
                            id="host-input"
                            placeholder="localhost"
                            leftIcon="ip-address"
                            value={dbConfig.host}
                            onChange={(e) => setDbConfig({ ...dbConfig, host: e.target.value })}
                        />
                    </FormGroup>

                    <FormGroup label="Port" labelFor="port-input">
                        <InputGroup
                            id="port-input"
                            placeholder="3306"
                            leftIcon="numerical"
                            value={dbConfig.port}
                            onChange={(e) => setDbConfig({ ...dbConfig, port: e.target.value })}
                        />
                    </FormGroup>

                    <FormGroup label="Database" labelFor="db-name-input">
                        <InputGroup
                            id="db-name-input"
                            placeholder="database name"
                            leftIcon="database"
                            value={dbConfig.database}
                            onChange={(e) => setDbConfig({ ...dbConfig, database: e.target.value })}
                        />
                    </FormGroup>

                    <FormGroup label="Username" labelFor="user-input">
                        <InputGroup
                            id="user-input"
                            placeholder="root"
                            leftIcon="user"
                            value={dbConfig.username}
                            onChange={(e) => setDbConfig({ ...dbConfig, username: e.target.value })}
                        />
                    </FormGroup>

                    <FormGroup label="Password" labelFor="pass-input">
                        <InputGroup
                            id="pass-input"
                            placeholder="Enter password..."
                            leftIcon="key"
                            type="password"
                            value={dbConfig.password}
                            onChange={(e) => setDbConfig({ ...dbConfig, password: e.target.value })}
                        />
                    </FormGroup>

                    <Divider style={{ margin: '20px 0' }} />

                    <div style={{ display: 'flex', gap: '10px', alignItems: 'center' }}>
                        <Button
                            text="测试连接 (Ping)"
                            icon="exchange"
                            loading={dbStatus === 'loading'}
                            onClick={handlePing}
                        />
                        <Button text="保存配置" intent="primary" icon="floppy-disk" onClick={handleSaveDbConfig} />
                        {dbStatus === 'success' && (
                            <span style={{ color: 'var(--text)', display: 'flex', alignItems: 'center' }}>
                                <Icon icon="tick-circle" style={{ marginRight: '5px' }} /> 连接正常
                            </span>
                        )}
                    </div>
                </div>

                <div className="db-conn-panel-wrap">
                    <Card elevation={Elevation.ONE} className="db-conn-panel">
                        <div className="db-conn-header">
                            <div className="db-conn-title">
                                <Icon icon="database" size={16} color="var(--accent-strong)" />
                                <span>已有数据库连接</span>
                            </div>
                            <Tag minimal intent={Intent.NONE} className="db-conn-count">
                                {dbConnections.length} 个连接
                            </Tag>
                        </div>

                        {dbConnections.length === 0 ? (
                            <div className="db-conn-empty">暂无连接</div>
                        ) : (
                            <div className="db-conn-list">
                                {dbConnections.map((conn) => {
                                    const state = connectionTables[conn.id] || {};
                                    return (
                                        <div key={conn.id} className="db-conn-card">
                                            <div className="db-conn-top">
                                                <div className="db-conn-main">
                                                    <div className="db-conn-name">
                                                        <Icon icon="database" size={12} color="var(--text-subtle)" />
                                                        <span>{conn.database || '未命名数据库'}</span>
                                                    </div>
                                                    <div className="db-conn-sub">
                                                        {conn.db_type} · {conn.host}:{conn.port}
                                                    </div>
                                                    <div className="db-conn-meta">
                                                        <Icon icon="time" size={12} className="file-meta-icon" />
                                                        <span>{formatDateTime(conn.updated_at || conn.created_at)}</span>
                                                    </div>
                                                </div>
                                                <Button
                                                    minimal
                                                    icon="trash"
                                                    intent={Intent.DANGER}
                                                    className="db-conn-delete"
                                                    onClick={() => handleDeleteConnection(conn.id)}
                                                />
                                            </div>
                                            <div className="db-conn-tags">
                                                {state.error && <Tag minimal intent={Intent.DANGER}>{state.error}</Tag>}
                                                {!state.loading && !state.error && (state.tables || []).length === 0 && (
                                                    <Tag minimal intent={Intent.NONE}>无表</Tag>
                                                )}
                                                {!state.loading && !state.error && (state.tables || []).map((t) => (
                                                    <Tag key={t} minimal intent={Intent.PRIMARY}>{t}</Tag>
                                                ))}
                                            </div>
                                        </div>
                                    );
                                })}
                            </div>
                        )}
                    </Card>
                </div>
            </div>
        </div>
    );

    const UnstructuredView = () => (
        <div className="animate-fade-in">
            <div style={{ display: 'flex', alignItems: 'center', gap: '12px', marginBottom: '20px' }}>
                <Button minimal icon="arrow-left" onClick={handleReturnToLanding}>
                    返回
                </Button>
                <h3 className="bp5-heading" style={{ margin: 0 }}>非结构化数据配置</h3>
            </div>

            <div className="unstructured-grid">
                <Card elevation={Elevation.ONE} className="unstructured-panel">
                    <div className="unstructured-upload-box">
                        <Icon icon="document" size={40} color="var(--text-muted)" style={{ marginBottom: '12px' }} />
                        <h4 className="bp5-heading" style={{ marginBottom: '6px' }}>上传 Markdown 文件</h4>
                        <p className="bp5-text-muted" style={{ marginBottom: '16px' }}>
                            支持格式：.md, .txt
                        </p>
                        <div style={{ maxWidth: '320px', margin: '0 auto' }}>
                            <FileInput
                                text={uploadFile ? uploadFile.name : "Choose file..."}
                                hasSelection={!!uploadFile}
                                fill
                                disabled={uploading}
                                onInputChange={(e) => setUploadFile(e.target.files?.[0] || null)}
                            />
                        </div>
                    </div>

                    <div className="unstructured-actions">
                        <Button
                            intent="primary"
                            icon="upload"
                            text="开始导入"
                            loading={uploading}
                            disabled={!uploadFile || uploading}
                            onClick={handleFileUpload}
                        />
                    </div>
                </Card>

                <Card elevation={Elevation.ONE} className="unstructured-panel">
                    <div className="unstructured-list-header">
                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                            <span style={markdownIconStyle(18)} />
                            <h4 className="bp5-heading" style={{ margin: 0, fontSize: '16px' }}>Markdown 文件列表</h4>
                        </div>
                        <Tag minimal intent={Intent.NONE}>
                            共 {markdownFiles.length} 个文件
                        </Tag>
                    </div>

                    <div className="search-field" style={{ marginBottom: '12px' }}>
                        <Icon icon="search" size={14} className="search-field-icon" />
                        <input
                            className="bp5-input"
                            type="text"
                            placeholder="搜索 .md 文件..."
                            value={fileQuery}
                            onChange={(e) => setFileQuery(e.target.value)}
                        />
                    </div>

                    <div className="md-list">
                        {filteredMarkdownFiles.length > 0 ? (
                            filteredMarkdownFiles.map((file, index) => (
                                <div
                                    key={file.id || file.name}
                                    className="md-list-item"
                                    style={{
                                        borderBottom: index < filteredMarkdownFiles.length - 1 ? '1px solid var(--border)' : 'none',
                                        backgroundColor: index % 2 === 0 ? 'var(--surface-muted)' : 'var(--surface)'
                                    }}
                                    onClick={() => handleOpenMdPreview(file)}
                                    onMouseEnter={(e) => e.currentTarget.style.backgroundColor = 'var(--accent)'}
                                    onMouseLeave={(e) => e.currentTarget.style.backgroundColor = index % 2 === 0 ? 'var(--surface-muted)' : 'var(--surface)'}
                                >
                                    <div className="md-list-icon">
                                        <span style={markdownIconStyle(18)} />
                                    </div>
                                    <div className="md-list-content">
                                        <div className="md-list-title">{file.name}</div>
                                        <div className="file-meta md-list-meta">
                                            <span className="file-meta-item"><Icon icon="document" size={12} className="file-meta-icon" />{file.size}</span>
                                            <span className="file-meta-item"><Icon icon="time" size={12} className="file-meta-icon" />{file.modified}</span>
                                            <span className="file-meta-item"><Icon icon="properties" size={12} className="file-meta-icon" />字数 {file.wordCount || 0}</span>
                                        </div>
                                    </div>
                                    <div className="md-list-actions">
                                        <Button
                                            minimal
                                            small
                                            icon="eye-open"
                                            intent={Intent.PRIMARY}
                                            onClick={(e) => {
                                                e.stopPropagation();
                                                handleOpenMdPreview(file);
                                            }}
                                        />
                                        <Button
                                            minimal
                                            small
                                            icon="trash"
                                            intent={Intent.DANGER}
                                            onClick={(e) => {
                                                e.stopPropagation();
                                                handleDeleteFile(file);
                                            }}
                                        />
                                    </div>
                                </div>
                            ))
                        ) : (
                            <div className="md-list-empty">未找到匹配的文件</div>
                        )}
                    </div>

                    <div className="md-list-footer">
                        <Tag minimal intent={Intent.NONE}>
                            共 {markdownFiles.length} 个文件
                            {fileQuery.trim() ? `，匹配 ${filteredMarkdownFiles.length}` : ''}
                        </Tag>
                    </div>
                </Card>
            </div>
        </div>
    );

    return (
        <div className="page-container">
            {/* AI优化全屏加载效果 */}
            {aiOptimizing && (
                <div style={{
                    position: 'fixed',
                    top: 0,
                    left: 0,
                    right: 0,
                    bottom: 0,
                    backgroundColor: 'rgba(0, 0, 0, 0.75)',
                    display: 'flex',
                    flexDirection: 'column',
                    alignItems: 'center',
                    justifyContent: 'center',
                    zIndex: 9999
                }}>
                    <div style={{
                        backgroundColor: 'var(--surface)',
                        borderRadius: '16px',
                        padding: '40px 60px',
                        display: 'flex',
                        flexDirection: 'column',
                        alignItems: 'center',
                        boxShadow: '0 10px 40px rgba(0, 0, 0, 0.3)'
                    }}>
                        {/* 动画圆环 */}
                        <div style={{
                            width: '80px',
                            height: '80px',
                            borderRadius: '50%',
                            border: '4px solid var(--border)',
                            borderTopColor: 'var(--accent-strong)',
                            animation: 'spin 1s linear infinite',
                            marginBottom: '25px'
                        }} />

                        <div style={{
                            fontSize: '20px',
                            fontWeight: 600,
                            color: 'var(--text)',
                            marginBottom: '10px'
                        }}>
                            AI 正在优化文档
                        </div>

                        {/* 状态信息 */}
                        <div style={{
                            fontSize: '14px',
                            color: 'var(--text-muted)',
                            marginBottom: '15px',
                            textAlign: 'center',
                            display: 'flex',
                            alignItems: 'center',
                            gap: '8px'
                        }}>
                            <Icon icon="refresh" color="var(--text-muted)" style={{ animation: 'spin 2s linear infinite' }} />
                            <span>{aiProgress.status}</span>
                        </div>

                        {/* 耗时和进度信息 */}
                        <div style={{
                            display: 'flex',
                            gap: '20px',
                            marginBottom: '20px',
                            padding: '12px 24px',
                            backgroundColor: 'var(--surface-muted)',
                            borderRadius: '8px',
                            fontSize: '13px'
                        }}>
                            <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
                                <Icon icon="time" size={14} color="var(--text-muted)" />
                                <span style={{ color: 'var(--text-subtle)', letterSpacing: '0.2px' }}>耗时</span>
                                <span style={{
                                    color: 'var(--text)',
                                    fontWeight: 700,
                                    fontFamily: '"IBM Plex Mono", "SFMono-Regular", "Consolas", monospace',
                                    fontSize: '13px'
                                }}>
                                    {aiProgress.elapsed}
                                    <span style={{ fontSize: '13px', color: 'var(--text-subtle)', marginLeft: '2px' }}>s</span>
                                </span>
                            </div>
                            <div style={{ display: 'flex', alignItems: 'center', gap: '6px' }}>
                                <Icon icon="dashboard" size={14} color="var(--text-muted)" />
                                <span style={{ color: 'var(--text-subtle)', letterSpacing: '0.2px' }}>上下文</span>
                                <span style={{
                                    color: 'var(--text)',
                                    fontWeight: 600,
                                    fontFamily: '"IBM Plex Sans", "Source Sans 3", "Noto Sans", sans-serif',
                                    fontSize: '13px'
                                }}>
                                    <span style={{ fontWeight: 700 }}>{selectedTables.length}</span> 表
                                    <span style={{ margin: '0 6px', color: 'var(--text-subtle)' }}>+</span>
                                    <span style={{ fontWeight: 700 }}>{markdownFiles.length}</span> 文档
                                </span>
                            </div>
                        </div>

                        {/* 修改意见 */}
                        <div style={{
                            display: 'flex',
                            alignItems: 'center',
                            gap: '8px',
                            padding: '10px 20px',
                            backgroundColor: 'var(--surface-muted)',
                            borderRadius: '8px',
                            fontSize: '13px',
                            color: 'var(--text-muted)',
                            maxWidth: '400px'
                        }}>
                            <Icon icon="lightbulb" color="var(--accent-strong)" />
                            <span style={{
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap'
                            }}>
                                修改意见：{aiSuggestion.length > 40 ? aiSuggestion.substring(0, 40) + '...' : aiSuggestion}
                            </span>
                        </div>

                        {/* 提示信息 */}
                        <div style={{
                            marginTop: '20px',
                            fontSize: '12px',
                            color: 'var(--text-subtle)',
                            display: 'flex',
                            alignItems: 'center',
                            gap: '5px'
                        }}>
                            <Icon icon="info-sign" size={12} />
                            <span>AI 正在基于 {selectedTables.length} 个数据表和 {markdownFiles.length} 个文档进行分析...</span>
                        </div>
                    </div>

                    {/* CSS动画 */}
                    <style>{`
                        @keyframes spin {
                            0% { transform: rotate(0deg); }
                            100% { transform: rotate(360deg); }
                        }
                        @keyframes pulse {
                            0%, 100% { opacity: 1; }
                            50% { opacity: 0.6; }
                        }
                    `}</style>
                </div>
            )}

            <div style={{ marginBottom: 10 }}>
                <Breadcrumbs
                    items={getBreadcrumbs()}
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
            <Card
                elevation={Elevation.TWO}
                className="page-card"
                style={
                    view === 'landing'
                        ? { padding: '30px', minHeight: 0, overflow: 'hidden', display: 'flex', flexDirection: 'column' }
                        : { padding: '30px' }
                }
            >
                {view === 'landing' && LandingView()}
                {view === 'structured' && StructuredView()}
                {view === 'unstructured' && UnstructuredView()}
                {view === 'history-sql' && HistorySqlView()}
            </Card>

            <Alert
                isOpen={clearPlanningChatConfirmOpen}
                icon="warning-sign"
                intent={Intent.DANGER}
                cancelButtonText="取消"
                confirmButtonText="确认清空"
                canEscapeKeyCancel
                canOutsideClickCancel
                onCancel={() => setClearPlanningChatConfirmOpen(false)}
                onConfirm={confirmClearPlanningChat}
            >
                <p style={{ marginBottom: 0 }}>
                    确定清空当前 AI 优化对话吗？此操作不可恢复。
                </p>
            </Alert>

            <Dialog
                isOpen={generatingConceptGraph}
                title="执行本体建模"
                onClose={handleCancelExecuteModeling}
                canEscapeKeyClose={true}
                canOutsideClickClose={false}
                style={{ width: '620px' }}
            >
                <DialogBody>
                    <div style={{
                        minHeight: '220px',
                        display: 'flex',
                        flexDirection: 'column',
                        alignItems: 'center',
                        justifyContent: 'center',
                        gap: '14px'
                    }}>
                        <Spinner size={42} intent={Intent.PRIMARY} />
                        <div style={{ fontSize: '16px', fontWeight: 600, color: 'var(--text)' }}>
                            正在进行关系挖掘并生成 OWL/RDF Turtle(.ttl)
                        </div>
                        <div style={{
                            width: '100%',
                            maxWidth: '520px',
                            border: '1px solid var(--border)',
                            borderRadius: '10px',
                            background: 'var(--surface-muted)',
                            padding: '12px 14px',
                            display: 'grid',
                            gap: '8px'
                        }}>
                            <div style={{ fontSize: '13px', color: 'var(--text)' }}>
                                耗时：{formatElapsedTime(modelingDraftElapsed)}
                            </div>
                            <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>
                                已选结构化数据：{planningState.selectedTables.length} 个
                                {'  |  '}
                                已选非结构化数据：{selectedPlanningFileCount} 个
                            </div>
                        </div>
                    </div>
                </DialogBody>
            </Dialog>

            <Dialog
                isOpen={false}
                onClose={() => { void closeConceptDialog(); }}
                title="构建本体概念语义图"
                style={{ width: '98vw', maxWidth: 'none', height: '92vh' }}
            >
                <DialogBody>
                    <div style={{
                        marginBottom: '10px',
                        padding: '10px 12px',
                        border: '1px solid var(--border)',
                        borderRadius: '8px',
                        background: 'var(--surface-muted)',
                        fontSize: '13px',
                        color: 'var(--text-muted)',
                        lineHeight: '1.6'
                    }}>
                        已基于所选结构化/非结构化数据构建概念语义图。可在画布中增删改实体类型节点和关系，并通过“自动分层排布”形成从抽象到细节的层次结构。确认后点击“构建本体建模图”将自动转换并跳转到“本体建模”。
                    </div>

                    <div style={{ display: 'grid', gridTemplateColumns: '1fr 190px auto auto', gap: '8px', marginBottom: '12px' }}>
                        <InputGroup
                            placeholder="新增节点名称（如：客户画像）..."
                            value={newConceptNode}
                            onChange={(e) => setNewConceptNode(e.target.value)}
                        />
                        <div className="bp5-select bp5-fill">
                            <select
                                value={newConceptNodeType}
                                onChange={(e) => setNewConceptNodeType(e.target.value)}
                            >
                                <option value="concept">概念节点</option>
                                <option value="table">结构化节点</option>
                                <option value="document">非结构化节点</option>
                                <option value="abstract">抽象节点</option>
                            </select>
                        </div>
                        <Button icon="add" onClick={handleAddConceptNode}>新增节点</Button>
                        <Button
                            outlined
                            icon="sort-alphabetical"
                            onClick={() => setConceptGraphDraft((prev) => applyConceptAutoLayout(prev))}
                            disabled={conceptGraphDraft.nodes.length === 0}
                        >
                            自动分层排布
                        </Button>
                    </div>

                    <div style={{
                        display: 'grid',
                        gridTemplateColumns: 'minmax(0, 1fr) 360px',
                        gap: '12px',
                        minHeight: '74vh',
                        maxHeight: '74vh'
                    }}>
                        <div style={{
                            border: '1px solid #223045',
                            borderRadius: '12px',
                            background: 'radial-gradient(120% 120% at 20% 10%, #162438 0%, #0A1322 55%, #080D18 100%)',
                            position: 'relative',
                            overflow: 'auto'
                        }}>
                            {conceptGraphDraft.nodes.length === 0 ? (
                                <div style={{
                                    height: '100%',
                                    minHeight: '400px',
                                    display: 'flex',
                                    flexDirection: 'column',
                                    justifyContent: 'center',
                                    alignItems: 'center',
                                    color: '#9FB3CC',
                                    gap: '8px'
                                }}>
                                    <Icon icon="diagram-tree" size={34} />
                                    <div>暂无图节点，请先添加节点或返回调整数据选择。</div>
                                </div>
                            ) : (
                                <div
                                    ref={conceptCanvasRef}
                                    onClick={() => {
                                        setSelectedConceptNodeId('');
                                        setSelectedConceptEdgeId('');
                                    }}
                                    style={{
                                        width: `${conceptCanvasSize.width}px`,
                                        height: `${conceptCanvasSize.height}px`,
                                        minWidth: '100%',
                                        minHeight: '100%',
                                        position: 'relative'
                                    }}
                                >
                                    <svg
                                        width={conceptCanvasSize.width}
                                        height={conceptCanvasSize.height}
                                        style={{ position: 'absolute', left: 0, top: 0, pointerEvents: 'none' }}
                                    >
                                        <defs>
                                            <marker id="conceptArrowGray" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                                                <path d="M 0 0 L 10 5 L 0 10 z" fill="#B0B8C4" />
                                            </marker>
                                            <marker id="conceptArrowBlue" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                                                <path d="M 0 0 L 10 5 L 0 10 z" fill="#4EA1FF" />
                                            </marker>
                                            <marker id="conceptArrowOrange" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                                                <path d="M 0 0 L 10 5 L 0 10 z" fill="#F59E0B" />
                                            </marker>
                                            <marker id="conceptArrowGreen" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                                                <path d="M 0 0 L 10 5 L 0 10 z" fill="#34D399" />
                                            </marker>
                                        </defs>
                                        {conceptRenderedEdges.map((item) => {
                                            const isSelected = selectedConceptEdgeId === item.edge.id;
                                            return (
                                                <g key={item.edge.id}>
                                                    <path
                                                        d={item.path}
                                                        stroke={isSelected ? '#89B9FF' : item.palette.stroke}
                                                        strokeWidth={isSelected ? 3.2 : 2.2}
                                                        fill="none"
                                                        opacity={0.96}
                                                        markerEnd={`url(#${item.palette.marker})`}
                                                    />
                                                </g>
                                            );
                                        })}
                                    </svg>

                                    {conceptRenderedEdges.map((item) => (
                                        <button
                                            key={`edge-label-${item.edge.id}`}
                                            type="button"
                                            onClick={(event) => {
                                                event.stopPropagation();
                                                setSelectedConceptEdgeId(item.edge.id);
                                                setSelectedConceptNodeId('');
                                            }}
                                            style={{
                                                position: 'absolute',
                                                left: `${item.midX - 62}px`,
                                                top: `${item.midY - 12}px`,
                                                minWidth: '124px',
                                                maxWidth: '198px',
                                                height: '24px',
                                                borderRadius: '999px',
                                                border: selectedConceptEdgeId === item.edge.id ? '1px solid #8CB8FF' : '1px solid rgba(181, 199, 226, 0.42)',
                                                background: selectedConceptEdgeId === item.edge.id ? 'rgba(78, 161, 255, 0.28)' : 'rgba(8, 18, 34, 0.76)',
                                                color: '#DFE8F6',
                                                fontSize: '11px',
                                                cursor: 'pointer',
                                                whiteSpace: 'nowrap',
                                                textOverflow: 'ellipsis',
                                                overflow: 'hidden',
                                                padding: '0 10px'
                                            }}
                                            title={item.edge.predicate}
                                        >
                                            {item.edge.predicate}
                                        </button>
                                    ))}

                                    {conceptGraphDraft.nodes.map((node) => {
                                        const nodeMeta = CONCEPT_NODE_META[node.type] || CONCEPT_NODE_META.concept;
                                        const isSelected = selectedConceptNodeId === node.id;
                                        const dims = getConceptNodeDimensions(node);
                                        const appearance = getConceptNodeAppearance(node);
                                        return (
                                            <div
                                                key={node.id}
                                                onMouseDown={(event) => {
                                                    event.stopPropagation();
                                                    startConceptNodeDrag(event, node);
                                                }}
                                                onClick={(event) => {
                                                    event.stopPropagation();
                                                    setSelectedConceptNodeId(node.id);
                                                    setSelectedConceptEdgeId('');
                                                }}
                                                style={{
                                                    position: 'absolute',
                                                    left: `${Number(node.x) || 0}px`,
                                                    top: `${Number(node.y) || 0}px`,
                                                    width: `${dims.width}px`,
                                                    height: `${dims.height}px`,
                                                    borderRadius: `${appearance.radius}px`,
                                                    border: isSelected ? `2px solid #79B2FF` : `1px solid ${appearance.border}`,
                                                    boxShadow: isSelected ? '0 0 0 2px rgba(114, 171, 255, 0.35), 0 8px 16px rgba(3, 10, 20, 0.45)' : '0 6px 12px rgba(0, 0, 0, 0.32)',
                                                    background: appearance.fill,
                                                    cursor: 'move',
                                                    padding: '6px 10px',
                                                    display: 'flex',
                                                    alignItems: 'center',
                                                    justifyContent: 'center',
                                                    userSelect: 'none'
                                                }}
                                                title={node.label}
                                            >
                                                <div style={{
                                                    fontSize: '14px',
                                                    color: appearance.text,
                                                    fontWeight: 600,
                                                    overflow: 'hidden',
                                                    textOverflow: 'ellipsis',
                                                    whiteSpace: 'nowrap',
                                                    maxWidth: '100%',
                                                    textAlign: 'center'
                                                }}>
                                                    {node.label}
                                                </div>
                                                <div style={{
                                                    position: 'absolute',
                                                    right: '8px',
                                                    bottom: '4px',
                                                    fontSize: '10px',
                                                    color: appearance.text,
                                                    opacity: 0.66
                                                }}>
                                                    {nodeMeta.label}
                                                </div>
                                            </div>
                                        );
                                    })}

                                    <div style={{
                                        position: 'absolute',
                                        right: '18px',
                                        top: '16px',
                                        background: 'rgba(9, 18, 31, 0.82)',
                                        border: '1px solid rgba(95, 154, 227, 0.32)',
                                        borderRadius: '10px',
                                        padding: '10px 12px',
                                        color: '#DBEAFE',
                                        fontSize: '12px',
                                        display: 'grid',
                                        gap: '8px',
                                        minWidth: '166px',
                                        pointerEvents: 'none'
                                    }}>
                                        <div style={{ fontWeight: 700, color: '#BFD6FF' }}>图例</div>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                            <span style={{ width: '14px', height: '14px', borderRadius: '999px', background: '#D1D5DB', border: '1px solid #AEB6C3' }} />
                                            <span>抽象/层级节点</span>
                                        </div>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                            <span style={{ width: '14px', height: '14px', borderRadius: '999px', background: '#F8FAFC', border: '1px solid #D5DCE6' }} />
                                            <span>语义概念节点</span>
                                        </div>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                            <span style={{ width: '14px', height: '14px', borderRadius: '4px', background: '#9BC7FF', border: '1px solid #5F9AE3' }} />
                                            <span>实例/数据节点</span>
                                        </div>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                            <span style={{ width: '22px', height: '0', borderTop: '2px solid #B0B8C4', position: 'relative' }}>
                                                <span style={{ position: 'absolute', right: '-1px', top: '-4px', width: 0, height: 0, borderTop: '3px solid transparent', borderBottom: '3px solid transparent', borderLeft: '6px solid #B0B8C4' }} />
                                            </span>
                                            <span>层级关系</span>
                                        </div>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                            <span style={{ width: '22px', height: '0', borderTop: '2px solid #4EA1FF', position: 'relative' }}>
                                                <span style={{ position: 'absolute', right: '-1px', top: '-4px', width: 0, height: 0, borderTop: '3px solid transparent', borderBottom: '3px solid transparent', borderLeft: '6px solid #4EA1FF' }} />
                                            </span>
                                            <span>证据关系</span>
                                        </div>
                                    </div>
                                </div>
                            )}
                        </div>

                        <div style={{
                            border: '1px solid var(--border)',
                            borderRadius: '10px',
                            padding: '10px',
                            background: 'var(--surface-muted)',
                            display: 'flex',
                            flexDirection: 'column',
                            minHeight: 0
                        }}>
                            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '10px' }}>
                                <span style={{ fontWeight: 600, color: 'var(--text)' }}>图谱编辑面板</span>
                                <Tag minimal intent={Intent.NONE}>
                                    {conceptGraphDraft.nodes.length} 节点 / {conceptGraphDraft.edges.length} 关系
                                </Tag>
                            </div>

                            <div style={{ border: '1px solid var(--border)', borderRadius: '8px', padding: '10px', marginBottom: '10px', background: 'var(--surface)' }}>
                                <div style={{ fontSize: '12px', color: 'var(--text-subtle)', marginBottom: '8px' }}>新增关系</div>
                                <div style={{ display: 'grid', gap: '8px' }}>
                                    <div className="bp5-select bp5-fill">
                                        <select value={newRelationSourceId} onChange={(e) => setNewRelationSourceId(e.target.value)}>
                                            <option value="">选择起点节点</option>
                                            {conceptGraphDraft.nodes.map((node) => (
                                                <option key={`src-${node.id}`} value={node.id}>{node.label}</option>
                                            ))}
                                        </select>
                                    </div>
                                    <div className="bp5-select bp5-fill">
                                        <select value={newRelationTargetId} onChange={(e) => setNewRelationTargetId(e.target.value)}>
                                            <option value="">选择终点节点</option>
                                            {conceptGraphDraft.nodes.map((node) => (
                                                <option key={`tgt-${node.id}`} value={node.id}>{node.label}</option>
                                            ))}
                                        </select>
                                    </div>
                                    <InputGroup
                                        placeholder="关系名称（如：支撑、关联、约束）"
                                        value={newRelationPredicate}
                                        onChange={(e) => setNewRelationPredicate(e.target.value)}
                                    />
                                    <Button small icon="add" intent={Intent.PRIMARY} onClick={addConceptEdge}>添加关系</Button>
                                </div>
                            </div>

                            <div style={{ display: 'grid', gap: '10px', overflowY: 'auto', minHeight: 0 }}>
                                <div style={{ border: '1px solid var(--border)', borderRadius: '8px', padding: '10px', background: 'var(--surface)' }}>
                                    <div style={{ fontSize: '12px', color: 'var(--text-subtle)', marginBottom: '8px' }}>节点详情</div>
                                    {selectedConceptNode ? (
                                        <div style={{ display: 'grid', gap: '8px' }}>
                                            <InputGroup
                                                value={selectedConceptNode.label}
                                                onChange={(e) => updateConceptNode(selectedConceptNode.id, { label: e.target.value })}
                                            />
                                            <div className="bp5-select bp5-fill">
                                                <select
                                                    value={selectedConceptNode.type}
                                                    onChange={(e) => updateConceptNode(selectedConceptNode.id, { type: e.target.value })}
                                                >
                                                    <option value="concept">概念节点</option>
                                                    <option value="table">结构化节点</option>
                                                    <option value="document">非结构化节点</option>
                                                    <option value="abstract">抽象节点</option>
                                                </select>
                                            </div>
                                            <Button
                                                small
                                                intent={Intent.DANGER}
                                                icon="trash"
                                                onClick={() => deleteConceptNode(selectedConceptNode.id)}
                                            >
                                                删除当前节点
                                            </Button>
                                        </div>
                                    ) : (
                                        <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>点击画布中的节点后可编辑。</div>
                                    )}
                                </div>

                                <div style={{ border: '1px solid var(--border)', borderRadius: '8px', padding: '10px', background: 'var(--surface)' }}>
                                    <div style={{ fontSize: '12px', color: 'var(--text-subtle)', marginBottom: '8px' }}>关系详情</div>
                                    {selectedConceptEdge ? (
                                        <div style={{ display: 'grid', gap: '8px' }}>
                                            <InputGroup
                                                value={selectedConceptEdge.predicate}
                                                onChange={(e) => updateConceptEdge(selectedConceptEdge.id, { predicate: e.target.value })}
                                            />
                                            <Button
                                                small
                                                intent={Intent.DANGER}
                                                icon="remove"
                                                onClick={() => deleteConceptEdge(selectedConceptEdge.id)}
                                            >
                                                删除当前关系
                                            </Button>
                                        </div>
                                    ) : (
                                        <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>点击连线标签后可编辑关系。</div>
                                    )}
                                </div>
                            </div>
                        </div>
                    </div>

                    <div style={{
                        marginTop: '12px',
                        border: '1px solid var(--border)',
                        borderRadius: '8px',
                        padding: '10px',
                        background: 'var(--surface)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        gap: '10px'
                    }}>
                        <span style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>
                            当前可建模实体类型（自动同步）：{conceptNodesDraft.length} 个
                        </span>
                        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px', justifyContent: 'flex-end' }}>
                            {conceptNodesDraft.length === 0 ? (
                                <Tag minimal intent={Intent.NONE}>暂无</Tag>
                            ) : conceptNodesDraft.map((node) => (
                                <Tag key={node} minimal intent={Intent.PRIMARY}>{node}</Tag>
                            ))}
                        </div>
                    </div>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button outlined onClick={() => { void closeConceptDialog(); }}>取消</Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="diagram-tree"
                                loading={buildingOntology}
                                onClick={handleBuildOntologyModel}
                            >
                                构建本体建模图
                            </Button>
                        </>
                    }
                />
            </Dialog>

            {/* 选择 AI 优化文档 */}
            <Dialog
                isOpen={aiDocPickerOpen}
                onClose={closeAiDocPicker}
                title="选择需要优化的文档"
                style={{ width: '620px' }}
            >
                <DialogBody>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '12px' }}>
                        <div className="search-field" style={{ flex: 1, marginRight: '12px' }}>
                            <Icon icon="search" size={14} className="search-field-icon" />
                            <input
                                className="bp5-input"
                                type="text"
                                placeholder="搜索文档..."
                                value={aiDocPickerQuery}
                                onChange={(e) => setAiDocPickerQuery(e.target.value)}
                            />
                        </div>
                        <Button small minimal icon="select" text="全选" onClick={selectAllAiDocs} />
                        <Button small minimal icon="clean" text="清空" onClick={clearAiDocs} />
                    </div>
                    <div style={{ maxHeight: '360px', overflowY: 'auto', border: '1px solid var(--border)', borderRadius: '8px', padding: '12px', background: 'var(--surface-muted)' }}>
                        {aiPickerEntries.length === 0 ? (
                            <div style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>暂无文档</div>
                        ) : (
                            aiPickerEntries.map(({ folder, files }) => (
                                <div key={folder} style={{ marginBottom: '12px' }}>
                                    <div style={{ display: 'flex', alignItems: 'center', gap: '6px', fontSize: '12px', color: 'var(--text-subtle)', marginBottom: '6px' }}>
                                        <Icon icon="folder-close" size={12} color="var(--text-subtle)" />
                                        <span>{folder}</span>
                                    </div>
                                    <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
                                        {files.map((file) => (
                                            <label key={file.id} style={{ display: 'flex', alignItems: 'center', gap: '8px', cursor: 'pointer' }}>
                                                <input
                                                    type="checkbox"
                                                    checked={aiTargetDocIds.includes(file.id)}
                                                    onChange={() => toggleAiTargetDoc(file.id)}
                                                />
                                                <span style={markdownIconStyle(14)} />
                                                <span style={{ fontSize: '12px', color: 'var(--text)' }}>{file.displayName}</span>
                                            </label>
                                        ))}
                                    </div>
                                </div>
                            ))
                        )}
                    </div>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button outlined onClick={closeAiDocPicker}>关闭</Button>
                            <Tag minimal intent={Intent.NONE}>已选 {aiTargetDocIds.length} 个文档</Tag>
                        </>
                    }
                />
            </Dialog>

            {/* 新建文件夹 */}
            <Dialog
                isOpen={folderDialogOpen}
                onClose={() => setFolderDialogOpen(false)}
                title="新建文件夹"
                style={{ width: '420px' }}
            >
                <DialogBody>
                    <FormGroup label="文件夹名称" labelFor="fusion-folder-name">
                        <InputGroup
                            id="fusion-folder-name"
                            placeholder="例如：业务场景"
                            value={newFolderName}
                            onChange={(e) => setNewFolderName(e.target.value)}
                        />
                    </FormGroup>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button outlined onClick={() => setFolderDialogOpen(false)}>取消</Button>
                            <Button intent={Intent.PRIMARY} onClick={handleCreateFolder}>创建</Button>
                        </>
                    }
                />
            </Dialog>

            {/* 新建文档 */}
            <Dialog
                isOpen={fileDialogOpen}
                onClose={() => setFileDialogOpen(false)}
                title="新建 Markdown 文档"
                style={{ width: '520px' }}
            >
                <DialogBody>
                    <FormGroup label="所属文件夹" labelFor="fusion-doc-folder">
                        <div className="bp5-select bp5-fill">
                            <select
                                id="fusion-doc-folder"
                                value={newFileFolder}
                                onChange={(e) => setNewFileFolder(e.target.value)}
                            >
                                {availableFolderOptions.length === 0 && (
                                    <option value="" disabled>暂无文件夹，请先创建</option>
                                )}
                                {availableFolderOptions.map((folder) => (
                                    <option key={folder.id} value={folder.name}>{folder.name}</option>
                                ))}
                            </select>
                        </div>
                    </FormGroup>
                    <FormGroup label="文件名" labelFor="fusion-doc-name">
                        <InputGroup
                            id="fusion-doc-name"
                            placeholder="例如：订单全链路场景.md"
                            value={newFileName}
                            onChange={(e) => setNewFileName(e.target.value)}
                        />
                    </FormGroup>
                    <FormGroup label="初始内容" labelFor="fusion-doc-content">
                        <TextArea
                            id="fusion-doc-content"
                            fill
                            growVertically
                            style={{ minHeight: '120px' }}
                            value={newFileContent}
                            onChange={(e) => setNewFileContent(e.target.value)}
                        />
                    </FormGroup>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button outlined onClick={() => setFileDialogOpen(false)}>取消</Button>
                            <Button
                                intent={Intent.PRIMARY}
                                onClick={handleCreateDoc}
                                disabled={availableFolderOptions.length === 0}
                            >
                                创建
                            </Button>
                        </>
                    }
                />
            </Dialog>

            {/* Markdown 预览对话框 */}
            <Dialog
                isOpen={mdPreviewOpen}
                onClose={() => setMdPreviewOpen(false)}
                title={
                    <div style={{ display: 'flex', alignItems: 'center' }}>
                        <Icon icon="document" style={{ marginRight: '8px', color: 'var(--text)' }} />
                        {currentMdFile?.name || 'Markdown 预览'}
                    </div>
                }
                style={{ width: '980px', maxWidth: '92vw', height: '84vh' }}
            >
                <DialogBody>
                    {currentMdFile && (
                        <div style={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
                            {/* 文件信息 */}
                            <div style={{
                                display: 'flex',
                                gap: '20px',
                                marginBottom: '15px',
                                padding: '10px 15px',
                                backgroundColor: 'var(--surface-muted)',
                                borderRadius: '6px',
                                fontSize: '13px',
                                color: 'var(--text-muted)'
                            }}>
                                <span><Icon icon="document" size={12} style={{ marginRight: '5px' }} />{currentMdFile.size}</span>
                                <span><Icon icon="time" size={12} style={{ marginRight: '5px' }} />{currentMdFile.modified}</span>
                                <span><Icon icon="properties" size={12} style={{ marginRight: '5px' }} />字数 {currentMdFile.wordCount || 0}</span>
                            </div>

                            {/* Markdown 内容 */}
                            <div
                                className="md-preview-rendered"
                                style={{
                                    backgroundColor: 'var(--surface-muted)',
                                    border: '1px solid var(--border)',
                                    borderRadius: '6px',
                                    padding: '20px',
                                    flex: 1,
                                    minHeight: 0,
                                    overflowY: 'auto'
                                }}
                                dangerouslySetInnerHTML={{ __html: currentMdRenderedHtml }}
                            >
                            </div>
                        </div>
                    )}
                </DialogBody>
                <DialogFooter
                    actions={
                        <Button intent={Intent.PRIMARY} onClick={() => setMdPreviewOpen(false)}>关闭</Button>
                    }
                />
            </Dialog>

            {/* 本体建模文档编辑对话框 */}
            <Dialog
                isOpen={ontologyDocEditOpen}
                onClose={() => setOntologyDocEditOpen(false)}
                title={null}
                style={{
                    width: '1000px',
                    height: '85vh',
                    padding: 0,
                    borderRadius: '12px',
                    overflow: 'hidden'
                }}
                className="ontology-editor-dialog"
            >
                <div style={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
                    {/* 自定义标题栏 */}
                    <div style={{
                        padding: '16px 20px',
                        background: 'var(--surface)',
                        borderBottom: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between'
                    }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
                            <div style={{
                                width: '36px',
                                height: '36px',
                                borderRadius: '8px',
                                backgroundColor: 'var(--accent)',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center'
                            }}>
                                <Icon icon="code" size={18} color="var(--text)" />
                            </div>
                            <div>
                                <div style={{ color: 'var(--text)', fontWeight: 600, fontSize: '16px' }}>本体建模文档编辑器</div>
                                <div style={{ color: 'var(--text-subtle)', fontSize: '12px' }}>ontology_model.md</div>
                            </div>
                        </div>
                        <Button
                            minimal
                            icon="cross"
                            style={{ color: 'var(--text-subtle)' }}
                            onClick={() => setOntologyDocEditOpen(false)}
                        />
                    </div>

                    {/* 工具栏 */}
                    <div style={{
                        padding: '10px 20px',
                        backgroundColor: 'var(--surface-muted)',
                        borderBottom: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between'
                    }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                            <ButtonGroup minimal>
                                <Button small icon="bold" title="粗体" />
                                <Button small icon="italic" title="斜体" />
                                <Button small icon="code" title="代码" />
                            </ButtonGroup>
                            <Divider />
                            <ButtonGroup minimal>
                                <Button small icon="header-one" title="标题1" />
                                <Button small icon="header-two" title="标题2" />
                            </ButtonGroup>
                            <Divider />
                            <ButtonGroup minimal>
                                <Button small icon="properties" title="列表" />
                                <Button small icon="link" title="链接" />
                            </ButtonGroup>
                        </div>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '15px' }}>
                            <span style={{ fontSize: '12px', color: 'var(--text-subtle)' }}>
                                <Icon icon="info-sign" size={12} style={{ marginRight: '5px' }} />
                                支持 Markdown 语法
                            </span>
                            <Tag minimal intent={Intent.NONE} icon="tick" style={{ backgroundColor: 'var(--surface-alt)', color: 'var(--text-muted)' }}>
                                Neo4j Ready
                            </Tag>
                        </div>
                    </div>

                    {/* 编辑区域 */}
                    <div style={{ flex: 1, display: 'flex', overflow: 'hidden' }}>
                        {/* 行号区域 */}
                        <div style={{
                            width: '50px',
                            backgroundColor: 'var(--surface-alt)',
                            borderRight: '1px solid var(--border-strong)',
                            padding: '20px 0',
                            textAlign: 'right',
                            fontFamily: '"Consolas", "Monaco", monospace',
                            fontSize: '14px',
                            lineHeight: '1.8',
                            color: 'var(--text-subtle)',
                            overflowY: 'hidden',
                            userSelect: 'none'
                        }}>
                            {ontologyDocContent.split('\n').map((_, i) => (
                                <div key={i} style={{ paddingRight: '10px' }}>{i + 1}</div>
                            ))}
                        </div>

                        {/* 文本编辑区 */}
                        <textarea
                            value={ontologyDocContent}
                            onChange={(e) => setOntologyDocContent(e.target.value)}
                            disabled={ontologyDocLoading || ontologyDocSaving}
                            style={{
                                flex: 1,
                                padding: '20px',
                                border: 'none',
                                outline: 'none',
                                resize: 'none',
                                fontFamily: '"Consolas", "Monaco", monospace',
                                fontSize: '14px',
                                lineHeight: '1.8',
                                backgroundColor: 'var(--surface-muted)',
                                color: 'var(--text)',
                                caretColor: 'var(--text)'
                            }}
                            placeholder={ontologyDocLoading ? "正在加载文档..." : "在此编辑本体建模文档..."}
                            spellCheck={false}
                        />
                    </div>

                    {/* 底部状态栏 */}
                    <div style={{
                        padding: '10px 20px',
                        backgroundColor: 'var(--surface-muted)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        fontSize: '12px',
                        color: 'var(--text-muted)'
                    }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '20px' }}>
                            <span><Icon icon="document" size={12} style={{ marginRight: '5px' }} />Markdown</span>
                            <span><Icon icon="code" size={12} style={{ marginRight: '5px' }} />UTF-8</span>
                            <span>行 {ontologyDocContent.split('\n').length} | 字符 {ontologyDocContent.length}</span>
                        </div>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '15px' }}>
                            <Button
                                small
                                minimal
                                icon="reset"
                                style={{ color: 'var(--text)' }}
                                onClick={() => setOntologyDocContent(ontologyDocOriginal)}
                                disabled={ontologyDocLoading || ontologyDocSaving}
                            >
                                重置
                            </Button>
                            <Button
                                small
                                intent={Intent.PRIMARY}
                                icon="floppy-disk"
                                onClick={handleSaveOntologyDoc}
                                loading={ontologyDocSaving}
                                disabled={ontologyDocLoading}
                            >
                                保存文档
                            </Button>
                        </div>
                    </div>
                </div>
            </Dialog>

            {/* AI优化差异对比对话框 */}
            <Dialog
                isOpen={aiDiffDialogOpen}
                onClose={() => setAiDiffDialogOpen(false)}
                title={null}
                style={{
                    width: '1400px',
                    maxWidth: '95vw',
                    height: '90vh',
                    padding: 0,
                    borderRadius: '12px',
                    overflow: 'hidden'
                }}
            >
                <div style={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
                    {/* 标题栏 */}
                    <div style={{
                        padding: '16px 20px',
                        background: 'var(--surface)',
                        borderBottom: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between'
                    }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
                            <div style={{
                                width: '36px',
                                height: '36px',
                                borderRadius: '8px',
                                backgroundColor: 'transparent',
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'center',
                                lineHeight: 0
                            }}>
                                <Icon icon="clean" size={18} color="#7C3AED" style={{ display: 'block' }} />
                            </div>
                            <div>
                                <div style={{ color: 'var(--text)', fontWeight: 600, fontSize: '16px', display: 'flex', alignItems: 'center', gap: '10px' }}>
                                    AI 优化结果对比
                                    {isStreaming && (
                                        <Tag
                                            minimal
                                            intent={Intent.NONE}
                                            style={{
                                                backgroundColor: 'var(--accent)',
                                                color: 'var(--text)',
                                                animation: 'pulse 1.5s ease-in-out infinite'
                                            }}
                                        >
                                            <Icon icon="refresh" size={12} style={{ marginRight: '5px', animation: 'spin 1s linear infinite' }} />
                                            正在生成...
                                        </Tag>
                                    )}
                                </div>
                                <div style={{ color: 'var(--text-subtle)', fontSize: '12px' }}>
                                    修改建议：{aiSuggestion.length > 50 ? aiSuggestion.substring(0, 50) + '...' : aiSuggestion}
                                </div>
                            </div>
                        </div>
                        <Button
                            minimal
                            icon="cross"
                            style={{ color: 'var(--text-subtle)' }}
                            onClick={() => {
                                setAiDiffDialogOpen(false);
                                setIsStreaming(false);
                                setOptimizedDocs([]);
                                setAiDiffDocId(null);
                            }}
                        />
                    </div>

                    {/* 差异对比区域 */}
                    {renderDiffView()}

                    {/* 底部操作栏 */}
                    <div style={{
                        padding: '15px 20px',
                        backgroundColor: 'var(--surface-muted)',
                        borderTop: '1px solid var(--border)',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between'
                    }}>
                        <div />
                        <div style={{ display: 'flex', gap: '10px' }}>
                            <Button
                                large
                                outlined
                                intent={Intent.NONE}
                                icon="cross"
                                onClick={handleRejectOptimization}
                                disabled={isStreaming}
                            >
                                拒绝当前文档
                            </Button>
                            <Button
                                large
                                intent={Intent.PRIMARY}
                                icon={isStreaming ? "refresh" : "tick"}
                                onClick={handleAcceptOptimization}
                                disabled={isStreaming}
                                loading={isStreaming}
                            >
                                {isStreaming ? '生成中...' : '接受当前文档'}
                            </Button>
                        </div>
                    </div>
                </div>
            </Dialog>

            {/* 列编辑弹窗 */}
            <Dialog
                isOpen={columnEditorOpen}
                onClose={() => setColumnEditorOpen(false)}
                title={`编辑列 - ${columnEditorTable}`}
                style={{ width: '560px', maxHeight: '80vh' }}
            >
                <DialogBody style={{ padding: '16px 20px', overflow: 'auto', maxHeight: '55vh' }}>
                    {columnEditorLoading ? (
                        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', padding: '40px 0' }}>
                            <Spinner size={28} />
                        </div>
                    ) : columnEditorColumns.length === 0 ? (
                        <div style={{ color: 'var(--text-muted)', fontSize: '13px', padding: '20px 0', textAlign: 'center' }}>暂无列信息</div>
                    ) : (
                        <>
                            <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '12px' }}>
                                <Button
                                    small
                                    minimal
                                    icon="endorsed"
                                    onClick={() => setColumnEditorSelected(new Set(columnEditorColumns))}
                                >
                                    全选
                                </Button>
                                <Button
                                    small
                                    minimal
                                    icon="clean"
                                    onClick={() => setColumnEditorSelected(new Set())}
                                >
                                    取消全选
                                </Button>
                                <span style={{ fontSize: '12px', color: 'var(--text-subtle)', marginLeft: 'auto' }}>
                                    已选 {columnEditorSelected.size} / {columnEditorColumns.length} 列
                                </span>
                            </div>
                            <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
                                {columnEditorColumns.map((col) => {
                                    const isSelected = columnEditorSelected.has(col);
                                    const renamed = columnEditorRenames[col];
                                    const hasRename = renamed && renamed !== col;
                                    return (
                                        <div
                                            key={col}
                                            style={{
                                                display: 'flex',
                                                alignItems: 'center',
                                                gap: '10px',
                                                padding: '6px 8px',
                                                borderRadius: '6px',
                                                border: '1px solid var(--border)',
                                                backgroundColor: isSelected ? 'var(--surface)' : 'var(--surface-muted)',
                                                opacity: isSelected ? 1 : 0.6,
                                                transition: 'all 0.15s ease'
                                            }}
                                        >
                                            <input
                                                type="checkbox"
                                                checked={isSelected}
                                                onChange={() => {
                                                    setColumnEditorSelected((prev) => {
                                                        const next = new Set(prev);
                                                        if (next.has(col)) next.delete(col);
                                                        else next.add(col);
                                                        return next;
                                                    });
                                                }}
                                                style={{
                                                    width: '14px',
                                                    height: '14px',
                                                    margin: 0,
                                                    flexShrink: 0,
                                                    accentColor: 'var(--accent-strong)'
                                                }}
                                            />
                                            <div style={{ flex: 1, display: 'flex', flexDirection: 'column', gap: '2px', minWidth: 0 }}>
                                                {hasRename && (
                                                    <span style={{ fontSize: '10px', color: 'var(--text-subtle)', lineHeight: 1 }}>
                                                        原名: {col}
                                                    </span>
                                                )}
                                                <InputGroup
                                                    small
                                                    value={renamed ?? col}
                                                    onChange={(e) => {
                                                        const val = e.target.value;
                                                        setColumnEditorRenames((prev) => ({ ...prev, [col]: val }));
                                                    }}
                                                    placeholder={col}
                                                    style={{ fontFamily: 'var(--font-mono, monospace)', fontSize: '12px' }}
                                                    disabled={!isSelected}
                                                />
                                            </div>
                                            {hasRename && (
                                                <Tooltip content="重置名称">
                                                    <Button
                                                        small
                                                        minimal
                                                        icon="undo"
                                                        onClick={() => {
                                                            setColumnEditorRenames((prev) => {
                                                                const next = { ...prev };
                                                                delete next[col];
                                                                return next;
                                                            });
                                                        }}
                                                    />
                                                </Tooltip>
                                            )}
                                        </div>
                                    );
                                })}
                            </div>
                        </>
                    )}
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button outlined onClick={() => setColumnEditorOpen(false)}>取消</Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="tick"
                                onClick={saveColumnOverrides}
                                disabled={columnEditorLoading || columnEditorSelected.size === 0}
                            >
                                保存
                            </Button>
                        </>
                    }
                />
            </Dialog>

        </div>
    );
};

export default DataImport;

















