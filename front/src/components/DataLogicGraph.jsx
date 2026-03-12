import React, { useEffect, useMemo, useRef, useState } from 'react';
import * as THREE from 'three';
import './DataLogicGraph.css';

const LABEL_FONT_FAMILY = '"Source Han Sans SC", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans CJK SC", "IBM Plex Sans", sans-serif';
const NODE_VISUAL_RADIUS = 16;
const EDGE_BASE_COLOR = new THREE.Color('#9CCBFF');
const ARROW_LENGTH = 14;
const ARROW_HEAD_LENGTH = 8;
const GRAPH_EDGE_START_PADDING = 2;
const GRAPH_RELATION_LABEL_OFFSET = 11;

const LABEL_PRESET = {
    nodeFontSize: 20,
    nodeWorldScale: 0.3,
    nodeOffset: 13,
    nodeMinZoom: 0.36,
    relationFontSize: 18,
    relationWorldScale: 0.26,
    relationPaddingX: 10,
    relationPaddingY: 6,
    relationMinZoom: 0.3
};

const TOOLTIP_PRIORITY_KEYS = [
    'entity_name',
    'name',
    'record_title',
    'entity_original_name',
    'class_kind',
    'source_table',
    'scene_name',
    'record_key',
    'uuid',
    'id'
];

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

const trimDisplayText = (value, max = 18) => {
    const text = String(value || '').trim();
    if (!text) return '';
    if (text.length <= max) return text;
    return `${text.slice(0, max)}…`;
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
    const fontFamily = options.fontFamily || LABEL_FONT_FAMILY;
    const shadowColor = options.shadowColor || 'transparent';
    const shadowBlur = options.shadowBlur || 0;
    const shadowOffsetY = options.shadowOffsetY || 0;
    const textStrokeColor = options.textStrokeColor || '';
    const textStrokeWidth = options.textStrokeWidth || 0;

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

const isUsefulValue = (value) => {
    if (value === null || value === undefined) return false;
    if (typeof value === 'string') {
        const text = value.trim();
        if (!text) return false;
        return !['null', 'undefined', 'none', 'nan'].includes(text.toLowerCase());
    }
    return true;
};

const formatTooltipValue = (value) => {
    if (value === null || value === undefined) return '-';
    if (typeof value === 'string') return value;
    if (typeof value === 'number' || typeof value === 'boolean') return String(value);
    try {
        const text = JSON.stringify(value);
        if (text.length <= 120) return text;
        return `${text.slice(0, 120)}...`;
    } catch {
        return String(value);
    }
};

const buildTooltipRows = (entity) => {
    const rows = [];
    const used = new Set();
    const properties = entity?.properties && typeof entity.properties === 'object' ? entity.properties : {};

    TOOLTIP_PRIORITY_KEYS.forEach((key) => {
        if (!Object.prototype.hasOwnProperty.call(properties, key)) return;
        const value = properties[key];
        if (!isUsefulValue(value)) return;
        rows.push({ key, value: formatTooltipValue(value) });
        used.add(key);
    });

    Object.keys(properties).slice(0, 40).forEach((key) => {
        if (used.has(key) || rows.length >= 8) return;
        const value = properties[key];
        if (!isUsefulValue(value)) return;
        rows.push({ key, value: formatTooltipValue(value) });
        used.add(key);
    });

    return rows.slice(0, 8);
};

// 简单力导向布局
const runForceLayout = (entities, relations, iterations = 150) => {
    if (entities.length === 0) return [];

    const useGrid = entities.length > 40;
    const spacing = 90;
    const entityMap = new Map(entities.map((e, idx) => {
        let x;
        let y;
        if (useGrid) {
            const cols = Math.max(1, Math.ceil(Math.sqrt(entities.length)));
            const rows = Math.ceil(entities.length / cols);
            const col = idx % cols;
            const row = Math.floor(idx / cols);
            x = (col - (cols - 1) / 2) * spacing;
            y = ((rows - 1) / 2 - row) * spacing;
        } else {
            const angleStep = (Math.PI * 2) / entities.length;
            const radius = Math.min(Math.max(150, entities.length * 20), 1200);
            const angle = idx * angleStep;
            x = Math.cos(angle) * radius;
            y = Math.sin(angle) * radius;
        }
        return [e.id, { ...e, x, y, vx: 0, vy: 0 }];
    }));

    for (let iter = 0; iter < iterations; iter += 1) {
        const entitiesArray = Array.from(entityMap.values());

        for (let i = 0; i < entitiesArray.length; i += 1) {
            for (let j = i + 1; j < entitiesArray.length; j += 1) {
                const a = entitiesArray[i];
                const b = entitiesArray[j];
                const dx = (b.x || 0) - (a.x || 0);
                const dy = (b.y || 0) - (a.y || 0);
                const dist = Math.sqrt(dx * dx + dy * dy) || 1;
                const force = 12000 / (dist * dist);
                const fx = (dx / dist) * force;
                const fy = (dy / dist) * force;
                a.vx -= fx * 0.008;
                a.vy -= fy * 0.008;
                b.vx += fx * 0.008;
                b.vy += fy * 0.008;
            }
        }

        relations.forEach((rel) => {
            const source = entityMap.get(rel.source);
            const target = entityMap.get(rel.target);
            if (!source || !target) return;

            const dx = (target.x || 0) - (source.x || 0);
            const dy = (target.y || 0) - (source.y || 0);
            const dist = Math.sqrt(dx * dx + dy * dy) || 1;
            const idealDist = 200;
            const force = (dist - idealDist) * 0.02;
            const fx = (dx / dist) * force;
            const fy = (dy / dist) * force;
            source.vx += fx;
            source.vy += fy;
            target.vx -= fx;
            target.vy -= fy;
        });

        entitiesArray.forEach((entity) => {
            entity.vx *= 0.88;
            entity.vy *= 0.88;
            entity.x = (entity.x || 0) + entity.vx;
            entity.y = (entity.y || 0) + entity.vy;
        });
    }

    return Array.from(entityMap.values());
};

const DataLogicGraph = ({ entities = [], relations = [] }) => {
    const containerRef = useRef(null);
    const threeContainerRef = useRef(null);
    const zoomRef = useRef(1);
    const panRef = useRef({ x: 0, y: 0 });
    const isDraggingRef = useRef(false);
    const isPanningRef = useRef(false);
    const lastMousePosRef = useRef({ x: 0, y: 0 });
    const draggedEntityRef = useRef(null);
    const layoutedEntitiesRef = useRef([]);
    const entitiesRef = useRef(entities);
    const relationsRef = useRef(relations);
    const hoveredNodeRef = useRef(null);
    const [hoveredNode, setHoveredNode] = useState(null);

    entitiesRef.current = entities;
    relationsRef.current = relations;

    const structureKey = useMemo(() => {
        const eKey = [...entities].map((e) => e.id).sort().join(',');
        const rKey = [...relations].map((r) => `${r.id}:${r.source}-${r.target}`).sort().join(',');
        return `${eKey}|${rKey}`;
    }, [entities, relations]);

    useEffect(() => {
        const mountEl = threeContainerRef.current;
        const container = containerRef.current;
        if (!mountEl || !container) return;

        setHoveredNode(null);
        hoveredNodeRef.current = null;

        const currentEntities = entitiesRef.current;
        const currentRelations = relationsRef.current;

        if (currentEntities.length > 0) {
            layoutedEntitiesRef.current = runForceLayout(currentEntities, currentRelations, 150);
            if (layoutedEntitiesRef.current.length > 0) {
                const xs = layoutedEntitiesRef.current.map((e) => e.x || 0);
                const ys = layoutedEntitiesRef.current.map((e) => e.y || 0);
                const minX = Math.min(...xs);
                const maxX = Math.max(...xs);
                const minY = Math.min(...ys);
                const maxY = Math.max(...ys);
                const centerX = (minX + maxX) / 2;
                const centerY = (minY + maxY) / 2;
                const spanX = maxX - minX || 400;
                const spanY = maxY - minY || 400;
                const maxSpan = Math.max(spanX, spanY);
                const targetZoom = Math.min(1.2, Math.max(0.04, 600 / maxSpan));
                panRef.current = { x: -centerX, y: centerY };
                zoomRef.current = targetZoom;
            }
        } else {
            layoutedEntitiesRef.current = [];
            panRef.current = { x: 0, y: 0 };
            zoomRef.current = 1;
        }

        while (mountEl.firstChild) {
            mountEl.removeChild(mountEl.firstChild);
        }

        const width = Math.max(320, mountEl.clientWidth || 800);
        const height = Math.max(320, mountEl.clientHeight || 600);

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

        const nodeGeometry = new THREE.CircleGeometry(NODE_VISUAL_RADIUS, 40);
        const nodeBorderGeometry = createCircleOutline(NODE_VISUAL_RADIUS);
        const shadowGeometry = new THREE.CircleGeometry(NODE_VISUAL_RADIUS + 2, 40);

        const nodeViews = new Map();
        const relationViews = new Map();

        const removeNodeView = (entityId) => {
            const view = nodeViews.get(entityId);
            if (!view) return;
            disposeSprite(view.label);
            view.shadow?.material?.dispose?.();
            view.fill?.material?.dispose?.();
            view.border?.material?.dispose?.();
            graphGroup.remove(view.group);
            nodeViews.delete(entityId);
        };

        const removeRelationView = (relationId) => {
            const view = relationViews.get(relationId);
            if (!view) return;
            disposeSprite(view.label);
            view.line.geometry?.dispose?.();
            view.line.material?.dispose?.();
            if (view.arrow?.line?.material) view.arrow.line.material.dispose();
            if (view.arrow?.cone?.material) view.arrow.cone.material.dispose();
            graphGroup.remove(view.line);
            graphGroup.remove(view.arrow);
            if (view.label) graphGroup.remove(view.label);
            relationViews.delete(relationId);
        };

        const ensureNodeView = (entity) => {
            const existing = nodeViews.get(entity.id);
            if (existing) return existing;

            const group = new THREE.Group();
            const baseColor = new THREE.Color(entity?.color || '#5DAEFF');
            const fillColor = baseColor.clone().lerp(new THREE.Color('#FFFFFF'), 0.84);

            const shadow = new THREE.Mesh(
                shadowGeometry,
                new THREE.MeshBasicMaterial({ color: 0x000000, transparent: true, opacity: 0.15 })
            );
            shadow.position.set(1, -1, -1);
            shadow.renderOrder = 0;
            group.add(shadow);

            const fill = new THREE.Mesh(
                nodeGeometry,
                new THREE.MeshBasicMaterial({ color: fillColor })
            );
            fill.position.set(0, 0, 0);
            fill.renderOrder = 1;
            group.add(fill);

            const border = new THREE.LineLoop(
                nodeBorderGeometry,
                new THREE.LineBasicMaterial({ color: baseColor, linewidth: 2 })
            );
            border.position.set(0, 0, 1);
            border.renderOrder = 2;
            group.add(border);

            const labelText = trimDisplayText(entity?.name || '', 14);
            const label = createTextSprite(labelText, {
                fontSize: LABEL_PRESET.nodeFontSize,
                fontWeight: 600,
                textColor: '#111111',
                textStrokeColor: 'rgba(255,255,255,0.92)',
                textStrokeWidth: 4,
                worldScale: LABEL_PRESET.nodeWorldScale,
                shadowColor: 'rgba(0,0,0,0.15)',
                shadowBlur: 3,
                shadowOffsetY: 1
            });
            if (label) {
                label.position.set(0, NODE_VISUAL_RADIUS + LABEL_PRESET.nodeOffset, 4);
                label.renderOrder = 10;
                group.add(label);
            }

            graphGroup.add(group);
            const view = { group, shadow, fill, border, label, labelText };
            nodeViews.set(entity.id, view);
            return view;
        };

        const ensureRelationView = (relation) => {
            const existing = relationViews.get(relation.id);
            if (existing) return existing;

            const geometry = new THREE.BufferGeometry();
            geometry.setAttribute('position', new THREE.Float32BufferAttribute([0, 0, 0, 0, 0, 0], 3));
            const line = new THREE.Line(
                geometry,
                new THREE.LineBasicMaterial({ color: EDGE_BASE_COLOR, transparent: true, opacity: 0.86, linewidth: 2 })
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
            arrow.renderOrder = 2;
            if (arrow.line?.material) {
                arrow.line.material.transparent = true;
                arrow.line.material.opacity = 0.75;
            }
            if (arrow.cone?.material) {
                arrow.cone.material.transparent = true;
                arrow.cone.material.opacity = 0.9;
            }

            const relationText = trimDisplayText(relation?.name || '关系', 12);
            const label = createTextSprite(relationText, {
                fontSize: LABEL_PRESET.relationFontSize,
                fontWeight: 650,
                textColor: '#111111',
                backgroundColor: '#FFFFFF',
                borderColor: '#5F9FDF',
                borderRadius: 8,
                paddingX: LABEL_PRESET.relationPaddingX,
                paddingY: LABEL_PRESET.relationPaddingY,
                worldScale: LABEL_PRESET.relationWorldScale,
                shadowColor: 'rgba(13, 38, 66, 0.22)',
                shadowBlur: 5,
                shadowOffsetY: 1
            });
            if (label) {
                label.position.set(0, 0, 5);
                label.renderOrder = 10;
            }

            graphGroup.add(line);
            graphGroup.add(arrow);
            if (label) graphGroup.add(label);

            const view = { line, arrow, label, labelText: relationText };
            relationViews.set(relation.id, view);
            return view;
        };

        const toWorldPoint = (clientX, clientY) => {
            const rect = container.getBoundingClientRect();
            const worldX = ((clientX - rect.left) / rect.width - 0.5) * rect.width / zoomRef.current - panRef.current.x;
            const worldY = -(((clientY - rect.top) / rect.height - 0.5) * rect.height / zoomRef.current - panRef.current.y);
            return { worldX, worldY, rect };
        };

        const pickEntityFromWorld = (worldX, worldY) => {
            const activeEntities = layoutedEntitiesRef.current.length > 0
                ? layoutedEntitiesRef.current
                : entitiesRef.current.map((e) => ({ ...e, x: e.x || 0, y: e.y || 0 }));

            let hit = null;
            let bestDistance = Number.POSITIVE_INFINITY;

            activeEntities.forEach((entity) => {
                const dx = worldX - (entity.x || 0);
                const dy = worldY - (entity.y || 0);
                const dist = Math.sqrt(dx * dx + dy * dy);
                if (dist <= NODE_VISUAL_RADIUS * 1.8 && dist < bestDistance) {
                    bestDistance = dist;
                    hit = entity;
                }
            });
            return hit;
        };

        const updateHover = (entity, clientX, clientY, rect) => {
            if (!entity) {
                if (hoveredNodeRef.current) {
                    hoveredNodeRef.current = null;
                    setHoveredNode(null);
                }
                return;
            }

            const tooltipWidth = 300;
            const tooltipHeight = 200;
            const next = {
                id: entity.id,
                name: String(entity.name || entity.id || '实体'),
                label: entity.primaryLabel || entity.labels?.[0] || '实体',
                rows: buildTooltipRows(entity),
                x: Math.max(10, Math.min(rect.width - tooltipWidth - 10, clientX - rect.left + 14)),
                y: Math.max(10, Math.min(rect.height - tooltipHeight - 10, clientY - rect.top + 14))
            };

            const prev = hoveredNodeRef.current;
            const movedTiny = prev && prev.id === next.id && Math.abs(prev.x - next.x) < 2 && Math.abs(prev.y - next.y) < 2;
            if (movedTiny) return;

            hoveredNodeRef.current = next;
            setHoveredNode(next);
        };

        const syncGraph = () => {
            const latestEntities = entitiesRef.current;
            const latestRelations = relationsRef.current;
            const layoutedEntities = layoutedEntitiesRef.current.length > 0
                ? layoutedEntitiesRef.current
                : latestEntities.map((e) => ({ ...e, x: e.x || 0, y: e.y || 0 }));

            const currentZoom = Math.max(0.04, Number(zoomRef.current) || 1);
            const entityMap = new Map(layoutedEntities.map((item) => [item.id, item]));
            const entityOpacityMap = new Map(latestEntities.map((e) => [e.id, e.opacity ?? 1]));

            layoutedEntities.forEach((entity) => {
                const view = ensureNodeView(entity);
                const baseColor = new THREE.Color(entity?.color || '#5DAEFF');
                const fillColor = baseColor.clone().lerp(new THREE.Color('#FFFFFF'), 0.84);
                const x = Number.isFinite(entity?.x) ? Number(entity.x) : 0;
                const y = Number.isFinite(entity?.y) ? -Number(entity.y) : 0;
                const opacity = entityOpacityMap.get(entity.id) ?? entity.opacity ?? 1;

                view.group.position.set(x, y, 0);
                view.fill.material.color.copy(fillColor);
                view.fill.material.transparent = true;
                view.fill.material.opacity = opacity;
                view.border.material.color.copy(baseColor);
                view.border.material.opacity = opacity;
                view.shadow.material.opacity = opacity < 1 ? 0 : 0.15;
                if (view.label) {
                    view.label.material.opacity = opacity;
                    view.label.visible = currentZoom >= LABEL_PRESET.nodeMinZoom;
                }
            });

            latestRelations.forEach((relation) => {
                const source = entityMap.get(relation.source);
                const target = entityMap.get(relation.target);
                if (!source || !target) return;

                const view = ensureRelationView(relation);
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
                const endX = targetTipX - dirX * ARROW_HEAD_LENGTH;
                const endY = targetTipY - dirY * ARROW_HEAD_LENGTH;

                const pos = view.line.geometry.attributes.position.array;
                pos[0] = startX;
                pos[1] = startY;
                pos[2] = 0;
                pos[3] = endX;
                pos[4] = endY;
                pos[5] = 0;
                view.line.geometry.attributes.position.needsUpdate = true;
                view.line.geometry.computeBoundingSphere();

                view.arrow.position.set(targetTipX - dirX * ARROW_LENGTH, targetTipY - dirY * ARROW_LENGTH, -3);
                view.arrow.setDirection(new THREE.Vector3(dirX, dirY, 0));
                view.arrow.setLength(ARROW_LENGTH, ARROW_HEAD_LENGTH, 5);

                const midX = (startX + endX) / 2;
                const midY = (startY + endY) / 2;
                const normalX = -dirY;
                const normalY = dirX;
                const relOpacity = relation.opacity ?? 1;
                view.line.material.transparent = true;
                view.line.material.opacity = relOpacity * 0.75;
                if (view.arrow.line?.material) view.arrow.line.material.opacity = relOpacity * 0.75;
                if (view.arrow.cone?.material) view.arrow.cone.material.opacity = relOpacity * 0.9;
                if (view.label) {
                    view.label.position.set(
                        midX + normalX * GRAPH_RELATION_LABEL_OFFSET,
                        midY + normalY * GRAPH_RELATION_LABEL_OFFSET,
                        5
                    );
                    view.label.visible = currentZoom >= LABEL_PRESET.relationMinZoom && distance >= NODE_VISUAL_RADIUS * 3.5;
                    view.label.material.opacity = relOpacity;
                }
            });
        };

        const onResize = () => {
            if (!threeContainerRef.current) return;
            const w = Math.max(320, threeContainerRef.current.clientWidth || 800);
            const h = Math.max(320, threeContainerRef.current.clientHeight || 600);
            camera.left = -w / 2;
            camera.right = w / 2;
            camera.top = h / 2;
            camera.bottom = -h / 2;
            camera.updateProjectionMatrix();
            renderer.setSize(w, h);
        };
        window.addEventListener('resize', onResize);

        const handleMouseDown = (e) => {
            const { worldX, worldY } = toWorldPoint(e.clientX, e.clientY);
            const clickedEntity = pickEntityFromWorld(worldX, worldY);

            if (clickedEntity) {
                isDraggingRef.current = true;
                draggedEntityRef.current = clickedEntity;
            } else {
                isPanningRef.current = true;
            }
            container.style.cursor = 'grabbing';
            lastMousePosRef.current = { x: e.clientX, y: e.clientY };
        };

        const handleMouseMove = (e) => {
            if (isDraggingRef.current && draggedEntityRef.current) {
                const dx = (e.clientX - lastMousePosRef.current.x) / zoomRef.current;
                const dy = -(e.clientY - lastMousePosRef.current.y) / zoomRef.current;
                draggedEntityRef.current.x = (draggedEntityRef.current.x || 0) + dx;
                draggedEntityRef.current.y = (draggedEntityRef.current.y || 0) + dy;
            } else if (isPanningRef.current) {
                const dx = e.clientX - lastMousePosRef.current.x;
                const dy = e.clientY - lastMousePosRef.current.y;
                panRef.current.x += dx / zoomRef.current;
                panRef.current.y += dy / zoomRef.current;
            }

            const { worldX, worldY, rect } = toWorldPoint(e.clientX, e.clientY);
            const hoverEntity = pickEntityFromWorld(worldX, worldY);
            if (!isDraggingRef.current && !isPanningRef.current && hoverEntity) {
                updateHover(hoverEntity, e.clientX, e.clientY, rect);
                container.style.cursor = 'pointer';
            } else {
                updateHover(null, e.clientX, e.clientY, rect);
                container.style.cursor = (isDraggingRef.current || isPanningRef.current) ? 'grabbing' : 'grab';
            }

            lastMousePosRef.current = { x: e.clientX, y: e.clientY };
        };

        const handleMouseUp = () => {
            isDraggingRef.current = false;
            isPanningRef.current = false;
            draggedEntityRef.current = null;
            container.style.cursor = 'grab';
        };

        const handleMouseLeave = () => {
            handleMouseUp();
            if (hoveredNodeRef.current) {
                hoveredNodeRef.current = null;
                setHoveredNode(null);
            }
        };

        const handleWheel = (e) => {
            e.preventDefault();
            const delta = e.deltaY > 0 ? 0.9 : 1.1;
            zoomRef.current = Math.max(0.04, Math.min(2, zoomRef.current * delta));
        };

        container.addEventListener('mousedown', handleMouseDown);
        container.addEventListener('mousemove', handleMouseMove);
        container.addEventListener('mouseup', handleMouseUp);
        container.addEventListener('mouseleave', handleMouseLeave);
        container.addEventListener('wheel', handleWheel, { passive: false });

        let frameId = 0;
        const animate = () => {
            frameId = requestAnimationFrame(animate);
            syncGraph();

            const currentZoom = Math.max(0.04, Number(zoomRef.current) || 1);
            const currentPan = panRef.current || { x: 0, y: 0 };
            worldGroup.scale.set(currentZoom, currentZoom, 1);
            worldGroup.position.set((currentPan.x || 0) * currentZoom, -(currentPan.y || 0) * currentZoom, 0);
            renderer.render(scene, camera);
        };
        animate();

        return () => {
            cancelAnimationFrame(frameId);
            window.removeEventListener('resize', onResize);

            container.removeEventListener('mousedown', handleMouseDown);
            container.removeEventListener('mousemove', handleMouseMove);
            container.removeEventListener('mouseup', handleMouseUp);
            container.removeEventListener('mouseleave', handleMouseLeave);
            container.removeEventListener('wheel', handleWheel);

            Array.from(relationViews.keys()).forEach(removeRelationView);
            Array.from(nodeViews.keys()).forEach(removeNodeView);

            nodeGeometry.dispose();
            nodeBorderGeometry.dispose();
            shadowGeometry.dispose();
            minorGeometry.dispose();
            majorGeometry.dispose();
            minorGrid.material.dispose();
            majorGrid.material.dispose();

            renderer.dispose();
            layoutedEntitiesRef.current = [];

            while (mountEl.firstChild) {
                mountEl.removeChild(mountEl.firstChild);
            }

            hoveredNodeRef.current = null;
            setHoveredNode(null);
        };
    }, [structureKey]);

    return (
        <div ref={containerRef} className="data-logic-graph-container">
            <div ref={threeContainerRef} className="data-logic-graph-canvas" />
            {hoveredNode && (
                <div
                    className="graph-node-tooltip"
                    style={{ left: `${hoveredNode.x}px`, top: `${hoveredNode.y}px` }}
                >
                    <div className="graph-node-tooltip-title">{hoveredNode.name}</div>
                    <div className="graph-node-tooltip-label">{hoveredNode.label}</div>
                    {hoveredNode.rows.length === 0 ? (
                        <div className="graph-node-tooltip-empty">暂无属性信息</div>
                    ) : (
                        <div className="graph-node-tooltip-list">
                            {hoveredNode.rows.map((row) => (
                                <div key={`${hoveredNode.id}-${row.key}`} className="graph-node-tooltip-row">
                                    <span className="graph-node-tooltip-key">{row.key}</span>
                                    <span className="graph-node-tooltip-value">{row.value}</span>
                                </div>
                            ))}
                        </div>
                    )}
                </div>
            )}
        </div>
    );
};

export default DataLogicGraph;
