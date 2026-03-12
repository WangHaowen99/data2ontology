import React, { useState } from 'react';
import {
    Button,
    Dialog,
    DialogBody,
    DialogFooter,
    InputGroup,
    Intent,
    Tag,
    Tabs,
    Tab,
    Card,
    Callout,
    Elevation,
    HTMLTable,
    FormGroup,
    TextArea,
    Icon,
    Menu,
    MenuItem,
    Popover,
    Position
} from '@blueprintjs/core';
import { showAppToast } from '../utils/appToaster';
import { API_BASE_URL, authFetch } from '../config/api';
import './RagKnowledgeBase.css';


const SettingsPanel = ({ activeKb, activeKbId, embeddingModels, setKnowledgeBases, fetchDocs, embTestLoading, setEmbTestLoading, embTestResult, setEmbTestResult }) => {
    // Use local state for explicit save button
    const [localKb, setLocalKb] = React.useState(activeKb);
    const [isSaving, setIsSaving] = React.useState(false);

    // Reset local state when active KB changes
    React.useEffect(() => {
        if (activeKb) {
            setLocalKb({
                ...activeKb,
                chunkSize: activeKb.chunk_size,
                chunkOverlap: activeKb.chunk_overlap,
                parseStrategy: activeKb.parse_strategy,
                topK: activeKb.top_k,
                similarityThreshold: activeKb.similarity_threshold
            });
        }
    }, [activeKbId, activeKb]);

    const handleLocalUpdate = (field, value) => {
        setLocalKb(prev => ({ ...prev, [field]: value }));
    };

    const handleSaveSettings = async () => {
        if (!localKb) return;

        const modelChanged = localKb.model !== activeKb.model;
        if (modelChanged) {
            const confirm = window.confirm("⚠️ 警告：您修改了 Embedding 模型。\n\n这将导致该知识库下已解析的文档分块失效，现有文档的状态将变更为 [待处理]，需要您重新点击 [向量化]（或者重新上传）才能使用新模型。\n\n是否确认保存并应用新模型？");
            if (!confirm) return;
        }

        setIsSaving(true);
        const payload = {
            name: localKb.name,
            description: localKb.description,
            model: localKb.model,
            chunk_size: localKb.chunkSize || 500,
            chunk_overlap: localKb.chunkOverlap || 50,
            parse_strategy: localKb.parseStrategy || 'auto',
            top_k: localKb.topK || 5,
            similarity_threshold: localKb.similarityThreshold || 0.75
        };

        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${activeKbId}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            if (res.ok) {
                const updatedKb = await res.json();
                // Update global state
                setKnowledgeBases(prev => prev.map(kb => kb.id === activeKbId ? updatedKb : kb));
                showAppToast({ message: '配置已成功保存', intent: Intent.SUCCESS });

                if (modelChanged) {
                    // Refresh docs list to see "needs_processing" status
                    fetchDocs(activeKbId);
                }
            } else {
                showAppToast({ message: '保存失败', intent: Intent.DANGER });
            }
        } catch (e) {
            console.error('Failed to save KB settings:', e);
            showAppToast({ message: '网络错误', intent: Intent.DANGER });
        }
        setIsSaving(false);
    };

    if (!localKb) return null;
    const selectedModel = embeddingModels.find(m => m.model_id === localKb.model);

    const handleTestConnection = async () => {
        setEmbTestLoading(true);
        setEmbTestResult(null);
        const start = Date.now();
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/test-embedding`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ model_id: localKb.model })
            });
            const elapsed = Date.now() - start;
            const data = await res.json();
            if (res.ok && data.success) {
                setEmbTestResult({ ok: true, latency: elapsed, dim: data.dimension });
            } else {
                setEmbTestResult({ ok: false, error: data.error || '未知错误' });
            }
        } catch (e) {
            setEmbTestResult({ ok: false, error: e.message });
        }
        setEmbTestLoading(false);
    };

    // Check if there are unsaved changes
    const hasChanges = JSON.stringify({
        name: localKb.name,
        description: localKb.description,
        model: localKb.model,
        chunkSize: localKb.chunkSize,
        chunkOverlap: localKb.chunkOverlap,
        parseStrategy: localKb.parseStrategy,
        topK: localKb.topK,
        similarityThreshold: localKb.similarityThreshold
    }) !== JSON.stringify({
        name: activeKb.name,
        description: activeKb.description,
        model: activeKb.model,
        chunkSize: activeKb.chunk_size,
        chunkOverlap: activeKb.chunk_overlap,
        parseStrategy: activeKb.parse_strategy,
        topK: activeKb.top_k,
        similarityThreshold: activeKb.similarity_threshold
    });

    return (
        <div className="rag-panel rag-settings-panel">
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 16 }}>
                <h4 style={{ margin: 0 }}>知识库参数</h4>
                <Button
                    intent={hasChanges ? Intent.PRIMARY : Intent.NONE}
                    icon="saved"
                    disabled={!hasChanges}
                    loading={isSaving}
                    onClick={handleSaveSettings}
                >
                    保存修改
                </Button>
            </div>

            <FormGroup label="知识库名称">
                <InputGroup value={localKb.name} onChange={e => handleLocalUpdate('name', e.target.value)} />
            </FormGroup>
            <FormGroup label="描述">
                <TextArea value={localKb.description} onChange={e => handleLocalUpdate('description', e.target.value)} fill />
            </FormGroup>
            <FormGroup label="Embedding 模型" helperText={embeddingModels.length === 0 ? '⚠️ 请在服务器 rag_models.yaml 中配置可用模型' : ''}>
                <div className="bp5-select bp5-fill">
                    <select value={localKb.model} onChange={e => handleLocalUpdate('model', e.target.value)}>
                        {embeddingModels.map(m => (
                            <option key={m.model_id} value={m.model_id} title={m.description}>
                                {m.name}
                            </option>
                        ))}
                        {embeddingModels.length === 0 && (
                            <option value={localKb.model}>{localKb.model} (当前值)</option>
                        )}
                        {embeddingModels.length > 0 && !embeddingModels.find(m => m.model_id === localKb.model) && (
                            <option value={localKb.model}>{localKb.model} (未配置的旧模型)</option>
                        )}
                    </select>
                </div>
            </FormGroup>

            {/* Connection Test */}
            <Card style={{ marginBottom: 16, padding: 12, background: '#f5f8fa', border: '1px solid #e1e8ed' }}>
                <div style={{ marginBottom: 8, fontWeight: 600, fontSize: 13 }}>🔌 Embedding 接口测试</div>
                {selectedModel ? (
                    <>
                        <div style={{ fontSize: 12, color: '#5c7080', marginBottom: 8 }}>
                            {selectedModel.api_url && <span style={{ marginRight: 12 }}>🔑 API URL：<code>{selectedModel.api_url}</code></span>}
                            <span>🧠 模型：<code>{selectedModel.model_id}</code></span>
                        </div>
                        <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
                            <Button
                                icon="satellite"
                                intent={Intent.PRIMARY}
                                loading={embTestLoading}
                                onClick={handleTestConnection}
                                small
                            >测试连接</Button>
                            {embTestResult && (
                                embTestResult.ok
                                    ? <Tag intent={Intent.SUCCESS} icon="tick">✅ 连接成功 · {embTestResult.latency}ms · 向量维度: {embTestResult.dim}</Tag>
                                    : <Tag intent={Intent.DANGER} icon="cross">❌ {embTestResult.error}</Tag>
                            )}
                        </div>
                    </>
                ) : (
                    <div style={{ color: '#888', fontSize: 12 }}>请先选择一个 Embedding 模型。</div>
                )}
            </Card>

            <FormGroup label="解析策略" helperText="文档的提取与解析方式">
                <div className="bp5-select bp5-fill">
                    <select value={localKb.parseStrategy || 'auto'} onChange={e => handleLocalUpdate('parseStrategy', e.target.value)}>
                        <option value="auto">自动 (推荐)</option>
                        <option value="fast">快速解析 (纯文本抄取)</option>
                        <option value="ocr">高精度 OCR 解析 (适合扫描件)</option>
                    </select>
                </div>
            </FormGroup>
            <FormGroup label="分块大小 (Tokens)" helperText="每个文档块的最大 Token 长度">
                <InputGroup type="number" value={localKb.chunkSize || 500} onChange={e => handleLocalUpdate('chunkSize', Number(e.target.value))} />
            </FormGroup>
            <FormGroup label="分块重叠长度 (Tokens)" helperText="相邻文档块之间的重叠 Token 长度">
                <InputGroup type="number" value={localKb.chunkOverlap || 50} onChange={e => handleLocalUpdate('chunkOverlap', Number(e.target.value))} />
            </FormGroup>
            <FormGroup label="检索 Top-K" helperText="每次检索召回的最高相关片段数量">
                <InputGroup type="number" value={localKb.topK || 5} onChange={e => handleLocalUpdate('topK', Number(e.target.value))} />
            </FormGroup>
            <FormGroup label="相似度阈值" helperText="低于此分数的片段将被丢弃 (0-1)">
                <InputGroup type="number" step="0.05" value={localKb.similarityThreshold || 0.75} onChange={e => handleLocalUpdate('similarityThreshold', Number(e.target.value))} />
            </FormGroup>
            {hasChanges && (
                <div style={{ marginTop: '20px', color: '#d9822b', fontWeight: 500 }}>
                    <Icon icon="warning-sign" /> 您有未保存的修改，请点击右上方的“保存修改”按钮。
                </div>
            )}
        </div>
    );
};

const RagKnowledgeBase = () => {
    // --- State for Knowledge Bases ---
    const [knowledgeBases, setKnowledgeBases] = useState([]);
    const [activeKbId, setActiveKbId] = useState(null);
    const [activeTabId, setActiveTabId] = useState('docs');

    // --- State for Create/Edit KB Dialog ---
    const [isKbDialogOpen, setIsKbDialogOpen] = useState(false);
    const [editingKb, setEditingKb] = useState(null);
    const [kbFormData, setKbFormData] = useState({
        name: '', description: '', model: 'BAAI/bge-m3',
        chunkSize: 500, chunkOverlap: 50, parseStrategy: 'auto'
    });

    // --- Fetch KBs on mount ---
    const [embeddingModels, setEmbeddingModels] = React.useState([]);
    const [embTestResult, setEmbTestResult] = React.useState(null);
    const [embTestLoading, setEmbTestLoading] = React.useState(false);
    React.useEffect(() => {
        fetchKbs();
        fetchEmbeddingModels();
    }, []);

    const fetchEmbeddingModels = async () => {
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/embedding-models`);
            if (res.ok) {
                const data = await res.json();
                setEmbeddingModels(data.models || []);
            }
        } catch (e) { console.error('Failed to fetch embedding models:', e); }
    };

    const fetchKbs = async () => {
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases`);
            if (res.ok) {
                const data = await res.json();
                setKnowledgeBases(data.knowledge_bases || []);
                if (data.knowledge_bases?.length > 0 && !activeKbId) {
                    setActiveKbId(data.knowledge_bases[0].id);
                }
            }
        } catch (e) {
            console.error('Failed to fetch KBs:', e);
        }
    };

    // --- State for Documents ---
    const [documents, setDocuments] = useState({
        1: [
            { id: 101, name: 'Q4_Financial_Report.pdf', size: '2.4 MB', status: 'completed', chunks: 145 },
            { id: 102, name: 'Employee_Handbook.docx', size: '1.2 MB', status: 'completed', chunks: 89 }
        ]
    });
    const [isUploadDialogOpen, setIsUploadDialogOpen] = useState(false);
    const [selectedFiles, setSelectedFiles] = useState([]);



    // --- Fetch docs when active Kb changes ---
    React.useEffect(() => {
        if (activeKbId) {
            fetchDocs(activeKbId);
        }
    }, [activeKbId]);

    const fetchDocs = async (kbId) => {
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${kbId}/documents`);
            if (res.ok) {
                const data = await res.json();
                setDocuments(prev => ({ ...prev, [kbId]: data.documents || [] }));
            }
        } catch (e) {
            console.error('Failed to fetch docs:', e);
        }
    };

    const activeKb = knowledgeBases.find(kb => kb.id === activeKbId);
    const activeDocs = documents[activeKbId] || [];

    // --- Handlers for KB ---
    const handleAddKb = () => {
        setEditingKb(null);
        setKbFormData({ name: '', description: '', model: 'BAAI/bge-m3' });
        setIsKbDialogOpen(true);
    };

    const handleEditKb = (kb) => {
        setEditingKb(kb);
        setKbFormData({
            name: kb.name,
            description: kb.description,
            model: kb.model,
            chunkSize: kb.chunkSize || 500,
            chunkOverlap: kb.chunkOverlap || 50,
            parseStrategy: kb.parseStrategy || 'auto'
        });
        setIsKbDialogOpen(true);
    };

    const handleDeleteKb = async (id) => {
        if (window.confirm('确定要删除这个知识库吗？')) {
            try {
                const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${id}`, { method: 'DELETE' });
                if (res.ok) {
                    setKnowledgeBases(prev => prev.filter(kb => kb.id !== id));
                    if (activeKbId === id) setActiveKbId(knowledgeBases[0]?.id || null);
                    showAppToast({ message: '知识库已删除', intent: Intent.SUCCESS });
                }
            } catch (e) {
                showAppToast({ message: '删除失败', intent: Intent.DANGER });
            }
        }
    };

    const handleSaveKb = async () => {
        if (!kbFormData.name.trim()) {
            showAppToast({ message: '知识库名称不能为空', intent: Intent.WARNING });
            return;
        }

        try {
            const method = editingKb ? 'PUT' : 'POST';
            const url = editingKb
                ? `${API_BASE_URL}/api/rag/knowledge-bases/${editingKb.id}`
                : `${API_BASE_URL}/api/rag/knowledge-bases`;

            const res = await authFetch(url, {
                method,
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(kbFormData)
            });

            if (res.ok) {
                const updatedKb = await res.json();
                if (editingKb) {
                    setKnowledgeBases(prev => prev.map(kb => kb.id === editingKb.id ? updatedKb : kb));
                    showAppToast({ message: '知识库已更新', intent: Intent.SUCCESS });
                } else {
                    setKnowledgeBases(prev => [updatedKb, ...prev]);
                    setActiveKbId(updatedKb.id);
                    showAppToast({ message: '知识库已创建', intent: Intent.SUCCESS });
                }
                setIsKbDialogOpen(false);
            } else {
                showAppToast({ message: '保存失败', intent: Intent.DANGER });
            }
        } catch (e) {
            showAppToast({ message: '网络错误', intent: Intent.DANGER });
        }
    };

    // --- Handlers for Documents ---
    const handleFileChange = (e) => {
        if (e.target.files && e.target.files.length > 0) {
            setSelectedFiles(Array.from(e.target.files));
        }
    };

    const handleUploadDocuments = async () => {
        if (selectedFiles.length === 0) return;

        const newDocs = selectedFiles.map((file, index) => ({
            id: 'temp-' + Date.now() + index,
            name: file.name,
            size: (file.size / 1024 / 1024).toFixed(2) + ' MB',
            status: 'processing',
            chunks: 0
        }));

        setDocuments(prev => ({
            ...prev,
            [activeKbId]: [...newDocs, ...(prev[activeKbId] || [])]
        }));
        setIsUploadDialogOpen(false);
        showAppToast({ message: `正在上传和处理 ${selectedFiles.length} 个文档...`, intent: Intent.PRIMARY });

        for (const file of selectedFiles) {
            const formData = new FormData();
            formData.append('file', file);

            try {
                const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${activeKbId}/documents`, {
                    method: 'POST',
                    body: formData
                });
                if (res.ok) {
                    // re-fetch documents silently to update state
                    fetchDocs(activeKbId);
                    fetchKbs();
                }
            } catch (e) {
                console.error("Failed to upload", file.name, e);
            }
        }

        setSelectedFiles([]);
        showAppToast({ message: `文档处理完成`, intent: Intent.SUCCESS });
    };

    const handleReprocessDoc = async (docId) => {
        showAppToast({ message: '开始重新向量化文档...', intent: Intent.PRIMARY });
        // Set document state to processing immediately for visual feedback
        setDocuments(prev => ({
            ...prev,
            [activeKbId]: prev[activeKbId].map(d => d.id === docId ? { ...d, status: 'processing', chunks: 0 } : d)
        }));

        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/documents/${docId}/reprocess`, { method: 'POST' });
            if (res.ok) {
                showAppToast({ message: '重处理完成', intent: Intent.SUCCESS });
                fetchDocs(activeKbId); // Refresh to get final status and chunk count
            } else {
                const err = await res.json();
                showAppToast({ message: `重处理失败: ${err.detail || '未知错误'}`, intent: Intent.DANGER });
                fetchDocs(activeKbId); // Revert status
            }
        } catch (e) {
            showAppToast({ message: '请求失败', intent: Intent.DANGER });
            fetchDocs(activeKbId); // Revert status
        }
    };

    const handleDeleteDoc = async (docId) => {
        if (window.confirm('确定要删除此文档吗？')) {
            try {
                const res = await authFetch(`${API_BASE_URL}/api/rag/documents/${docId}`, { method: 'DELETE' });
                if (res.ok) {
                    setDocuments(prev => ({
                        ...prev,
                        [activeKbId]: prev[activeKbId].filter(d => d.id !== docId)
                    }));
                    setKnowledgeBases(prev => prev.map(kb => kb.id === activeKbId ? { ...kb, doc_count: Math.max(0, (kb.doc_count || 0) - 1) } : kb));
                    showAppToast({ message: '文档已删除', intent: Intent.SUCCESS });
                }
            } catch (e) {
                showAppToast({ message: '删除失败', intent: Intent.DANGER });
            }
        }
    };



    // --- MCP Service State ---
    const [mcpStatus, setMcpStatus] = React.useState({ published: false, service: null });
    const [mcpForm, setMcpForm] = React.useState({ name: '', description: '' });
    const [mcpLoading, setMcpLoading] = React.useState(false);

    React.useEffect(() => {
        if (activeKbId) {
            fetchMcpStatus(activeKbId);
        }
    }, [activeKbId]);

    const fetchMcpStatus = async (kbId) => {
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${kbId}/mcp`);
            if (res.ok) {
                const data = await res.json();
                setMcpStatus(data);
                if (!data.published && activeKb) {
                    setMcpForm({ name: activeKb.name, description: activeKb.description || '' });
                }
            }
        } catch (e) { console.error('fetchMcpStatus error', e); }
    };

    const handlePublishMcp = async () => {
        if (!mcpForm.name.trim()) {
            showAppToast({ message: '服务名称不能为空', intent: Intent.WARNING });
            return;
        }
        setMcpLoading(true);
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${activeKbId}/mcp`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(mcpForm)
            });
            if (res.ok) {
                const data = await res.json();
                setMcpStatus({ published: true, service: data });
                showAppToast({ message: 'MCP 服务已发布', intent: Intent.SUCCESS });
            } else {
                showAppToast({ message: '发布失败', intent: Intent.DANGER });
            }
        } catch (e) {
            showAppToast({ message: '网络错误', intent: Intent.DANGER });
        }
        setMcpLoading(false);
    };

    const handleUnpublishMcp = async () => {
        setMcpLoading(true);
        try {
            const res = await authFetch(`${API_BASE_URL}/api/rag/knowledge-bases/${activeKbId}/mcp`, { method: 'DELETE' });
            if (res.ok) {
                setMcpStatus({ published: false, service: null });
                showAppToast({ message: 'MCP 服务已下线', intent: Intent.SUCCESS });
            }
        } catch (e) {
            showAppToast({ message: '操作失败', intent: Intent.DANGER });
        }
        setMcpLoading(false);
    };

    return (
        <div className="rag-layout">
            {/* Left Sidebar for Knowledge Bases */}
            <div className="rag-sidebar">
                <div className="rag-sidebar-header">
                    <h3>知识库列表</h3>
                    <Button icon="add" minimal intent={Intent.PRIMARY} onClick={handleAddKb} />
                </div>
                <div className="rag-kb-list">
                    {knowledgeBases.map(kb => (
                        <div
                            key={kb.id}
                            className={`rag-kb-item ${kb.id === activeKbId ? 'active' : ''}`}
                            onClick={() => setActiveKbId(kb.id)}
                        >
                            <div className="rag-kb-info">
                                <strong>{kb.name}</strong>
                                <span className="rag-kb-meta">{kb.doc_count || 0} 个文档</span>
                            </div>
                            <div onClick={(e) => e.stopPropagation()} style={{ flexShrink: 0 }}>
                                <Popover
                                    content={
                                        <Menu>
                                            <MenuItem icon="edit" text="编辑" onClick={() => handleEditKb(kb)} />
                                            <MenuItem icon="trash" text="删除" intent={Intent.DANGER} onClick={() => handleDeleteKb(kb.id)} />
                                        </Menu>
                                    }
                                    position={Position.BOTTOM_RIGHT}
                                    usePortal
                                >
                                    <Button icon="more" minimal />
                                </Popover>
                            </div>
                        </div>
                    ))}
                    {knowledgeBases.length === 0 && (
                        <div className="rag-empty-sidebar">暂无知识库</div>
                    )}
                </div>
            </div>

            {/* Right main content area */}
            <div className="rag-main">
                {activeKb ? (
                    <Card className="rag-main-card" elevation={Elevation.ZERO}>
                        <div className="rag-main-header">
                            <h2>{activeKb.name}</h2>
                            <p className="rag-kb-desc">{activeKb.description || '暂无描述'}</p>
                        </div>

                        <Tabs id="rag-tabs" onChange={setActiveTabId} selectedTabId={activeTabId} animate>
                            <Tab id="docs" title="文档管理" panel={
                                <div className="rag-panel">
                                    <div className="rag-panel-toolbar">
                                        <Button icon="import" intent={Intent.PRIMARY} onClick={() => setIsUploadDialogOpen(true)}>
                                            批量导入文档
                                        </Button>
                                    </div>
                                    <HTMLTable interactive className="rag-table">
                                        <thead>
                                            <tr>
                                                <th>文档名称</th>
                                                <th>大小</th>
                                                <th>分块数</th>
                                                <th>状态</th>
                                                <th>操作</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            {activeDocs.map(doc => (
                                                <tr key={doc.id}>
                                                    <td>{doc.name}</td>
                                                    <td>{doc.size}</td>
                                                    <td>{doc.chunks}</td>
                                                    <td>
                                                        <Tag intent={
                                                            doc.status === 'completed' ? Intent.SUCCESS :
                                                                (doc.status === 'needs_processing' ? Intent.DANGER : Intent.WARNING)
                                                        }>
                                                            {doc.status === 'completed' ? '已向量化' :
                                                                (doc.status === 'needs_processing' ? '已失效 (需重新向量化)' : '处理中...')}
                                                        </Tag>
                                                    </td>
                                                    <td>
                                                        {doc.status === 'needs_processing' && (
                                                            <Button
                                                                icon="refresh"
                                                                outline
                                                                small
                                                                intent={Intent.PRIMARY}
                                                                onClick={() => handleReprocessDoc(doc.id)}
                                                                style={{ marginRight: 8 }}
                                                            >重新向量化</Button>
                                                        )}
                                                        <Button icon="trash" minimal intent={Intent.DANGER} onClick={() => handleDeleteDoc(doc.id)} />
                                                    </td>
                                                </tr>
                                            ))}
                                            {activeDocs.length === 0 && (
                                                <tr>
                                                    <td colSpan="5" style={{ textAlign: 'center', color: '#888' }}>暂无文档，请点击上方按钮导入。</td>
                                                </tr>
                                            )}
                                        </tbody>
                                    </HTMLTable>
                                </div>
                            } />

                            <Tab id="settings" title="配置与参数" panel={


                                <SettingsPanel


                                    activeKb={activeKb}


                                    activeKbId={activeKbId}


                                    embeddingModels={embeddingModels}


                                    setKnowledgeBases={setKnowledgeBases}


                                    fetchDocs={fetchDocs}


                                    embTestLoading={embTestLoading}


                                    setEmbTestLoading={setEmbTestLoading}


                                    embTestResult={embTestResult}


                                    setEmbTestResult={setEmbTestResult}


                                />


                            } />

                            <Tab id="mcp" title="MCP 服务" panel={
                                <div className="rag-panel" style={{ padding: '16px' }}>
                                    {mcpStatus.published ? (
                                        <>
                                            <Callout intent={Intent.SUCCESS} icon="tick-circle" title="MCP 服务运行中"
                                                style={{ marginBottom: 20 }}>
                                                智能体可通过以下地址访问该知识库。
                                            </Callout>

                                            <FormGroup label="MCP 服务名称">
                                                <InputGroup value={mcpStatus.service?.name} readOnly />
                                            </FormGroup>
                                            <FormGroup label="MCP 服务地址">
                                                <div style={{ display: 'flex', gap: 8 }}>
                                                    <InputGroup
                                                        value={`${API_BASE_URL}/api/rag/mcp/${mcpStatus.service?.token}`}
                                                        readOnly fill
                                                        style={{ fontFamily: 'monospace', fontSize: 13 }}
                                                    />
                                                    <Button icon="clipboard" onClick={() => {
                                                        navigator.clipboard.writeText(`${API_BASE_URL}/api/rag/mcp/${mcpStatus.service?.token}`);
                                                        showAppToast({ message: '地址已复制', intent: Intent.SUCCESS });
                                                    }}>复制</Button>
                                                </div>
                                            </FormGroup>

                                            <FormGroup label="Claude Desktop / Cursor 配置">
                                                <div style={{ position: 'relative' }}>
                                                    <TextArea
                                                        fill readOnly rows={8}
                                                        style={{ fontFamily: 'monospace', fontSize: 12 }}
                                                        value={JSON.stringify({
                                                            mcpServers: {
                                                                [mcpStatus.service?.name || 'rag-kb']: {
                                                                    url: `${API_BASE_URL}/api/rag/mcp/${mcpStatus.service?.token}`,
                                                                    transport: 'http'
                                                                }
                                                            }
                                                        }, null, 2)}
                                                    />
                                                    <Button
                                                        icon="clipboard" small
                                                        style={{ position: 'absolute', top: 8, right: 8 }}
                                                        onClick={() => {
                                                            const cfg = JSON.stringify({
                                                                mcpServers: {
                                                                    [mcpStatus.service?.name || 'rag-kb']: {
                                                                        url: `${API_BASE_URL}/api/rag/mcp/${mcpStatus.service?.token}`,
                                                                        transport: 'http'
                                                                    }
                                                                }
                                                            }, null, 2);
                                                            navigator.clipboard.writeText(cfg);
                                                            showAppToast({ message: '配置已复制', intent: Intent.SUCCESS });
                                                        }}
                                                    >复制</Button>
                                                </div>
                                            </FormGroup>

                                            <Button
                                                icon="power"
                                                intent={Intent.DANGER}
                                                loading={mcpLoading}
                                                onClick={handleUnpublishMcp}
                                            >下线 MCP 服务</Button>
                                        </>
                                    ) : (
                                        <>
                                            <Callout intent={Intent.WARNING} icon="offline" title="尚未发布"
                                                style={{ marginBottom: 20 }}>
                                                将此知识库发布为 MCP 服务，外部 AI 工具即可通过标准 MCP 协议接入并进行语义检索。
                                            </Callout>
                                            <FormGroup label="服务名称" helperText="将显示在 MCP 客户端的工具列表中">
                                                <InputGroup
                                                    value={mcpForm.name}
                                                    onChange={e => setMcpForm({ ...mcpForm, name: e.target.value })}
                                                    placeholder="输入 MCP 服务名称"
                                                />
                                            </FormGroup>
                                            <FormGroup label="服务描述" helperText="向 AI 客户端说明该知识库的内容和用途">
                                                <TextArea
                                                    value={mcpForm.description}
                                                    onChange={e => setMcpForm({ ...mcpForm, description: e.target.value })}
                                                    fill rows={3}
                                                    placeholder="例如：这是公司产品文档知识库，包含 API 手册、设计规范等内容。"
                                                />
                                            </FormGroup>
                                            <Button
                                                icon="globe-network"
                                                intent={Intent.PRIMARY}
                                                loading={mcpLoading}
                                                onClick={handlePublishMcp}
                                            >一键发布 MCP 服务</Button>
                                        </>
                                    )}
                                </div>
                            } />

                        </Tabs>
                    </Card>
                ) : (
                    <div className="rag-empty-main">
                        请在左侧选择或创建一个知识库
                    </div>
                )}
            </div>

            {/* Create/Edit KB Dialog */}
            <Dialog isOpen={isKbDialogOpen} onClose={() => setIsKbDialogOpen(false)} title={editingKb ? '编辑知识库' : '创建知识库'}>
                <DialogBody>
                    <FormGroup label="知识库名称">
                        <InputGroup
                            value={kbFormData.name}
                            onChange={e => setKbFormData({ ...kbFormData, name: e.target.value })}
                            placeholder="例如：开发文档库"
                        />
                    </FormGroup>
                    <FormGroup label="描述">
                        <TextArea
                            value={kbFormData.description}
                            onChange={e => setKbFormData({ ...kbFormData, description: e.target.value })}
                            fill
                            placeholder="简要描述知识库的用途和主要内容"
                        />
                    </FormGroup>
                    <FormGroup label="Embedding 模型" helperText={embeddingModels.length === 0 ? "⚠️ 服务器端未配置可用模型，请编辑 rag_models.yaml" : ""}>
                        <div className="bp5-select bp5-fill">
                            <select
                                value={kbFormData.model}
                                onChange={e => setKbFormData({ ...kbFormData, model: e.target.value })}
                            >
                                {embeddingModels.map(m => (
                                    <option key={m.model_id} value={m.model_id} title={m.description}>
                                        {m.name}
                                    </option>
                                ))}
                                {embeddingModels.length === 0 && (
                                    <option value={kbFormData.model}>{kbFormData.model} (当前值)</option>
                                )}
                            </select>
                        </div>
                    </FormGroup>
                    <FormGroup label="解析策略">
                        <div className="bp5-select bp5-fill">
                            <select
                                value={kbFormData.parseStrategy}
                                onChange={e => setKbFormData({ ...kbFormData, parseStrategy: e.target.value })}
                            >
                                <option value="auto">自动 (推荐)</option>
                                <option value="fast">快速解析 (纯文本抽取)</option>
                                <option value="ocr">高精度 OCR 解析 (适合扫描件)</option>
                            </select>
                        </div>
                    </FormGroup>
                    <div style={{ display: 'flex', gap: '16px' }}>
                        <FormGroup label="分块大小 (Tokens)" style={{ flex: 1 }}>
                            <InputGroup
                                type="number"
                                value={kbFormData.chunkSize}
                                onChange={e => setKbFormData({ ...kbFormData, chunkSize: Number(e.target.value) })}
                            />
                        </FormGroup>
                        <FormGroup label="分块重叠长度 (Tokens)" style={{ flex: 1 }}>
                            <InputGroup
                                type="number"
                                value={kbFormData.chunkOverlap}
                                onChange={e => setKbFormData({ ...kbFormData, chunkOverlap: Number(e.target.value) })}
                            />
                        </FormGroup>
                    </div>
                </DialogBody>
                <DialogFooter actions={
                    <>
                        <Button onClick={() => setIsKbDialogOpen(false)}>取消</Button>
                        <Button intent={Intent.PRIMARY} onClick={handleSaveKb}>保存</Button>
                    </>
                } />
            </Dialog>

            {/* Document Upload Dialog */}
            <Dialog
                isOpen={isUploadDialogOpen}
                onClose={() => setIsUploadDialogOpen(false)}
                title="批量导入文档"
                style={{ width: '500px' }}
            >
                <DialogBody>
                    <div className="rag-upload-area">
                        <Icon icon="cloud-upload" size={48} color="#888" />
                        <p>点击选择文件或将文件拖拽到此处</p>
                        <p style={{ fontSize: '12px', color: '#666' }}>支持 .txt, .pdf, .docx, .md 等格式，可多选</p>
                        <input
                            type="file"
                            multiple
                            onChange={handleFileChange}
                            style={{ display: 'none' }}
                            id="rag-file-input"
                        />
                        <Button onClick={() => document.getElementById('rag-file-input').click()}>
                            选择文件
                        </Button>
                    </div>
                    {selectedFiles.length > 0 && (
                        <div className="rag-selected-files">
                            <h5>已选择文件 ({selectedFiles.length})：</h5>
                            <ul>
                                {selectedFiles.map((f, i) => (
                                    <li key={i}>{f.name} ({(f.size / 1024).toFixed(1)} KB)</li>
                                ))}
                            </ul>
                        </div>
                    )}
                </DialogBody>
                <DialogFooter actions={
                    <>
                        <Button onClick={() => setIsUploadDialogOpen(false)}>取消</Button>
                        <Button intent={Intent.PRIMARY} disabled={selectedFiles.length === 0} onClick={handleUploadDocuments}>
                            开始导入并向量化
                        </Button>
                    </>
                } />
            </Dialog>
        </div>
    );
};

export default RagKnowledgeBase;
