import React, { useEffect, useState } from 'react';
import {
    Button,
    Menu,
    MenuItem,
    Dialog,
    DialogBody,
    DialogFooter,
    InputGroup,
    Intent,
    Tag
} from '@blueprintjs/core';
import { useNavigate, useLocation } from 'react-router-dom';
import './Sidebar.css';
import knowledgeGraphIcon from '../icons/knowledge-graph.png';
import competencyIcon from '../icons/competency.png';
import importDataIcon from '../icons/import-data.png';
import importSelectionIcon from '../icons/import-selection.png';
import modelingIcon from '../icons/modeling.png';
import instantiationIcon from '../icons/instantiation.png';
import fileMarkdownIcon from '../icons/file-markdown.png';
import { showAppToast } from '../utils/appToaster';
import { MODEL_API_CONFIG_OPEN_EVENT } from '../utils/modelApiConfigGuard';
import { API_BASE_URL, authFetch } from '../config/api';

const brandIconStyle = {
    width: '22px',
    height: '22px',
    flexShrink: 0,
    backgroundColor: 'var(--accent-strong)',
    WebkitMask: `url(${knowledgeGraphIcon}) center / contain no-repeat`,
    mask: `url(${knowledgeGraphIcon}) center / contain no-repeat`
};

const makeSidebarMenuIcon = (iconUrl) => (
    <span
        className="sidebar-menu-mask-icon"
        style={{
            backgroundColor: 'var(--accent-strong)',
            WebkitMask: `url(${iconUrl}) center / contain no-repeat`,
            mask: `url(${iconUrl}) center / contain no-repeat`,
        }}
        aria-hidden="true"
    />
);

const readErrorDetail = async (resp) => {
    if (!resp) return '';
    try {
        const data = await resp.clone().json();
        if (typeof data?.detail === 'string' && data.detail.trim()) {
            return data.detail.trim();
        }
    } catch (_err) {
        // ignore
    }
    try {
        const text = String(await resp.text()).trim();
        return text;
    } catch (_err) {
        return '';
    }
};

const Sidebar = () => {
    const navigate = useNavigate();
    const location = useLocation();
    const [isCollapsed, setIsCollapsed] = useState(false);
    const modelApiHintText = '模型API配置包括url、apikey、modelname等。确认配置后可以替换后端预定义的模型API配置';

    const [workspaces, setWorkspaces] = useState([]);
    const [activeWorkspaceId, setActiveWorkspaceId] = useState('');
    const [workspaceDialogOpen, setWorkspaceDialogOpen] = useState(false);
    const [newWorkspaceName, setNewWorkspaceName] = useState('');
    const [ontologyMenuExpanded, setOntologyMenuExpanded] = useState(true);
    const [modelApiDialogOpen, setModelApiDialogOpen] = useState(false);
    const [modelApiLoading, setModelApiLoading] = useState(false);
    const [modelApiSaving, setModelApiSaving] = useState(false);
    const [modelApiForm, setModelApiForm] = useState({
        base_url: '',
        api_key: '',
        model_name: ''
    });

    const handleNavigate = (path) => {
        navigate(path);
    };

    const toggleCollapse = () => {
        setIsCollapsed(!isCollapsed);
    };

    const isOntologyFlowActive =
        location.pathname === '/competency' ||
        location.pathname === '/data-selection' ||
        location.pathname === '/modeling' ||
        location.pathname === '/instantiation';

    useEffect(() => {
        if (isOntologyFlowActive) {
            setOntologyMenuExpanded(true);
        }
    }, [isOntologyFlowActive]);

    const loadWorkspaces = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/workspaces`);
            if (!resp.ok) return;
            const data = await resp.json();
            setWorkspaces(data.workspaces || []);
            setActiveWorkspaceId(String(data.active_workspace_id || ''));
        } catch (_err) {
            // 后端未启动或网络不可达时静默失败，不阻塞页面（数据逻辑页等不依赖 workspaces）
            setWorkspaces([]);
            setActiveWorkspaceId('');
        }
    };

    useEffect(() => {
        loadWorkspaces();
    }, []);

    const activateWorkspace = async (workspaceId) => {
        if (!workspaceId || String(workspaceId) === String(activeWorkspaceId)) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/workspaces/${workspaceId}/activate`, {
                method: 'PUT'
            });
            if (!resp.ok) throw new Error('activate failed');
            setActiveWorkspaceId(String(workspaceId));
            showAppToast({ message: '工作空间已切换，正在刷新数据...', intent: Intent.SUCCESS, icon: 'tick' });
            setTimeout(() => window.location.reload(), 220);
        } catch {
            showAppToast({ message: '切换工作空间失败', intent: Intent.DANGER, icon: 'error' });
        }
    };

    const createWorkspace = async () => {
        const name = newWorkspaceName.trim();
        if (!name) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/workspaces`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ name })
            });
            if (!resp.ok) throw new Error('create failed');
            setNewWorkspaceName('');
            await loadWorkspaces();
            showAppToast({ message: '工作空间创建成功', intent: Intent.SUCCESS, icon: 'tick' });
        } catch {
            showAppToast({ message: '创建工作空间失败（名称可能重复）', intent: Intent.DANGER, icon: 'error' });
        }
    };

    const deleteWorkspace = async (workspace) => {
        if (!workspace?.id) return;
        const confirmed = window.confirm(`确定删除工作空间「${workspace.name}」吗？\n该空间内的数据将被清理。`);
        if (!confirmed) return;

        try {
            const resp = await authFetch(`${API_BASE_URL}/api/workspaces/${workspace.id}`, {
                method: 'DELETE'
            });
            if (!resp.ok) throw new Error('delete failed');
            const data = await resp.json();
            await loadWorkspaces();
            if (data.active_workspace_id) {
                setActiveWorkspaceId(String(data.active_workspace_id));
            }
            showAppToast({ message: '工作空间已删除', intent: Intent.SUCCESS, icon: 'tick' });
            setTimeout(() => window.location.reload(), 220);
        } catch (error) {
            showAppToast({ message: '删除失败：至少需要保留一个工作空间', intent: Intent.DANGER, icon: 'error' });
        }
    };

    const loadModelApiConfig = async () => {
        setModelApiLoading(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/model-api-config`);
            if (!resp.ok) {
                const detail = await readErrorDetail(resp);
                throw new Error(detail || 'load model api config failed');
            }
            const data = await resp.json();
            setModelApiForm({
                base_url: String(data?.base_url || ''),
                api_key: String(data?.api_key || ''),
                model_name: String(data?.model_name || '')
            });
        } catch (err) {
            const detail = String(err?.message || '').trim();
            showAppToast({
                message: detail ? `加载模型API配置失败：${detail}` : '加载模型API配置失败',
                intent: Intent.DANGER,
                icon: 'error'
            });
        } finally {
            setModelApiLoading(false);
        }
    };

    const openModelApiDialog = () => {
        setModelApiDialogOpen(true);
        loadModelApiConfig();
    };

    useEffect(() => {
        const handleOpenModelApiConfig = () => {
            openModelApiDialog();
        };
        window.addEventListener(MODEL_API_CONFIG_OPEN_EVENT, handleOpenModelApiConfig);
        return () => {
            window.removeEventListener(MODEL_API_CONFIG_OPEN_EVENT, handleOpenModelApiConfig);
        };
    }, []);

    const saveModelApiConfig = async () => {
        const baseUrl = modelApiForm.base_url.trim();
        const apiKey = modelApiForm.api_key.trim();
        const modelName = modelApiForm.model_name.trim();
        if (!baseUrl || !apiKey || !modelName) {
            showAppToast({ message: '请完整填写URL、API Key、Model Name', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }

        setModelApiSaving(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/model-api-config`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    base_url: baseUrl,
                    api_key: apiKey,
                    model_name: modelName
                })
            });
            if (!resp.ok) {
                const detail = await readErrorDetail(resp);
                throw new Error(detail || 'save failed');
            }
            showAppToast({ message: '模型API配置已更新并生效', intent: Intent.SUCCESS, icon: 'tick' });
            setModelApiDialogOpen(false);
        } catch (err) {
            const detail = String(err?.message || '').trim();
            showAppToast({
                message: detail ? `保存模型API配置失败：${detail}` : '保存模型API配置失败',
                intent: Intent.DANGER,
                icon: 'error'
            });
        } finally {
            setModelApiSaving(false);
        }
    };

    return (
        <div className={`sidebar ${isCollapsed ? 'collapsed' : ''}`}>
            <div className="sidebar-header">
                {!isCollapsed && (
                    <div className="app-brand">
                        <span
                            className="app-brand-icon"
                            style={brandIconStyle}
                            aria-label="知识图谱"
                            role="img"
                        />
                        <span className="app-title">智能知识工具</span>
                    </div>
                )}
                <Button
                    icon={isCollapsed ? 'menu' : 'chevron-left'}
                    minimal={true}
                    onClick={toggleCollapse}
                    className="collapse-btn"
                />
            </div>

            {!isCollapsed && (
                <div className="workspace-panel">
                    <div className="workspace-head">
                        <span>工作空间</span>
                        <Button minimal small icon="cog" onClick={() => setWorkspaceDialogOpen(true)} />
                    </div>
                    <div className="bp5-select bp5-fill workspace-select-wrap">
                        <select
                            value={activeWorkspaceId}
                            onChange={(e) => activateWorkspace(e.target.value)}
                        >
                            {workspaces.map((workspace) => (
                                <option key={workspace.id} value={workspace.id}>
                                    {workspace.name}
                                </option>
                            ))}
                        </select>
                    </div>
                </div>
            )}

            <div className="sidebar-content">
                <Menu>
                    <MenuItem
                        icon={makeSidebarMenuIcon(importDataIcon)}
                        text={isCollapsed ? '' : '数据接入'}
                        active={location.pathname === '/data-import' || location.pathname === '/import-selection' || location.pathname === '/import-fusion'}
                        onClick={() => handleNavigate('/data-import')}
                        title={isCollapsed ? '数据接入' : undefined}
                    />
                    <MenuItem
                        icon={makeSidebarMenuIcon(modelingIcon)}
                        text={isCollapsed ? '' : '本体管理'}
                        active={isOntologyFlowActive}
                        onClick={() => setOntologyMenuExpanded((prev) => !prev)}
                        labelElement={!isCollapsed ? (ontologyMenuExpanded ? '▾' : '▸') : undefined}
                        title={isCollapsed ? '本体管理' : undefined}
                    />
                    {!isCollapsed && ontologyMenuExpanded && (
                        <>
                            <MenuItem
                                icon={makeSidebarMenuIcon(competencyIcon)}
                                text="胜任力问题"
                                active={location.pathname === '/competency'}
                                onClick={() => handleNavigate('/competency')}
                                title="胜任力问题"
                                className="sidebar-submenu-item"
                            />
                            <MenuItem
                                icon={makeSidebarMenuIcon(importSelectionIcon)}
                                text="数据选择"
                                active={location.pathname === '/data-selection'}
                                onClick={() => handleNavigate('/data-selection')}
                                title="数据选择"
                                className="sidebar-submenu-item"
                            />
                            <MenuItem
                                icon={makeSidebarMenuIcon(modelingIcon)}
                                text="本体编辑"
                                active={location.pathname === '/modeling'}
                                onClick={() => handleNavigate('/modeling')}
                                title="本体编辑"
                                className="sidebar-submenu-item"
                            />
                            <MenuItem
                                icon={makeSidebarMenuIcon(instantiationIcon)}
                                text="本体实例化"
                                active={location.pathname === '/instantiation'}
                                onClick={() => handleNavigate('/instantiation')}
                                title="本体实例化"
                                className="sidebar-submenu-item"
                            />
                        </>
                    )}
                    <MenuItem
                        icon={makeSidebarMenuIcon(fileMarkdownIcon)}
                        text={isCollapsed ? '' : 'RAG知识库'}
                        active={location.pathname === '/rag'}
                        onClick={() => handleNavigate('/rag')}
                        title={isCollapsed ? 'RAG知识库' : undefined}
                    />
                    <MenuItem
                        icon={makeSidebarMenuIcon(knowledgeGraphIcon)}
                        text={isCollapsed ? '' : '知识应用'}
                        active={location.pathname === '/data-logic'}
                        onClick={() => handleNavigate('/data-logic')}
                        title={isCollapsed ? '知识应用' : undefined}
                    />
                </Menu>
            </div>
            <div className="sidebar-footer">
                {/* 底部功能已移至页头右上角 TopRightActions 组件 */}
            </div>

            <Dialog
                isOpen={workspaceDialogOpen}
                onClose={() => setWorkspaceDialogOpen(false)}
                title="工作空间管理"
                style={{ width: '560px' }}
            >
                <DialogBody>
                    <div className="workspace-dialog-add-row">
                        <InputGroup
                            placeholder="输入新工作空间名称..."
                            value={newWorkspaceName}
                            onChange={(e) => setNewWorkspaceName(e.target.value)}
                        />
                        <Button intent={Intent.PRIMARY} icon="add" onClick={createWorkspace}>新增</Button>
                    </div>

                    <div className="workspace-dialog-list">
                        {workspaces.map((workspace) => (
                            <div key={workspace.id} className="workspace-dialog-item">
                                <div className="workspace-item-main">
                                    <div className="workspace-item-name">{workspace.name}</div>
                                    <div className="workspace-item-meta">
                                        <Tag minimal intent={String(workspace.id) === String(activeWorkspaceId) ? Intent.PRIMARY : Intent.NONE}>
                                            {String(workspace.id) === String(activeWorkspaceId) ? '当前空间' : `ID ${workspace.id}`}
                                        </Tag>
                                    </div>
                                </div>
                                <div className="workspace-item-actions">
                                    <Button
                                        small
                                        outlined
                                        intent={Intent.PRIMARY}
                                        icon="swap-horizontal"
                                        disabled={String(workspace.id) === String(activeWorkspaceId)}
                                        onClick={() => activateWorkspace(workspace.id)}
                                    >
                                        切换
                                    </Button>
                                    <Button
                                        small
                                        outlined
                                        intent={Intent.DANGER}
                                        icon="trash"
                                        disabled={workspaces.length <= 1}
                                        onClick={() => deleteWorkspace(workspace)}
                                    >
                                        删除
                                    </Button>
                                </div>
                            </div>
                        ))}
                    </div>
                </DialogBody>
                <DialogFooter
                    actions={
                        <Button outlined onClick={() => setWorkspaceDialogOpen(false)}>
                            关闭
                        </Button>
                    }
                />
            </Dialog>

            <Dialog
                isOpen={modelApiDialogOpen}
                onClose={() => setModelApiDialogOpen(false)}
                title="模型API配置"
                style={{ width: '620px' }}
            >
                <DialogBody>
                    <div className="model-api-dialog-tip">
                        {modelApiHintText}
                    </div>
                    <div className="model-api-dialog-form">
                        <div className="model-api-field">
                            <span className="model-api-field-label">URL</span>
                            <InputGroup
                                placeholder="例如：https://api.openai.com/v1"
                                value={modelApiForm.base_url}
                                onChange={(e) => setModelApiForm((prev) => ({ ...prev, base_url: e.target.value }))}
                                disabled={modelApiLoading || modelApiSaving}
                            />
                        </div>
                        <div className="model-api-field">
                            <span className="model-api-field-label">APIKEY</span>
                            <InputGroup
                                placeholder="请输入 API Key"
                                type="password"
                                value={modelApiForm.api_key}
                                onChange={(e) => setModelApiForm((prev) => ({ ...prev, api_key: e.target.value }))}
                                disabled={modelApiLoading || modelApiSaving}
                            />
                        </div>
                        <div className="model-api-field">
                            <span className="model-api-field-label">MODEL</span>
                            <InputGroup
                                placeholder="例如：gpt-4o-mini"
                                value={modelApiForm.model_name}
                                onChange={(e) => setModelApiForm((prev) => ({ ...prev, model_name: e.target.value }))}
                                disabled={modelApiLoading || modelApiSaving}
                            />
                        </div>
                    </div>
                </DialogBody>
                <DialogFooter
                    actions={
                        <>
                            <Button
                                outlined
                                icon="refresh"
                                onClick={loadModelApiConfig}
                                disabled={modelApiLoading || modelApiSaving}
                            >
                                重新加载
                            </Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="tick"
                                loading={modelApiSaving}
                                onClick={saveModelApiConfig}
                                disabled={modelApiLoading}
                            >
                                确认并替换
                            </Button>
                        </>
                    }
                />
            </Dialog>
        </div>
    );
};

export default Sidebar;
