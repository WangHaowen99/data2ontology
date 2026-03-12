import React, { useCallback, useEffect, useRef, useState } from 'react';
import {
    Alert,
    Breadcrumbs,
    Button,
    Card,
    Divider,
    Dialog,
    DialogBody,
    DialogFooter,
    Elevation,
    Icon,
    InputGroup,
    Intent,
    MenuItem,
    Spinner,
    Tag,
    TextArea
} from '@blueprintjs/core';
import { MultiSelect } from '@blueprintjs/select';
import '@blueprintjs/select/lib/css/blueprint-select.css';
import { useNavigate } from 'react-router-dom';
import './CompetencyDefinition.css';
import { showAppToast } from '../utils/appToaster';
import { handleModelApiConfigError } from '../utils/modelApiConfigGuard';
import { API_BASE_URL, authFetch } from '../config/api';

const CHAT_INPUT_MIN_HEIGHT = 40;
const CHAT_INPUT_MAX_HEIGHT = 220;

const CompetencyDefinition = () => {
    const navigate = useNavigate();

    const [questions, setQuestions] = useState([]);
    const [chatMessages, setChatMessages] = useState([]);
    const [messageInput, setMessageInput] = useState('');
    const [questionInput, setQuestionInput] = useState('');
    const [editingQuestionId, setEditingQuestionId] = useState(null);
    const [editingQuestionText, setEditingQuestionText] = useState('');
    const [referencedQuestionIds, setReferencedQuestionIds] = useState([]);
    const [draftQuestion, setDraftQuestion] = useState('');
    const [draftSolutionClue, setDraftSolutionClue] = useState('');
    const [draftType, setDraftType] = useState('');
    const [chatSending, setChatSending] = useState(false);
    const [streamingAssistantMessage, setStreamingAssistantMessage] = useState('');
    const [chatInputHeight, setChatInputHeight] = useState(CHAT_INPUT_MIN_HEIGHT);
    const [clearChatConfirmOpen, setClearChatConfirmOpen] = useState(false);
    const [complianceReasonDialogOpen, setComplianceReasonDialogOpen] = useState(false);
    const [complianceReasonTarget, setComplianceReasonTarget] = useState(null);
    const [deleteQuestionConfirmOpen, setDeleteQuestionConfirmOpen] = useState(false);
    const [pendingDeleteQuestion, setPendingDeleteQuestion] = useState(null);
    const [creatingQuestion, setCreatingQuestion] = useState(false);
    const [creatingQuestionDialogOpen, setCreatingQuestionDialogOpen] = useState(false);
    const [pendingComplianceCheckQuestion, setPendingComplianceCheckQuestion] = useState('');
    const [solutionClueDialogOpen, setSolutionClueDialogOpen] = useState(false);
    const [solutionClueDialogTarget, setSolutionClueDialogTarget] = useState(null);
    const [solutionClueDraft, setSolutionClueDraft] = useState('');
    const [solutionClueSaving, setSolutionClueSaving] = useState(false);
    const chatInputRef = useRef(null);
    const chatScrollRef = useRef(null);
    const createQuestionDialogTimerRef = useRef(null);

    const BREADCRUMBS = [
        { text: 'Home', onClick: () => navigate('/') },
        { text: '定义胜任力问题', className: 'breadcrumb-current' }
    ];

    const loadQuestions = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions`);
            if (!resp.ok) return;
            const data = await resp.json();
            setQuestions(data.questions || []);
        } catch {
            // ignore
        }
    };

    const loadChatMessages = async () => {
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/chat/messages`);
            if (!resp.ok) return;
            const data = await resp.json();
            setChatMessages(data.messages || []);
        } catch {
            // ignore
        }
    };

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
        loadQuestions();
        loadChatMessages();
    }, []);

    useEffect(() => {
        setReferencedQuestionIds((prev) => prev.filter((id) => questions.some((q) => q.id === id)));
    }, [questions]);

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
    }, [chatMessages, chatSending, draftQuestion, draftSolutionClue, streamingAssistantMessage]);

    useEffect(() => {
        return () => {
            if (createQuestionDialogTimerRef.current) {
                window.clearTimeout(createQuestionDialogTimerRef.current);
                createQuestionDialogTimerRef.current = null;
            }
        };
    }, []);

    const normalizeQuestionKey = (value) => (
        String(value || '')
            .replace(/\u3000/g, ' ')
            .replace(/\s+/g, ' ')
            .trim()
            .toLowerCase()
    );

    const hasDuplicateQuestion = (value, excludeId = null) => {
        const key = normalizeQuestionKey(value);
        if (!key) return false;
        return questions.some((item) => {
            if (excludeId !== null && Number(item?.id) === Number(excludeId)) return false;
            return normalizeQuestionKey(item?.question || '') === key;
        });
    };

    const handleCreateQuestion = async () => {
        const value = questionInput.trim();
        if (!value || creatingQuestion) return;
        if (hasDuplicateQuestion(value)) {
            showAppToast({ message: '问题重复：该胜任力问题已存在', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }
        setPendingComplianceCheckQuestion(value);
        setCreatingQuestion(true);
        if (createQuestionDialogTimerRef.current) {
            window.clearTimeout(createQuestionDialogTimerRef.current);
            createQuestionDialogTimerRef.current = null;
        }
        createQuestionDialogTimerRef.current = window.setTimeout(() => {
            setCreatingQuestionDialogOpen(true);
        }, 280);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ question: value })
            });
            if (!resp.ok) {
                throw new Error(await getErrorDetail(resp, '新增问题失败'));
            }
            setQuestionInput('');
            await loadQuestions();
            showAppToast({ message: '问题已加入集合', intent: Intent.SUCCESS, icon: 'tick' });
        } catch (error) {
            const errText = error?.message || '新增问题失败';
            if (handleModelApiConfigError(errText, '新增胜任力问题失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                return;
            }
            showAppToast({ message: errText, intent: Intent.DANGER, icon: 'error' });
        } finally {
            if (createQuestionDialogTimerRef.current) {
                window.clearTimeout(createQuestionDialogTimerRef.current);
                createQuestionDialogTimerRef.current = null;
            }
            setCreatingQuestionDialogOpen(false);
            setCreatingQuestion(false);
            setPendingComplianceCheckQuestion('');
        }
    };

    const handleDeleteQuestion = async (question) => {
        if (!question?.id) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions/${question.id}`, {
                method: 'DELETE'
            });
            if (!resp.ok) throw new Error('delete failed');
            setReferencedQuestionIds((prev) => prev.filter((id) => id !== question.id));
            await loadQuestions();
            showAppToast({ message: '已删除问题', intent: Intent.SUCCESS, icon: 'tick' });
        } catch {
            showAppToast({ message: '删除失败', intent: Intent.DANGER, icon: 'error' });
        }
    };

    const handleSaveEditQuestion = async () => {
        const value = editingQuestionText.trim();
        if (!editingQuestionId || !value || creatingQuestion) return;
        if (hasDuplicateQuestion(value, editingQuestionId)) {
            showAppToast({ message: '问题重复：该胜任力问题已存在', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }

        setPendingComplianceCheckQuestion(value);
        setCreatingQuestion(true);
        if (createQuestionDialogTimerRef.current) {
            window.clearTimeout(createQuestionDialogTimerRef.current);
            createQuestionDialogTimerRef.current = null;
        }
        createQuestionDialogTimerRef.current = window.setTimeout(() => {
            setCreatingQuestionDialogOpen(true);
        }, 280);

        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions/${editingQuestionId}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ question: value })
            });
            if (!resp.ok) {
                throw new Error(await getErrorDetail(resp, '更新失败'));
            }
            setEditingQuestionId(null);
            setEditingQuestionText('');
            await loadQuestions();
            showAppToast({ message: '问题已更新', intent: Intent.SUCCESS, icon: 'tick' });
        } catch (error) {
            const errText = error?.message || '更新失败';
            if (handleModelApiConfigError(errText, '更新胜任力问题失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                return;
            }
            showAppToast({ message: errText, intent: Intent.DANGER, icon: 'error' });
        } finally {
            if (createQuestionDialogTimerRef.current) {
                window.clearTimeout(createQuestionDialogTimerRef.current);
                createQuestionDialogTimerRef.current = null;
            }
            setCreatingQuestionDialogOpen(false);
            setCreatingQuestion(false);
            setPendingComplianceCheckQuestion('');
        }
    };

    const toggleReference = (questionId) => {
        setReferencedQuestionIds((prev) => (prev[0] === questionId ? [] : [questionId]));
    };

    const handleSendMessage = async (customMessage = null) => {
        const message = (customMessage ?? messageInput).trim();
        if (!message || chatSending) return;
        if (referencedQuestionIds.length === 0) {
            showAppToast({ message: '请先引用至少一个胜任力问题再使用 AI 优化', intent: Intent.WARNING, icon: 'warning-sign' });
            return;
        }

        const tempUserMessageId = `tmp-user-${Date.now()}`;
        setChatMessages((prev) => [
            ...prev,
            {
                id: tempUserMessageId,
                role: 'user',
                content: message,
                created_at: new Date().toISOString()
            }
        ]);
        setStreamingAssistantMessage('');
        setChatSending(true);
        if (!customMessage) {
            setMessageInput('');
        }
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/chat/stream`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    message,
                    referenced_question_ids: referencedQuestionIds,
                    draft_question: draftQuestion || undefined,
                    draft_solution_clue: draftSolutionClue || undefined,
                    draft_type: draftType || undefined
                })
            });
            if (!resp.ok) {
                throw new Error(await getErrorDetail(resp, '对话请求失败'));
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
                    let payload;
                    try {
                        payload = JSON.parse(line);
                    } catch {
                        continue;
                    }
                    const event = payload?.event;
                    const data = payload?.data;
                    if (event === 'assistant_delta') {
                        setStreamingAssistantMessage((prev) => `${prev}${String(data || '')}`);
                    } else if (event === 'final') {
                        finalData = data || {};
                    } else if (event === 'error') {
                        throw new Error(data?.detail ? String(data.detail) : '对话请求失败');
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
                        throw new Error(tailPayload?.data?.detail || '对话请求失败');
                    }
                } catch {
                    // ignore tail parse errors
                }
            }

            if (!finalData) {
                throw new Error('流式响应未返回最终结果');
            }

            const nextDraftQuestion = finalData.confirmed_question ? '' : (finalData.draft_question || '');
            const nextDraftSolutionClue = finalData.confirmed_question ? '' : (finalData.draft_solution_clue || '');
            const nextDraftType = finalData.confirmed_question
                ? ''
                : (finalData.draft_type
                    || (nextDraftSolutionClue ? 'solution_clue' : (nextDraftQuestion ? 'question' : '')));
            setDraftQuestion(nextDraftQuestion);
            setDraftSolutionClue(nextDraftSolutionClue);
            setDraftType(nextDraftType);
            setQuestions(finalData.questions || []);

            if (finalData.confirmed_question) {
                setReferencedQuestionIds((prev) => (prev.length > 0 ? [prev[0]] : []));
                const confirmedType = finalData.draft_type || draftType;
                showAppToast({
                    message: confirmedType === 'solution_clue' ? '已确认并更新解决线索' : '已确认并替换当前引用问题',
                    intent: Intent.SUCCESS,
                    icon: 'tick'
                });
            }

            await loadChatMessages();
        } catch (error) {
            setChatMessages((prev) => prev.filter((item) => item.id !== tempUserMessageId));
            const errText = error?.message || '对话请求失败';
            if (handleModelApiConfigError(errText, 'AI优化胜任力问题失败：模型API未配置或配置有误，请先完成模型API配置。')) {
                return;
            }
            showAppToast({ message: errText, intent: Intent.DANGER, icon: 'error' });
        } finally {
            setStreamingAssistantMessage('');
            setChatSending(false);
        }
    };

    const openDeleteQuestionConfirm = (question) => {
        if (!question?.id) return;
        setPendingDeleteQuestion(question);
        setDeleteQuestionConfirmOpen(true);
    };

    const confirmDeleteQuestion = async () => {
        const question = pendingDeleteQuestion;
        setDeleteQuestionConfirmOpen(false);
        setPendingDeleteQuestion(null);
        if (!question?.id) return;
        await handleDeleteQuestion(question);
    };

    const handleRejectDraft = () => {
        if (!draftQuestion && !draftSolutionClue) return;
        setDraftQuestion('');
        setDraftSolutionClue('');
        setDraftType('');
        showAppToast({ message: '已拒绝当前草案，可继续优化', intent: Intent.WARNING, icon: 'warning-sign' });
    };

    const handleClearChatHistory = async () => {
        if (chatSending || chatMessages.length === 0) return;
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/chat/messages`, {
                method: 'DELETE'
            });
            if (!resp.ok) throw new Error('clear failed');

            setChatMessages([]);
            setDraftQuestion('');
            setDraftSolutionClue('');
            setDraftType('');
            setMessageInput('');
            showAppToast({ message: '已清空对话', intent: Intent.SUCCESS, icon: 'tick' });
        } catch {
            showAppToast({ message: '清空对话失败', intent: Intent.DANGER, icon: 'error' });
        }
    };

    const openClearChatConfirm = () => {
        if (chatSending || chatMessages.length === 0) return;
        setClearChatConfirmOpen(true);
    };

    const confirmClearChatHistory = async () => {
        setClearChatConfirmOpen(false);
        await handleClearChatHistory();
    };

    const openSolutionClueDialog = (item) => {
        if (!item?.id) return;
        setSolutionClueDialogTarget(item);
        setSolutionClueDraft(String(item.solution_clue || ''));
        setSolutionClueDialogOpen(true);
    };

    const handleSaveSolutionClue = async () => {
        if (!solutionClueDialogTarget?.id || solutionClueSaving) return;
        setSolutionClueSaving(true);
        try {
            const resp = await authFetch(`${API_BASE_URL}/api/competency/questions/${solutionClueDialogTarget.id}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    solution_clue: solutionClueDraft
                })
            });
            if (!resp.ok) {
                throw new Error(await getErrorDetail(resp, '保存解决线索失败'));
            }
            await loadQuestions();
            setSolutionClueDialogOpen(false);
            setSolutionClueDialogTarget(null);
            setSolutionClueDraft('');
            showAppToast({ message: '解决线索已更新', intent: Intent.SUCCESS, icon: 'tick' });
        } catch (error) {
            showAppToast({ message: error?.message || '保存解决线索失败', intent: Intent.DANGER, icon: 'error' });
        } finally {
            setSolutionClueSaving(false);
        }
    };

    const getClueTagText = (item) => {
        const text = String(item?.solution_clue || '').trim();
        if (!text) return '点击补充解决线索';
        return text;
    };

    const referencedQuestions = questions.filter((item) => referencedQuestionIds.includes(item.id));
    const canUseAiOptimization = referencedQuestionIds.length === 1;

    const filterQuestionItem = (query, item) => (
        String(item?.question || '').toLowerCase().includes(String(query || '').trim().toLowerCase())
    );

    const renderQuestionItem = (item, { handleClick, modifiers }) => {
        if (!modifiers.matchesPredicate) return null;
        const selected = referencedQuestionIds.includes(item.id);
        return (
            <MenuItem
                key={item.id}
                text={item.question}
                icon={selected ? 'tick' : 'blank'}
                active={modifiers.active}
                shouldDismissPopover={false}
                onClick={handleClick}
            />
        );
    };

    const getComplianceMeta = (item) => {
        if (item?.is_compliant === true) {
            return {
                key: 'pass',
                text: '是否符合规范：符合',
                icon: 'endorsed',
                clickable: false
            };
        }
        if (item?.is_compliant === false) {
            return {
                key: 'fail',
                text: '是否符合规范：不符合',
                icon: 'warning-sign',
                clickable: true
            };
        }
        return {
            key: 'pending',
            text: '是否符合规范：评估中',
            icon: 'time',
            clickable: false
        };
    };

    const openComplianceReason = (item) => {
        if (!item || item.is_compliant !== false) return;
        setComplianceReasonTarget(item);
        setComplianceReasonDialogOpen(true);
    };

    const buildComplianceReasonItems = (reason) => {
        if (Array.isArray(reason)) {
            const merged = reason
                .map((item) => String(item || '').trim())
                .filter(Boolean);
            return merged;
        }

        const source = String(reason || '').trim();
        if (!source) return [];

        // 1) JSON数组字符串（如 ["a","b"]）
        if ((source.startsWith('[') && source.endsWith(']')) || (source.startsWith('{') && source.endsWith('}'))) {
            try {
                const parsed = JSON.parse(source);
                if (Array.isArray(parsed)) {
                    const merged = parsed.map((item) => String(item || '').trim()).filter(Boolean);
                    if (merged.length > 0) return merged;
                }
                if (parsed && typeof parsed === 'object') {
                    const candidate = parsed.reason ?? parsed.reasons ?? parsed.detail ?? parsed.message;
                    if (Array.isArray(candidate)) {
                        const merged = candidate.map((item) => String(item || '').trim()).filter(Boolean);
                        if (merged.length > 0) return merged;
                    }
                    if (typeof candidate === 'string' && candidate.trim()) {
                        return [candidate.trim()];
                    }
                }
            } catch {
                // 2) Python列表字符串（如 ['a', 'b']）
                if (source.startsWith('[') && source.endsWith(']')) {
                    const inner = source.slice(1, -1).trim();
                    if (inner) {
                        const pseudoItems = inner
                            .split(/\s*,\s*/)
                            .map((item) => item.replace(/^['"]|['"]$/g, '').trim())
                            .filter(Boolean);
                        if (pseudoItems.length > 0) return pseudoItems;
                    }
                }
            }
        }

        const normalized = source
            .replace(/\r\n?/g, '\n')
            .replace(/([；;。])(?=\S)/g, '$1\n');

        let parts = normalized
            .split(/\n+/)
            .map((item) => item.trim())
            .filter(Boolean);

        if (parts.length <= 1) {
            parts = source
                .split(/[；;。]/)
                .map((item) => item.trim())
                .filter(Boolean);
        }

        const cleaned = parts
            .map((item) => item.replace(/^[-*•\d)\].、\s]+/, '').trim())
            .map((item) => item.replace(/^['"]|['"]$/g, '').trim())
            .filter(Boolean);

        return cleaned.length > 0 ? cleaned : [source];
    };

    const complianceReasonItems = buildComplianceReasonItems(complianceReasonTarget?.compliance_reason);

    return (
        <div className="page-container competency-page">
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

            <Card elevation={Elevation.TWO} className="page-card competency-card">
                <div className="competency-grid">
                    <Card elevation={Elevation.ONE} className="question-card">
                        <div className="card-title-row">
                            <div className="card-title-main">
                                <Icon icon="properties" color="var(--accent-strong)" />
                                <h4 className="bp5-heading">胜任力问题集合</h4>
                            </div>
                            <Tag minimal intent={Intent.NONE}>{questions.length} 条</Tag>
                        </div>

                        <div className="question-add-row">
                            <InputGroup
                                placeholder="新增一个胜任力问题定义..."
                                value={questionInput}
                                disabled={creatingQuestion}
                                onChange={(e) => setQuestionInput(e.target.value)}
                            />
                            <Button intent={Intent.PRIMARY} icon="add" onClick={handleCreateQuestion} disabled={creatingQuestion}>
                                {creatingQuestion ? '分析中...' : '新增'}
                            </Button>
                        </div>

                        <Divider />

                        <div className="question-list">
                            {questions.length === 0 ? (
                                <div className="question-empty">暂无问题定义，先新增或通过左侧对话生成。</div>
                            ) : (
                                questions.map((item) => (
                                    <div key={item.id} className="question-item">
                                        {editingQuestionId === item.id ? (
                                            <TextArea
                                                fill
                                                growVertically
                                                value={editingQuestionText}
                                                onChange={(e) => setEditingQuestionText(e.target.value)}
                                            />
                                        ) : (
                                            <div className="question-text">{item.question}</div>
                                        )}

                                        <div className="question-clue-row">
                                            <Tag
                                                className="solution-clue-tag"
                                                minimal
                                                interactive
                                                icon="manual"
                                                onClick={() => openSolutionClueDialog(item)}
                                                title="点击编辑解决线索"
                                            >
                                                <span className="solution-clue-tag-label">解决线索：</span>
                                                <span className="solution-clue-tag-text">{getClueTagText(item)}</span>
                                            </Tag>
                                        </div>

                                        <div className="question-actions">
                                            <Button
                                                small
                                                outlined
                                                intent={referencedQuestionIds.includes(item.id) ? Intent.PRIMARY : Intent.NONE}
                                                icon="link"
                                                onClick={() => toggleReference(item.id)}
                                            >
                                                引用
                                            </Button>

                                            {editingQuestionId === item.id ? (
                                                <>
                                                    <Button
                                                        small
                                                        intent={Intent.PRIMARY}
                                                        icon="floppy-disk"
                                                        onClick={handleSaveEditQuestion}
                                                        disabled={creatingQuestion}
                                                    >
                                                        保存
                                                    </Button>
                                                    <Button
                                                        small
                                                        outlined
                                                        icon="cross"
                                                        disabled={creatingQuestion}
                                                        onClick={() => {
                                                            setEditingQuestionId(null);
                                                            setEditingQuestionText('');
                                                        }}
                                                    >
                                                        取消
                                                    </Button>
                                                </>
                                            ) : (
                                                <Button
                                                    small
                                                    outlined
                                                    icon="edit"
                                                    onClick={() => {
                                                        setEditingQuestionId(item.id);
                                                        setEditingQuestionText(item.question || '');
                                                    }}
                                                >
                                                    编辑
                                                </Button>
                                            )}

                                            <Button
                                                small
                                                outlined
                                                intent={Intent.DANGER}
                                                icon="trash"
                                                onClick={() => openDeleteQuestionConfirm(item)}
                                            >
                                                删除
                                            </Button>
                                        </div>
                                        {(() => {
                                            const compliance = getComplianceMeta(item);
                                            return (
                                                <div className="question-status-row">
                                                    <Tag
                                                        className={`compliance-tag compliance-${compliance.key}`}
                                                        icon={compliance.icon}
                                                        interactive={compliance.clickable}
                                                        onClick={() => openComplianceReason(item)}
                                                        title={compliance.clickable ? '点击查看不符合原因' : undefined}
                                                    >
                                                        {compliance.text}
                                                    </Tag>
                                                </div>
                                            );
                                        })()}
                                    </div>
                                ))
                            )}
                        </div>
                    </Card>

                    <Card elevation={Elevation.ONE} className="chat-card">
                        <div className="card-title-row">
                            <div className="card-title-main">
                                <Icon icon="chat" color="var(--accent-strong)" />
                                <h4 className="bp5-heading">胜任力问题AI辅助优化</h4>
                            </div>
                            <div style={{ display: 'inline-flex', alignItems: 'center', gap: '8px' }}>
                                <Tag minimal intent={Intent.NONE}>当前对话 {chatMessages.length} 条</Tag>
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
                        </div>

                        <div className="reference-picker-box">
                            <div className="reference-picker-head">
                                <div className="reference-picker-title">
                                    {canUseAiOptimization ? '已选择优化目标，可继续调整引用问题' : '先选择要优化的胜任力问题'}
                                </div>
                                <Tag minimal intent={canUseAiOptimization ? Intent.SUCCESS : Intent.WARNING}>
                                    {canUseAiOptimization ? `已引用 ${referencedQuestionIds.length} 条` : 'AI 优化仅支持引用 1 条'}
                                </Tag>
                            </div>
                            {questions.length === 0 ? (
                                <div className="reference-picker-empty">
                                    右侧暂无可引用问题，请先在“胜任力问题集合”新增。
                                </div>
                            ) : (
                                <>
                                    <div className="reference-picker-select">
                                        <MultiSelect
                                            items={questions}
                                            selectedItems={referencedQuestions}
                                            itemRenderer={renderQuestionItem}
                                            itemPredicate={filterQuestionItem}
                                            onItemSelect={(item) => toggleReference(item.id)}
                                            onRemove={(item) => toggleReference(item.id)}
                                            tagRenderer={(item) => item.question}
                                            noResults={<MenuItem disabled text="未找到匹配的问题" />}
                                            fill
                                            resetOnSelect
                                            popoverProps={{ minimal: true }}
                                            placeholder="选择一个胜任力问题..."
                                            tagInputProps={{
                                                inputProps: { placeholder: '搜索并选择（仅支持单选）...' },
                                                tagProps: { minimal: true, intent: Intent.PRIMARY }
                                            }}
                                        />
                                    </div>
                                    <div className="reference-picker-actions">
                                        <Button
                                            small
                                            minimal
                                            icon="endorsed"
                                            onClick={() => setReferencedQuestionIds(questions.length > 0 ? [questions[0].id] : [])}
                                            disabled={questions.length === 0}
                                        >
                                            引用最新
                                        </Button>
                                        <Button
                                            small
                                            minimal
                                            icon="clean"
                                            onClick={() => setReferencedQuestionIds([])}
                                            disabled={referencedQuestionIds.length === 0}
                                        >
                                            清空
                                        </Button>
                                    </div>
                                </>
                            )}
                        </div>

                        <div className="chat-scroll" ref={chatScrollRef}>
                            {chatMessages.length === 0 && !chatSending ? (
                                <div className="chat-empty">还没有对话，先输入你想定义的胜任力问题。</div>
                            ) : (
                                <>
                                    {chatMessages.map((msg) => (
                                        <div key={msg.id} className={`chat-bubble ${msg.role === 'user' ? 'user' : 'assistant'}`}>
                                            <div className="chat-role">{msg.role === 'user' ? '你' : 'AI 助手'}</div>
                                            <div className="chat-content">{msg.content}</div>
                                        </div>
                                    ))}
                                    {chatSending && (
                                        streamingAssistantMessage ? (
                                            <div className="chat-bubble assistant">
                                                <div className="chat-role">AI 助手</div>
                                                <div className="chat-content">{streamingAssistantMessage}</div>
                                            </div>
                                        ) : (
                                            <div className="chat-bubble assistant typing">
                                                <div className="chat-role">AI 助手</div>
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

                        {(draftQuestion || draftSolutionClue) && (
                            <div className="draft-box">
                                <div className="draft-title">
                                    {draftType === 'solution_clue' ? '当前草案（解决线索）' : '当前草案（胜任力问题）'}
                                </div>
                                <div className="draft-content">
                                    {draftType === 'solution_clue' ? draftSolutionClue : draftQuestion}
                                </div>
                                <div className="draft-actions">
                                    <Button
                                        small
                                        outlined
                                        icon="cross"
                                        onClick={handleRejectDraft}
                                        disabled={chatSending}
                                    >
                                        拒绝修改
                                    </Button>
                                    <Button
                                        small
                                        intent={Intent.PRIMARY}
                                        icon="tick"
                                        onClick={() => handleSendMessage('确认采纳当前优化结果')}
                                        disabled={chatSending}
                                    >
                                        确认加入集合
                                    </Button>
                                </div>
                            </div>
                        )}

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
                                placeholder={canUseAiOptimization ? '例如：请优化问题表述，或优化解决线索（思路/步骤/概念关系属性结构）。' : '请先选择要引用的胜任力问题'}
                                value={messageInput}
                                disabled={!canUseAiOptimization}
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
                                disabled={!messageInput.trim() || !canUseAiOptimization || chatSending}
                                style={{ height: `${chatInputHeight}px` }}
                                onClick={() => handleSendMessage()}
                            >
                                {chatSending ? '发送中...' : '发送'}
                            </Button>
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
                    确定清空当前 AI 优化对话吗？此操作不可恢复。
                </p>
            </Alert>
            <Alert
                isOpen={deleteQuestionConfirmOpen}
                icon="warning-sign"
                intent={Intent.DANGER}
                cancelButtonText="取消"
                confirmButtonText="确认删除"
                canEscapeKeyCancel
                canOutsideClickCancel
                onCancel={() => {
                    setDeleteQuestionConfirmOpen(false);
                    setPendingDeleteQuestion(null);
                }}
                onConfirm={confirmDeleteQuestion}
            >
                <p style={{ marginBottom: 8 }}>
                    确定删除该胜任力问题吗？此操作不可恢复。
                </p>
                {pendingDeleteQuestion?.question ? (
                    <div className="delete-question-preview">{pendingDeleteQuestion.question}</div>
                ) : null}
            </Alert>
            <Dialog
                isOpen={complianceReasonDialogOpen}
                onClose={() => setComplianceReasonDialogOpen(false)}
                title="不符合规范原因"
                canEscapeKeyClose
                canOutsideClickClose
            >
                <DialogBody useOverflowScrollContainer={false}>
                    <div className="compliance-reason-question">
                        {complianceReasonTarget?.question || ''}
                    </div>
                    <div className="compliance-reason-summary">主要原因：</div>
                    {complianceReasonItems.length > 0 ? (
                        <ol className="compliance-reason-list">
                            {complianceReasonItems.map((item, idx) => (
                                <li key={`${idx}-${item}`} className="compliance-reason-item">
                                    {item}
                                </li>
                            ))}
                        </ol>
                    ) : (
                        <div className="compliance-reason-text">该问题尚未给出具体原因。</div>
                    )}
                </DialogBody>
                <DialogFooter
                    actions={
                        <Button
                            intent={Intent.PRIMARY}
                            onClick={() => setComplianceReasonDialogOpen(false)}
                        >
                            我知道了
                        </Button>
                    }
                />
            </Dialog>
            <Dialog
                isOpen={creatingQuestionDialogOpen}
                title="正在分析是否符合规范"
                canEscapeKeyClose={false}
                canOutsideClickClose={false}
                isCloseButtonShown={false}
            >
                <DialogBody useOverflowScrollContainer={false}>
                    <div className="question-analyzing-box">
                        <Spinner size={42} />
                        <div className="question-analyzing-title">正在评估胜任力问题，请稍候…</div>
                        <div className="question-analyzing-subtitle">
                            评估完成后将自动生成“是否符合规范”标签与“解决线索”标签。
                        </div>
                        {pendingComplianceCheckQuestion ? (
                            <div className="question-analyzing-preview">{pendingComplianceCheckQuestion}</div>
                        ) : null}
                    </div>
                </DialogBody>
            </Dialog>
            <Dialog
                isOpen={solutionClueDialogOpen}
                onClose={() => {
                    if (solutionClueSaving) return;
                    setSolutionClueDialogOpen(false);
                    setSolutionClueDialogTarget(null);
                    setSolutionClueDraft('');
                }}
                title="编辑解决线索"
                canEscapeKeyClose={!solutionClueSaving}
                canOutsideClickClose={!solutionClueSaving}
            >
                <DialogBody useOverflowScrollContainer={false}>
                    <div className="solution-clue-dialog-question">
                        {solutionClueDialogTarget?.question || ''}
                    </div>
                    <TextArea
                        fill
                        growVertically
                        large
                        className="solution-clue-dialog-textarea"
                        placeholder="请输入该胜任力问题的解决线索（思路、步骤、概念关系属性结构）..."
                        value={solutionClueDraft}
                        disabled={solutionClueSaving}
                        onChange={(e) => setSolutionClueDraft(e.target.value)}
                    />
                </DialogBody>
                <DialogFooter
                    actions={(
                        <>
                            <Button
                                outlined
                                disabled={solutionClueSaving}
                                onClick={() => {
                                    setSolutionClueDialogOpen(false);
                                    setSolutionClueDialogTarget(null);
                                    setSolutionClueDraft('');
                                }}
                            >
                                取消
                            </Button>
                            <Button
                                intent={Intent.PRIMARY}
                                icon="floppy-disk"
                                loading={solutionClueSaving}
                                onClick={handleSaveSolutionClue}
                            >
                                保存
                            </Button>
                        </>
                    )}
                />
            </Dialog>
        </div>
    );
};

export default CompetencyDefinition;
