import React from 'react';
import { Icon, Intent, Tag } from '@blueprintjs/core';
import './TraceView.css';

const TraceView = () => {
    // 示例调用链路数据
    const traceSteps = [
        {
            id: 'step1',
            name: '接收用户查询',
            type: 'input',
            status: 'success',
            timestamp: '2026-02-12 14:23:15',
            duration: '12ms',
            details: {
                input: '查询存款交易相关信息',
                output: '查询请求已接收'
            }
        },
        {
            id: 'step2',
            name: '解析查询意图',
            type: 'llm',
            status: 'success',
            timestamp: '2026-02-12 14:23:16',
            duration: '245ms',
            details: {
                model: 'glm-4.7',
                input: '查询存款交易相关信息',
                output: '意图：查询存款交易实体及其关联关系'
            }
        },
        {
            id: 'step3',
            name: '查询知识图谱',
            type: 'database',
            status: 'success',
            timestamp: '2026-02-12 14:23:16',
            duration: '89ms',
            details: {
                query: 'SELECT * FROM entities WHERE name = "存款交易"',
                output: '找到1个实体，9个关联关系'
            }
        },
        {
            id: 'step4',
            name: '构建关系图',
            type: 'process',
            status: 'success',
            timestamp: '2026-02-12 14:23:17',
            duration: '156ms',
            details: {
                input: '实体和关系数据',
                output: '图谱构建完成，包含10个节点，9条边'
            }
        },
        {
            id: 'step5',
            name: '返回结果',
            type: 'output',
            status: 'success',
            timestamp: '2026-02-12 14:23:17',
            duration: '8ms',
            details: {
                input: '图谱数据',
                output: '结果已返回给前端'
            }
        }
    ];

    const getStatusIcon = (status) => {
        switch (status) {
            case 'success':
                return <Icon icon="tick-circle" intent={Intent.SUCCESS} size={16} />;
            case 'error':
                return <Icon icon="error" intent={Intent.DANGER} size={16} />;
            case 'pending':
                return <Icon icon="time" intent={Intent.WARNING} size={16} />;
            default:
                return <Icon icon="circle" size={16} />;
        }
    };

    const getTypeColor = (type) => {
        switch (type) {
            case 'input':
                return '#10B981';
            case 'llm':
                return '#5DAEFF';
            case 'database':
                return '#F59E0B';
            case 'process':
                return '#8B5CF6';
            case 'output':
                return '#EF4444';
            default:
                return '#6B7280';
        }
    };

    return (
        <div className="trace-view">
            <div className="trace-timeline">
                {traceSteps.map((step, index) => (
                    <div key={step.id} className="trace-step">
                        <div className="trace-step-header">
                            <div className="trace-step-left">
                                <div 
                                    className="trace-step-icon" 
                                    style={{ backgroundColor: getTypeColor(step.type) }}
                                >
                                    {getStatusIcon(step.status)}
                                </div>
                                <div className="trace-step-info">
                                    <div className="trace-step-name">{step.name}</div>
                                    <div className="trace-step-meta">
                                        <Tag minimal intent={Intent.NONE} className="trace-type-tag">
                                            {step.type}
                                        </Tag>
                                        <span className="trace-timestamp">{step.timestamp}</span>
                                        <span className="trace-duration">{step.duration}</span>
                                    </div>
                                </div>
                            </div>
                        </div>
                        <div className="trace-step-details">
                            <div className="trace-detail-row">
                                <span className="trace-detail-label">输入:</span>
                                <span className="trace-detail-value">{step.details.input}</span>
                            </div>
                            <div className="trace-detail-row">
                                <span className="trace-detail-label">输出:</span>
                                <span className="trace-detail-value">{step.details.output}</span>
                            </div>
                            {step.details.model && (
                                <div className="trace-detail-row">
                                    <span className="trace-detail-label">模型:</span>
                                    <span className="trace-detail-value">{step.details.model}</span>
                                </div>
                            )}
                            {step.details.query && (
                                <div className="trace-detail-row">
                                    <span className="trace-detail-label">查询:</span>
                                    <span className="trace-detail-value code">{step.details.query}</span>
                                </div>
                            )}
                        </div>
                        {index < traceSteps.length - 1 && (
                            <div className="trace-connector">
                                <div className="trace-connector-line" />
                            </div>
                        )}
                    </div>
                ))}
            </div>
        </div>
    );
};

export default TraceView;
