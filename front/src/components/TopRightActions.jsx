import React from 'react';
import { Button, Menu, MenuItem, Popover, Position, Tag } from '@blueprintjs/core';
import { useNavigate } from 'react-router-dom';
import { useAuth } from '../utils/AuthContext';
import { MODEL_API_CONFIG_OPEN_EVENT } from '../utils/modelApiConfigGuard';
import './TopRightActions.css';

const TopRightActions = () => {
    const { user, logout } = useAuth();
    const navigate = useNavigate();
    const feedbackContactText = '问题和意见反馈请联系：罗星（00604230）、王浩文（00510992）、周岩武（00846040）';

    const handleLogout = () => {
        logout();
        navigate('/login', { replace: true });
    };

    const handleOpenModelApiConfig = () => {
        window.dispatchEvent(new Event(MODEL_API_CONFIG_OPEN_EVENT));
    };

    if (!user) return null;

    const userInitial = (user.username || '?')[0].toUpperCase();

    const userMenu = (
        <Menu>
            <div className="menu-header-info">
                <span className="menu-username">{user.username}</span>
            </div>
            <MenuItem icon="log-out" text="退出登录" intent="danger" onClick={handleLogout} />
        </Menu>
    );

    const settingsMenu = (
        <Menu>
            <MenuItem icon="cog" text="模型API配置..." onClick={handleOpenModelApiConfig} />
            <MenuItem icon="info-sign" text="版本信息: v1.0.0" disabled={true} />
        </Menu>
    );

    return (
        <div className="top-right-actions">
            <Tag className="feedback-contact-tag" minimal={true} round={true}>
                {feedbackContactText}
            </Tag>
            <Popover content={settingsMenu} position={Position.BOTTOM_RIGHT}>
                <Button className="glass-btn btn-settings" icon="more" minimal={true} title="设置" />
            </Popover>
            <Popover content={userMenu} position={Position.BOTTOM_RIGHT}>
                <div className="avatar-wrapper" title="账号信息">
                    <div className="avatar-glow"></div>
                    <div className="avatar-circle">
                        {userInitial}
                    </div>
                </div>
            </Popover>
        </div>
    );
};

export default TopRightActions;
