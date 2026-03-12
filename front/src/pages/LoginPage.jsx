import React, { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';
import { useAuth } from '../utils/AuthContext';
import knowledgeGraphIcon from '../icons/knowledge-graph.png';

export default function LoginPage() {
    const { login, register } = useAuth();
    const navigate = useNavigate();

    // Core states
    const [isRegister, setIsRegister] = useState(false);
    const [username, setUsername] = useState('');
    const [password, setPassword] = useState('');
    const [error, setError] = useState('');
    const [submitting, setSubmitting] = useState(false);

    // Animation states
    const [mounted, setMounted] = useState(false);
    const [formHeight, setFormHeight] = useState('auto');

    useEffect(() => {
        setMounted(true);
    }, []);

    const handleSubmit = async (e) => {
        e.preventDefault();
        setError('');
        setSubmitting(true);
        try {
            if (isRegister) {
                await register(username.trim(), password);
            } else {
                await login(username.trim(), password);
            }
            navigate('/', { replace: true });
        } catch (err) {
            setError(err.message || '操作失败');
        } finally {
            setSubmitting(false);
        }
    };

    const toggleMode = () => {
        setIsRegister(!isRegister);
        setError('');
        setUsername('');
        setPassword('');
    };

    // Dynamic styles based on mode
    const themeColor = isRegister ? '#A855F7' : '#5DAEFF'; // Purple for register, Blue for login
    const themeColorLight = isRegister ? 'rgba(168, 85, 247, 0.15)' : 'rgba(93, 174, 255, 0.15)';
    const themeGradient = isRegister
        ? 'linear-gradient(135deg, #A855F7 0%, #7E22CE 100%)'
        : 'linear-gradient(135deg, #5DAEFF 0%, #3b82f6 100%)';
    const bgGradient = isRegister
        ? 'linear-gradient(135deg, #110c29 0%, #1a153e 40%, #2a1b3e 100%)'
        : 'linear-gradient(135deg, #0f0c29 0%, #1a1a3e 40%, #24243e 100%)';

    const styles = {
        page: {
            minHeight: '100vh',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            background: bgGradient,
            fontFamily: "'Inter', 'Segoe UI', system-ui, -apple-system, sans-serif",
            transition: 'background 0.8s ease-in-out',
            position: 'relative',
            overflow: 'hidden',
        },
        // Decorative background elements
        blob1: {
            position: 'absolute',
            top: '-10%',
            left: '-10%',
            width: '50vw',
            height: '50vw',
            borderRadius: '50%',
            background: `radial-gradient(circle, ${themeColorLight} 0%, transparent 70%)`,
            filter: 'blur(60px)',
            transition: 'all 1.2s cubic-bezier(0.4, 0, 0.2, 1)',
            transform: isRegister ? 'translate(20%, 10%) scale(1.2)' : 'translate(0, 0) scale(1)',
            zIndex: 0,
            pointerEvents: 'none',
        },
        blob2: {
            position: 'absolute',
            bottom: '-20%',
            right: '-10%',
            width: '60vw',
            height: '60vw',
            borderRadius: '50%',
            background: `radial-gradient(circle, ${isRegister ? 'rgba(93, 174, 255, 0.1)' : 'rgba(168, 85, 247, 0.1)'} 0%, transparent 70%)`,
            filter: 'blur(80px)',
            transition: 'all 1.2s cubic-bezier(0.4, 0, 0.2, 1)',
            transform: isRegister ? 'translate(-10%, -10%) scale(0.9)' : 'translate(0, 0) scale(1)',
            zIndex: 0,
            pointerEvents: 'none',
        },
        card: {
            position: 'relative',
            zIndex: 1,
            width: '420px',
            padding: '44px 40px 36px',
            borderRadius: '24px',
            background: 'rgba(255,255,255,0.03)',
            backdropFilter: 'blur(32px)',
            WebkitBackdropFilter: 'blur(32px)',
            border: '1px solid rgba(255,255,255,0.08)',
            boxShadow: `0 24px 80px rgba(0,0,0,0.5), 0 0 0 1px inset rgba(255,255,255,0.05), 0 0 40px ${themeColorLight}`,
            opacity: mounted ? 1 : 0,
            transform: mounted ? 'translateY(0)' : 'translateY(20px)',
            transition: 'all 0.6s cubic-bezier(0.16, 1, 0.3, 1), box-shadow 0.8s ease',
            overflow: 'hidden',
        },
        // Top accent line
        cardAccent: {
            position: 'absolute',
            top: 0,
            left: 0,
            right: 0,
            height: '4px',
            background: themeGradient,
            transition: 'background 0.6s ease',
        },
        brand: {
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            gap: '16px',
            marginBottom: '32px',
        },
        brandIconContainer: {
            width: '64px',
            height: '64px',
            borderRadius: '16px',
            background: 'rgba(255,255,255,0.05)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            border: '1px solid rgba(255,255,255,0.1)',
            boxShadow: `0 8px 32px rgba(0,0,0,0.2), inset 0 0 20px ${themeColorLight}`,
            transition: 'all 0.6s ease',
            transform: isRegister ? 'rotateY(180deg)' : 'rotateY(0)',
        },
        brandIcon: {
            width: '32px',
            height: '32px',
            backgroundColor: themeColor,
            WebkitMask: `url(${knowledgeGraphIcon}) center / contain no-repeat`,
            mask: `url(${knowledgeGraphIcon}) center / contain no-repeat`,
            transition: 'background-color 0.6s ease',
        },
        brandText: {
            fontSize: '24px',
            fontWeight: 700,
            color: '#fff',
            letterSpacing: '0.5px',
        },
        subtitleContainer: {
            position: 'relative',
            height: '20px',
            width: '100%',
            overflow: 'hidden',
        },
        subtitleWrapper: {
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            transition: 'transform 0.5s cubic-bezier(0.4, 0, 0.2, 1)',
            transform: isRegister ? 'translateY(-20px)' : 'translateY(0)',
        },
        subtitle: {
            fontSize: '14px',
            color: 'rgba(255,255,255,0.5)',
            height: '20px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
        },
        formContainer: {
            position: 'relative',
            transition: 'height 0.4s ease',
        },
        form: {
            display: 'flex',
            flexDirection: 'column',
            gap: '20px',
        },
        inputGroup: {
            display: 'flex',
            flexDirection: 'column',
            gap: '8px',
        },
        label: {
            fontSize: '12px',
            fontWeight: 600,
            color: 'rgba(255,255,255,0.6)',
            textTransform: 'uppercase',
            letterSpacing: '1px',
            marginLeft: '4px',
        },
        inputWrapper: {
            position: 'relative',
            display: 'flex',
            alignItems: 'center',
        },
        input: {
            width: '100%',
            padding: '14px 16px',
            paddingLeft: '44px',
            borderRadius: '12px',
            border: '1px solid rgba(255,255,255,0.08)',
            background: 'rgba(0,0,0,0.2)',
            color: '#fff',
            fontSize: '15px',
            outline: 'none',
            transition: 'all 0.3s ease',
            boxSizing: 'border-box',
        },
        inputIcon: {
            position: 'absolute',
            left: '16px',
            color: 'rgba(255,255,255,0.3)',
            transition: 'color 0.3s ease',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            pointerEvents: 'none',
        },
        submitBtn: {
            marginTop: '12px',
            padding: '14px 0',
            borderRadius: '12px',
            border: 'none',
            background: themeGradient,
            color: '#fff',
            fontSize: '16px',
            fontWeight: 600,
            cursor: 'pointer',
            transition: 'all 0.3s ease',
            letterSpacing: '0.5px',
            boxShadow: `0 8px 20px ${themeColorLight}, inset 0 1px 1px rgba(255,255,255,0.2)`,
            position: 'relative',
            overflow: 'hidden',
        },
        switchRow: {
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            gap: '8px',
            marginTop: '24px',
            fontSize: '14px',
            color: 'rgba(255,255,255,0.5)',
        },
        switchLink: {
            background: 'none',
            border: 'none',
            color: themeColor,
            cursor: 'pointer',
            fontSize: '14px',
            fontWeight: 600,
            padding: '4px 8px',
            borderRadius: '6px',
            transition: 'all 0.2s ease',
        },
        error: {
            background: 'rgba(239, 68, 68, 0.1)',
            border: '1px solid rgba(239, 68, 68, 0.2)',
            borderRadius: '10px',
            padding: '12px',
            fontSize: '13px',
            color: '#ef4444',
            textAlign: 'center',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            gap: '8px',
            animation: 'shake 0.4s cubic-bezier(.36,.07,.19,.97) both',
        },
    };

    // SVG Icons
    const UserIcon = ({ color }) => (
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke={color} strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            <path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"></path>
            <circle cx="12" cy="7" r="4"></circle>
        </svg>
    );

    const LockIcon = ({ color }) => (
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke={color} strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            <rect x="3" y="11" width="18" height="11" rx="2" ry="2"></rect>
            <path d="M7 11V7a5 5 0 0 1 10 0v4"></path>
        </svg>
    );

    return (
        <div style={styles.page}>
            <style>
                {`
                @keyframes shake {
                    10%, 90% { transform: translate3d(-1px, 0, 0); }
                    20%, 80% { transform: translate3d(2px, 0, 0); }
                    30%, 50%, 70% { transform: translate3d(-4px, 0, 0); }
                    40%, 60% { transform: translate3d(4px, 0, 0); }
                }
                .input-hover:hover {
                    border-color: rgba(255,255,255,0.2) !important;
                    background: rgba(0,0,0,0.3) !important;
                }
                .btn-hover:hover {
                    transform: translateY(-2px);
                    box-shadow: 0 12px 24px ${themeColorLight}, inset 0 1px 1px rgba(255,255,255,0.3) !important;
                }
                .btn-hover:active {
                    transform: translateY(0);
                }
                .link-hover:hover {
                    background: rgba(255,255,255,0.05);
                }
                `}
            </style>

            <div style={styles.blob1} />
            <div style={styles.blob2} />

            <div style={styles.card}>
                <div style={styles.cardAccent} />

                <div style={styles.brand}>
                    <div style={styles.brandIconContainer}>
                        <div style={styles.brandIcon} />
                    </div>
                    <span style={styles.brandText}>智能知识工具</span>

                    <div style={styles.subtitleContainer}>
                        <div style={styles.subtitleWrapper}>
                            <span style={styles.subtitle}>欢迎回来，请登录您的账号</span>
                            <span style={styles.subtitle}>创建新账号，开启您的工作空间</span>
                        </div>
                    </div>
                </div>

                <div style={styles.formContainer}>
                    <form style={styles.form} onSubmit={handleSubmit}>
                        {error && (
                            <div style={styles.error}>
                                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                                    <circle cx="12" cy="12" r="10"></circle>
                                    <line x1="12" y1="8" x2="12" y2="12"></line>
                                    <line x1="12" y1="16" x2="12.01" y2="16"></line>
                                </svg>
                                {error}
                            </div>
                        )}

                        <div style={styles.inputGroup}>
                            <label style={styles.label}>用户名</label>
                            <div style={styles.inputWrapper}>
                                <div style={styles.inputIcon}>
                                    <UserIcon color="currentColor" />
                                </div>
                                <input
                                    className="input-hover"
                                    type="text"
                                    style={styles.input}
                                    placeholder={isRegister ? "输入至少2个字符的用户名" : "输入用户名"}
                                    value={username}
                                    onChange={(e) => setUsername(e.target.value)}
                                    required
                                    minLength={2}
                                    autoFocus
                                    onFocus={(e) => {
                                        e.target.style.borderColor = themeColor;
                                        e.target.style.background = 'rgba(0,0,0,0.4)';
                                        e.target.previousSibling.style.color = themeColor;
                                    }}
                                    onBlur={(e) => {
                                        e.target.style.borderColor = 'rgba(255,255,255,0.08)';
                                        e.target.style.background = 'rgba(0,0,0,0.2)';
                                        e.target.previousSibling.style.color = 'rgba(255,255,255,0.3)';
                                    }}
                                />
                            </div>
                        </div>

                        <div style={styles.inputGroup}>
                            <label style={styles.label}>密码</label>
                            <div style={styles.inputWrapper}>
                                <div style={styles.inputIcon}>
                                    <LockIcon color="currentColor" />
                                </div>
                                <input
                                    className="input-hover"
                                    type="password"
                                    style={styles.input}
                                    placeholder={isRegister ? "设置至少4个字符的密码" : "输入密码"}
                                    value={password}
                                    onChange={(e) => setPassword(e.target.value)}
                                    required
                                    minLength={4}
                                    onFocus={(e) => {
                                        e.target.style.borderColor = themeColor;
                                        e.target.style.background = 'rgba(0,0,0,0.4)';
                                        e.target.previousSibling.style.color = themeColor;
                                    }}
                                    onBlur={(e) => {
                                        e.target.style.borderColor = 'rgba(255,255,255,0.08)';
                                        e.target.style.background = 'rgba(0,0,0,0.2)';
                                        e.target.previousSibling.style.color = 'rgba(255,255,255,0.3)';
                                    }}
                                />
                            </div>
                        </div>

                        <button
                            type="submit"
                            className="btn-hover"
                            style={{
                                ...styles.submitBtn,
                                opacity: submitting ? 0.7 : 1,
                                cursor: submitting ? 'not-allowed' : 'pointer',
                            }}
                            disabled={submitting}
                        >
                            {submitting
                                ? (isRegister ? '为您初始化专属工作空间...' : '正在进入系统...')
                                : (isRegister ? '创建账号' : '立即登录')}
                        </button>
                    </form>
                </div>

                <div style={styles.switchRow}>
                    <span>{isRegister ? '已有账号？' : '第一次使用？'}</span>
                    <button
                        type="button"
                        className="link-hover"
                        style={styles.switchLink}
                        onClick={toggleMode}
                        disabled={submitting}
                    >
                        {isRegister ? '返回登录' : '立即注册'}
                    </button>
                </div>
            </div>
        </div>
    );
}
