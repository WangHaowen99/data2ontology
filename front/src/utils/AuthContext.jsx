import React, { createContext, useContext, useState, useEffect, useCallback } from 'react';
import { API_BASE_URL } from '../config/api';

const AuthContext = createContext(null);

const TOKEN_KEY = 'data2ontology_token';
const USER_KEY = 'data2ontology_user';

export function AuthProvider({ children }) {
    const [token, setToken] = useState(() => localStorage.getItem(TOKEN_KEY) || null);
    const [user, setUser] = useState(() => {
        try {
            const raw = localStorage.getItem(USER_KEY);
            return raw ? JSON.parse(raw) : null;
        } catch {
            return null;
        }
    });
    const [loading, setLoading] = useState(true);

    const persistAuth = useCallback((newToken, newUser) => {
        setToken(newToken);
        setUser(newUser);
        if (newToken && newUser) {
            localStorage.setItem(TOKEN_KEY, newToken);
            localStorage.setItem(USER_KEY, JSON.stringify(newUser));
        } else {
            localStorage.removeItem(TOKEN_KEY);
            localStorage.removeItem(USER_KEY);
        }
    }, []);

    const logout = useCallback(() => {
        persistAuth(null, null);
    }, [persistAuth]);

    const login = useCallback(async (username, password) => {
        const resp = await fetch(`${API_BASE_URL}/api/auth/login`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ username, password }),
        });
        const data = await resp.json();
        if (!resp.ok) {
            throw new Error(data.detail || '登录失败');
        }
        persistAuth(data.token, data.user);
        return data.user;
    }, [persistAuth]);

    const register = useCallback(async (username, password) => {
        const resp = await fetch(`${API_BASE_URL}/api/auth/register`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ username, password }),
        });
        const data = await resp.json();
        if (!resp.ok) {
            throw new Error(data.detail || '注册失败');
        }
        persistAuth(data.token, data.user);
        return data.user;
    }, [persistAuth]);

    // Verify token on mount
    useEffect(() => {
        if (!token) {
            setLoading(false);
            return;
        }
        fetch(`${API_BASE_URL}/api/auth/me`, {
            headers: { Authorization: `Bearer ${token}` },
        })
            .then((resp) => {
                if (!resp.ok) throw new Error('invalid');
                return resp.json();
            })
            .then((data) => {
                setUser(data);
                localStorage.setItem(USER_KEY, JSON.stringify(data));
            })
            .catch(() => {
                persistAuth(null, null);
            })
            .finally(() => setLoading(false));
    }, []);  // eslint-disable-line react-hooks/exhaustive-deps

    const value = { token, user, loading, login, register, logout };

    return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
    const ctx = useContext(AuthContext);
    if (!ctx) throw new Error('useAuth must be used within AuthProvider');
    return ctx;
}

export function getAuthToken() {
    return localStorage.getItem(TOKEN_KEY) || null;
}
