import { getAuthToken } from '../utils/AuthContext';

const rawApiBaseUrl = String(import.meta.env.VITE_API_BASE_URL || '').trim();

export const API_BASE_URL = (rawApiBaseUrl || 'http://127.0.0.1:8001').replace(/\/+$/, '');

/**
 * Wrapper around fetch that automatically attaches the Authorization header.
 * On 401 responses, clears the token and redirects to /login.
 */
export async function authFetch(url, options = {}) {
    const token = getAuthToken();
    const headers = { ...(options.headers || {}) };
    if (token) {
        headers['Authorization'] = `Bearer ${token}`;
    }
    const resp = await fetch(url, { ...options, headers });
    if (resp.status === 401) {
        localStorage.removeItem('data2ontology_token');
        localStorage.removeItem('data2ontology_user');
        if (window.location.pathname !== '/login') {
            window.location.href = '/login';
        }
    }
    return resp;
}
