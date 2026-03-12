import { Intent } from '@blueprintjs/core';
import { showAppToast } from './appToaster';

export const MODEL_API_CONFIG_OPEN_EVENT = 'open-model-api-config';

const DEFAULT_MODEL_API_CONFIG_MESSAGE = '模型API未配置或配置有误，请先完成模型API配置后重试。';

const MODEL_API_ERROR_KEYWORDS = [
    'openai_api_key is not set',
    'openai_base_url is not set',
    'api key is not set',
    'llm competency optimize failed',
    'llm planning optimize failed',
    'llm request failed: 401',
    'llm request failed: 403',
    'llm request failed: 404',
    'llm request failed[',
    'llm stream request failed: 401',
    'llm stream request failed: 403',
    'llm stream request failed: 404',
    'api request failed: 401',
    'api request failed: 403',
    'api request failed: 404',
    'invalid api key',
    'incorrect api key',
    'invalid model',
    'invalid authentication',
    'authentication_error',
    'unauthorized',
    '"type":"notfound"',
    'modelarts.81009',
    'all connection attempts failed',
    'connection refused',
    'name or service not known',
    'temporary failure in name resolution',
    'nodename nor servname provided',
    'server disconnected without sending a response',
    'model_api_config_error',
    '模型api未配置或配置有误',
    '模型api配置有误',
    '模型api配置异常',
    '模型api未配置',
];

export const extractErrorText = (errorLike) => {
    if (!errorLike) return '';
    if (typeof errorLike === 'string') return errorLike.trim();
    if (typeof errorLike?.message === 'string') return errorLike.message.trim();
    return String(errorLike).trim();
};

export const isModelApiConfigErrorText = (rawText) => {
    const textValue = String(rawText || '').toLowerCase();
    if (!textValue) return false;
    return MODEL_API_ERROR_KEYWORDS.some((keyword) => textValue.includes(keyword));
};

export const isModelApiConfigError = (errorLike) => (
    isModelApiConfigErrorText(extractErrorText(errorLike))
);

export const openModelApiConfigDialog = () => {
    if (typeof window === 'undefined') return;
    window.dispatchEvent(new CustomEvent(MODEL_API_CONFIG_OPEN_EVENT));
};

export const promptModelApiConfig = (
    message = DEFAULT_MODEL_API_CONFIG_MESSAGE
) => {
    showAppToast({
        message,
        intent: Intent.WARNING,
        icon: 'cog',
    });
    openModelApiConfigDialog();
};

export const handleModelApiConfigError = (
    errorLike,
    message = DEFAULT_MODEL_API_CONFIG_MESSAGE
) => {
    if (!isModelApiConfigError(errorLike)) return false;
    promptModelApiConfig(message);
    return true;
};
