import { OverlayToaster, Position } from '@blueprintjs/core';
import { createRoot } from 'react-dom/client';

let toasterPromise = null;
const roots = new WeakMap();
let lastToastKey = '';
let lastToastAt = 0;
let toastRequestSeq = 0;
const APP_TOAST_SLOT_KEY = '__app_latest_toast__';

const domRenderer = (element, container) => {
    const root = createRoot(container);
    roots.set(container, root);
    root.render(element);
    return root;
};

const domUnmounter = (container) => {
    const root = roots.get(container);
    if (root) {
        root.unmount();
        roots.delete(container);
    }
};

export const getAppToaster = () => {
    if (!toasterPromise) {
        toasterPromise = OverlayToaster.createAsync(
            {
                position: Position.TOP,
                maxToasts: 1,
            },
            {
                domRenderer,
                domUnmounter,
            }
        );
    }
    return toasterPromise;
};

const buildToastKey = (props) => {
    if (!props) return '';
    const message =
        typeof props.message === 'string'
            ? props.message.trim()
            : String(props.message ?? '').trim();
    return `${message}::${String(props.intent ?? '')}::${String(props.icon ?? '')}`;
};

export const showAppToast = async (props, options = {}) => {
    if (!props) return;

    const now = Date.now();
    const key = buildToastKey(props);
    const dedupeMs = typeof options.dedupeMs === 'number' ? options.dedupeMs : 1200;
    const shouldDedupe = options.dedupe !== false;
    if (shouldDedupe && key && key === lastToastKey && (now - lastToastAt) < dedupeMs) {
        return;
    }

    const requestSeq = ++toastRequestSeq;
    const toaster = await getAppToaster();
    // If a newer toast request already exists, skip this stale one.
    if (requestSeq !== toastRequestSeq) {
        return;
    }

    if (options.replace !== false) {
        toaster.show(props, APP_TOAST_SLOT_KEY);
    } else {
        toaster.show(props);
    }

    lastToastKey = key;
    lastToastAt = now;
};
