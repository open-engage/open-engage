import { toast as baseToast } from '../components/ui/toast';

type ToastKind = 'success' | 'error' | 'info' | 'warning';

interface ToastOptions {
    description?: string;
}

function show(kind: ToastKind, title: string, options?: ToastOptions): void {
    baseToast.add({ title, description: options?.description, type: kind });
}

/** Thin adapter over the shadcn Base UI toast manager. */
export const toast = {
    success: (title: string, options?: ToastOptions) => show('success', title, options),
    error: (title: string, options?: ToastOptions) => show('error', title, options),
    info: (title: string, options?: ToastOptions) => show('info', title, options),
    warning: (title: string, options?: ToastOptions) => show('warning', title, options),
};
