import '../css/app.css';
import type { ComponentType } from 'react';

import { createInertiaApp, router } from '@inertiajs/react';
import { createRoot } from 'react-dom/client';

import { Toaster } from './components/ui/toast';

type PageModule = { default: ComponentType<Record<string, unknown>> };

const pages = import.meta.glob<PageModule>('./pages/**/*.tsx', { eager: true });

// Slim top loading bar for Inertia navigations.
if (typeof document !== 'undefined') {
    const bar = document.createElement('div');
    bar.id = 'inertia-progress';
    bar.setAttribute('aria-hidden', 'true');
    bar.style.cssText =
        'position:fixed;top:0;left:0;height:2px;width:0;background:var(--primary,#18181b);z-index:9999;transition:width 200ms ease,opacity 200ms ease;opacity:0;pointer-events:none';
    window.addEventListener('DOMContentLoaded', () => document.body.appendChild(bar));
    if (document.body) {
        document.body.appendChild(bar);
    }
    let timer: number | undefined;
    router.on('start', () => {
        let width = 15;
        bar.style.opacity = '1';
        bar.style.width = '15%';
        window.clearInterval(timer);
        timer = window.setInterval(() => {
            width = Math.min(width + 12, 80);
            bar.style.width = `${width}%`;
        }, 180);
    });
    const finish = () => {
        window.clearInterval(timer);
        bar.style.width = '100%';
        window.setTimeout(() => {
            bar.style.opacity = '0';
            window.setTimeout(() => {
                bar.style.width = '0';
            }, 200);
        }, 150);
    };
    router.on('finish', finish);
    router.on('httpException', finish);
    router.on('networkError', finish);
}

void createInertiaApp({
    title: (title) => (title ? `${title} · Open-Engage` : 'Open-Engage'),
    resolve: (name) => {
        const page = pages[`./pages/${name}.tsx`];
        if (!page) {
            throw new Error(`Inertia page not found: ${name}`);
        }
        return page.default;
    },
    setup({ el, App, props }) {
        createRoot(el).render(
            <Toaster>
                <App {...props} />
            </Toaster>,
        );
    },
});
