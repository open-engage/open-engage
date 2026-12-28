import '../css/app.css';
import type { ComponentType } from 'react';

import { createInertiaApp } from '@inertiajs/react';

type PageModule = { default: ComponentType<Record<string, unknown>> };

const pages = import.meta.glob<PageModule>('./pages/**/*.tsx', { eager: true });

void createInertiaApp({
    title: (title) => (title ? `${title} · Open-Engage` : 'Open-Engage'),
    resolve: (name) => {
        const page = pages[`./pages/${name}.tsx`];
        if (!page) {
            throw new Error(`Inertia page not found: ${name}`);
        }
        return page.default;
    },
});
