import { existsSync, readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

import { PROVIDER_BRAND_ASSETS, PROVIDER_BRAND_FALLBACKS } from './providerBrand';

interface ManifestProvider {
    file?: string;
    status: 'official' | 'simple_icons' | 'own' | 'fallback';
    variant?: 'color' | 'mono' | 'monochrome';
    alt: string;
    background?: 'light';
    recommended_label?: string;
}

interface ProviderManifest {
    generated_at: string;
    providers: Record<string, ManifestProvider>;
}

const manifest = JSON.parse(
    readFileSync(new URL('../assets/providers/manifest.json', import.meta.url), 'utf8'),
) as ProviderManifest;

const activeKeys = Object.keys(manifest.providers)
    .filter((key) => manifest.providers[key].status !== 'fallback')
    .sort();
const fallbackKeys = Object.keys(manifest.providers)
    .filter((key) => manifest.providers[key].status === 'fallback')
    .sort();

describe('provider logo asset manifest contract', () => {
    it('maps every active provider to an existing local SVG and keeps apns as fallback', () => {
        expect(activeKeys).toHaveLength(13);
        expect(fallbackKeys).toEqual(['apns']);
        for (const key of activeKeys) {
            const entry = manifest.providers[key];
            expect(entry.file, `${key} manifest file`).toBe(`${key}.svg`);
            expect(entry.file).toMatch(/^[a-z0-9_]+\.svg$/);
            expect(entry.alt.trim().length, `${key} alt`).toBeGreaterThan(0);
            const file = new URL(`../assets/providers/${entry.file}`, import.meta.url);
            expect(existsSync(file), `${key} asset exists`).toBe(true);
        }
        const apns = manifest.providers.apns;
        expect(apns.file).toBeUndefined();
        expect(existsSync(new URL('../assets/providers/apns.svg', import.meta.url))).toBe(false);
        expect(apns.recommended_label).toBe('APNs');
        expect(apns.alt).toBe('Apple Push Notification service (APNs)');
    });

    it('keeps every SVG local, well-formed at the root and free of active content', () => {
        for (const key of activeKeys) {
            const entry = manifest.providers[key];
            const svg = readFileSync(new URL(`../assets/providers/${entry.file}`, import.meta.url), 'utf8');
            const trimmed = svg.trimStart();
            expect(
                trimmed.startsWith('<svg') || (trimmed.startsWith('<?xml') && trimmed.includes('<svg')),
                `${key} has svg root`,
            ).toBe(true);
            expect(svg, `${key} script`).not.toMatch(/<script\b/i);
            expect(svg, `${key} foreignObject`).not.toMatch(/<foreignObject\b/i);
            expect(svg, `${key} iframe/object/embed`).not.toMatch(/<(?:iframe|object|embed|image)\b/i);
            expect(svg, `${key} entity`).not.toMatch(/<!ENTITY\b/i);
            expect(svg, `${key} event handler`).not.toMatch(/\son[a-z]+\s*=/i);
            expect(svg, `${key} javascript uri`).not.toMatch(/javascript:/i);
            expect(svg, `${key} remote href`).not.toMatch(/(?:xlink:)?href\s*=\s*["'](?:https?:)?\/\//i);
            const urls = svg.match(/https?:\/\/[^"'\s>]+/gi) ?? [];
            for (const url of urls) {
                expect(url, `${key} only w3.org namespaces`).toMatch(/^https?:\/\/www\.w3\.org\//i);
            }
        }
    });

    it('keeps the frontend brand registry in sync with the manifest', () => {
        expect(Object.keys(PROVIDER_BRAND_ASSETS).sort()).toEqual(activeKeys);
        for (const key of activeKeys) {
            const entry = manifest.providers[key];
            const asset = PROVIDER_BRAND_ASSETS[key];
            expect(asset.key, `${key} registry key`).toBe(key);
            expect(asset.alt, `${key} registry alt`).toBe(entry.alt);
            expect(asset.status, `${key} registry status`).toBe(entry.status);
            expect(asset.variant, `${key} registry variant`).toBe(entry.variant);
            expect(asset.background, `${key} registry background`).toBe(entry.background);
            expect(asset.src, `${key} local import`).toBeTruthy();
            expect(asset.src, `${key} not remote`).not.toMatch(/^(?:https?:)?\/\//i);
        }
        expect(Object.keys(PROVIDER_BRAND_FALLBACKS).sort()).toEqual(fallbackKeys);
        for (const key of fallbackKeys) {
            const entry = manifest.providers[key];
            const fallback = PROVIDER_BRAND_FALLBACKS[key];
            expect(fallback.alt, `${key} fallback alt`).toBe(entry.alt);
            expect(fallback.label, `${key} fallback label`).toBe(entry.recommended_label ?? entry.alt);
        }
    });
});
