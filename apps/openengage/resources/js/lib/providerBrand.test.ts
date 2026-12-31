import { describe, expect, it } from 'vitest';
import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

import { ProviderLogo } from '../components/providers/ProviderLogo';
import {
    PROVIDER_BRAND_ASSETS,
    PROVIDER_BRAND_FALLBACKS,
    brandFallbackLabel,
    providerBrandAsset,
    providerBrandFor,
} from './providerBrand';

describe('provider brand registry', () => {
    it('registers local W10 assets for every approved provider key', () => {
        for (const key of [
            'ses',
            'sendgrid',
            'mailgun',
            'postmark',
            'resend',
            'twilio',
            'vonage',
            'plivo',
            'fcm',
            'onesignal',
            'expo',
            'openengage_in_app',
            'signed_webhook',
        ]) {
            const asset = providerBrandAsset(key);
            expect(asset?.key).toBe(key);
            expect(asset?.src).toBeTruthy();
            expect(asset?.src.startsWith('http')).toBe(false);
            expect(asset?.status).not.toBe('fallback');
        }
        expect(PROVIDER_BRAND_FALLBACKS.apns.label).toBe('APNs');
    });

    it('resolves logo key before provider key and never reads remote src', () => {
        expect(providerBrandFor('ses')?.key).toBe('ses');
        expect(providerBrandFor('ses', { key: 'postmark' })?.key).toBe('postmark');
        expect(providerBrandFor('ses', { key: 'unknown' })?.key).toBe('ses');
        expect(providerBrandFor('apns')).toBeNull();
        expect(providerBrandAsset('missing')).toBeNull();
        expect(Object.values(PROVIDER_BRAND_ASSETS).every((asset) => !/^https?:/i.test(asset.src))).toBe(true);
    });

    it('falls back to brand labels and monograms', () => {
        expect(brandFallbackLabel('Apple Push Notification service', 'apns')).toBe('APNs');
        expect(brandFallbackLabel('Acme Mail')).toBe('AM');
        expect(brandFallbackLabel('Mailgun', null, 'MG')).toBe('MG');
        expect(brandFallbackLabel('', null, null)).toBe('?');
    });
});

describe('ProviderLogo', () => {
    it('renders a local img on the light plate and decorative alt by default', () => {
        const html = renderToStaticMarkup(
            React.createElement(ProviderLogo, {
                providerKey: 'ses',
                name: 'Amazon SES',
                logo: { key: 'ses', src: 'https://remote.example/ses.svg', alt: 'Amazon SES' },
            }),
        );
        expect(html).toContain('<img');
        expect(html).toContain('alt=""');
        expect(html).not.toContain('https://remote.example');
        expect(html).toContain('bg-white');
        expect(html).toContain('object-contain');
    });

    it('exposes alt text when not adjacent to a visible label', () => {
        const html = renderToStaticMarkup(
            React.createElement(ProviderLogo, { providerKey: 'twilio', name: 'Twilio', decorative: false }),
        );
        expect(html).toContain('alt="Twilio"');
    });

    it('falls back to APNs text for W10 fallback keys and monograms for unknown providers', () => {
        const apns = renderToStaticMarkup(
            React.createElement(ProviderLogo, {
                providerKey: 'apns',
                name: 'Apple Push Notification service',
                size: 'sm',
            }),
        );
        expect(apns).not.toContain('<img');
        expect(apns).toContain('APNs');

        const unknown = renderToStaticMarkup(
            React.createElement(ProviderLogo, { providerKey: 'acme', name: 'Acme Mail', decorative: false }),
        );
        expect(unknown).not.toContain('<img');
        expect(unknown).toContain('AM');
        expect(unknown).toContain('role="img"');
        expect(unknown).toContain('aria-label="Acme Mail"');
    });
});
