/** Local provider brand registry backed by W10 assets (`assets/providers`).
 *
 *  Status comes from `assets/providers/manifest.json`:
 *  - official / simple_icons / own → local SVG imported through Vite
 *  - fallback / missing → no `<img>`; callers render the monogram/text fallback
 *
 *  No remote URLs are stored or fetched. The server manifest's `logo.src`
 *  (`/provider-logos/{key}.svg`) is intentionally ignored in the frontend; we
 *  resolve the same key to the bundler-hashed local asset instead.
 */

import expoLogo from '../assets/providers/expo.svg';
import fcmLogo from '../assets/providers/fcm.svg';
import mailgunLogo from '../assets/providers/mailgun.svg';
import onesignalLogo from '../assets/providers/onesignal.svg';
import openengageInAppLogo from '../assets/providers/openengage_in_app.svg';
import plivoLogo from '../assets/providers/plivo.svg';
import postmarkLogo from '../assets/providers/postmark.svg';
import resendLogo from '../assets/providers/resend.svg';
import sendgridLogo from '../assets/providers/sendgrid.svg';
import sesLogo from '../assets/providers/ses.svg';
import signedWebhookLogo from '../assets/providers/signed_webhook.svg';
import twilioLogo from '../assets/providers/twilio.svg';
import vonageLogo from '../assets/providers/vonage.svg';

export type BrandAssetStatus = 'official' | 'simple_icons' | 'own';

export interface BrandAsset {
    key: string;
    src: string;
    alt: string;
    /** W10 entries all require the neutral light plate on the dark console. */
    background: 'light';
    variant: 'color' | 'mono' | 'monochrome';
    status: BrandAssetStatus;
    /** Horizontal lockups (sendgrid, twilio) need object-contain, never crop. */
    lockup?: boolean;
}

export const PROVIDER_BRAND_ASSETS: Readonly<Record<string, BrandAsset>> = {
    ses: { key: 'ses', src: sesLogo, alt: 'Amazon SES', background: 'light', variant: 'color', status: 'official' },
    sendgrid: {
        key: 'sendgrid',
        src: sendgridLogo,
        alt: 'SendGrid',
        background: 'light',
        variant: 'color',
        status: 'official',
        lockup: true,
    },
    mailgun: {
        key: 'mailgun',
        src: mailgunLogo,
        alt: 'Mailgun',
        background: 'light',
        variant: 'color',
        status: 'official',
    },
    postmark: {
        key: 'postmark',
        src: postmarkLogo,
        alt: 'Postmark',
        background: 'light',
        variant: 'color',
        status: 'official',
    },
    resend: { key: 'resend', src: resendLogo, alt: 'Resend', background: 'light', variant: 'mono', status: 'official' },
    twilio: {
        key: 'twilio',
        src: twilioLogo,
        alt: 'Twilio',
        background: 'light',
        variant: 'color',
        status: 'official',
        lockup: true,
    },
    vonage: {
        key: 'vonage',
        src: vonageLogo,
        alt: 'Vonage',
        background: 'light',
        variant: 'monochrome',
        status: 'simple_icons',
    },
    plivo: { key: 'plivo', src: plivoLogo, alt: 'Plivo', background: 'light', variant: 'mono', status: 'official' },
    fcm: {
        key: 'fcm',
        src: fcmLogo,
        alt: 'Firebase Cloud Messaging (FCM)',
        background: 'light',
        variant: 'color',
        status: 'official',
    },
    onesignal: {
        key: 'onesignal',
        src: onesignalLogo,
        alt: 'OneSignal',
        background: 'light',
        variant: 'color',
        status: 'official',
    },
    expo: { key: 'expo', src: expoLogo, alt: 'Expo', background: 'light', variant: 'mono', status: 'official' },
    openengage_in_app: {
        key: 'openengage_in_app',
        src: openengageInAppLogo,
        alt: 'Open-Engage In-App',
        background: 'light',
        variant: 'monochrome',
        status: 'own',
    },
    signed_webhook: {
        key: 'signed_webhook',
        src: signedWebhookLogo,
        alt: 'Signed webhook',
        background: 'light',
        variant: 'monochrome',
        status: 'own',
    },
};

/** W10 `fallback` entries (no local file). `apns` needs brand/legal approval before adding an Apple mark. */
export const PROVIDER_BRAND_FALLBACKS: Readonly<Record<string, { label: string; alt: string }>> = {
    apns: { label: 'APNs', alt: 'Apple Push Notification service (APNs)' },
};

/** Resolve a manifest logo key or provider key to a local asset, or null for fallback/unknown. */
export function providerBrandAsset(key: string | null | undefined): BrandAsset | null {
    if (!key) return null;
    return PROVIDER_BRAND_ASSETS[key] ?? null;
}

/** Resolve from the server logo object first, then provider key. Never reads `logo.src`. */
export function providerBrandFor(
    providerKey: string | null | undefined,
    logo?: { key?: string | null } | null,
): BrandAsset | null {
    return providerBrandAsset(logo?.key) ?? providerBrandAsset(providerKey);
}

export function brandFallbackLabel(
    name: string | null | undefined,
    providerKey?: string | null,
    short?: string | null,
): string {
    const known = providerKey ? PROVIDER_BRAND_FALLBACKS[providerKey] : undefined;
    if (known) return known.label;
    if (short && short.trim()) return short.trim();
    const trimmed = (name ?? providerKey ?? '').trim();
    if (!trimmed) return '?';
    const words = trimmed.split(/[\s._-]+/).filter(Boolean);
    if (words.length >= 2) {
        return `${words[0][0] ?? ''}${words[1][0] ?? ''}`.toUpperCase();
    }
    return trimmed.slice(0, 2).toUpperCase();
}
