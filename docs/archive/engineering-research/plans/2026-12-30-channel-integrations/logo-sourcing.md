# W10 — Provider logo sourcing notes

Date: 2026-12-30 · Assets: `apps/openengage/resources/js/assets/providers/` · Manifest: `manifest.json`

## Result matrix

| Key | Status | File | Source | Caveat |
| --- | --- | --- | --- | --- |
| `ses` | official | `ses.svg` | AWS Architecture Icons package (arch icon `Arch_Amazon-Simple-Email-Service_64.svg`) | AWS architecture-icon/trademark review recommended for marketplace listing use. |
| `sendgrid` | official | `sendgrid.svg` | Inline header logo on `sendgrid.com/en-us` | Horizontal Twilio SendGrid lockup; Twilio/SendGrid brand portal is gated. Brand review needed. |
| `mailgun` | official | `mailgun.svg` | `mailgun.com` theme asset `logo-mailgun-icon.svg` | Sinch/Mailgun brand terms review. |
| `postmark` | official | `postmark.svg` | `postmarkapp.com/images/logo-stamp-simple.svg` | No public Postmark brand kit located; official site stamp mark used; brand permission review. |
| `resend` | official | `resend.svg` | Resend brand kit `resend-icon-black.svg` | Approved black icon; follow Resend brand guidelines. |
| `twilio` | official | `twilio.svg` | `twilio.com` asset `twilio.svg` | Twilio removed from Simple Icons (PR #13389); brand portal gated; Twilio trademark terms review. |
| `vonage` | simple_icons | `vonage.svg` | Simple Icons 16.42.0 `vonage` | Vonage brand portal blocks automated download; Simple Icons CC0 with trademark caveat; verify Vonage guidelines. |
| `plivo` | official | `plivo.svg` | Plivo brand kit zip (Google Drive link on `plivo.com/brand`) | Logo symbol on white; preserve clearspace, no alteration. |
| `fcm` | official | `fcm.svg` | Firebase brand assets `Product_Logomark_Cloud_Messaging_Full_Color.svg` | Follow Firebase brand guidelines. |
| `apns` | fallback | — | — | No official APNs logomark; Apple third-party trademark guidelines restrict Apple marks. Recommend monogram/text `APNs` + generic icon until brand/legal approval. |
| `onesignal` | official | `onesignal.svg` | OneSignal media kit `OneSignal-Logomark.svg` | Follow OneSignal media-kit brand guidelines. |
| `expo` | official | `expo.svg` | `expo/logos` `svg/logo-type-a.svg` (linked from `expo.dev/brand`) | Do not modify/recolor or imply endorsement. |
| `openengage_in_app` | own | `openengage_in_app.svg` | Extracted from inline `BrandMark` in `DashboardLayout.tsx` | Own mark; neutral dark fill on light plate. |
| `signed_webhook` | own | `signed_webhook.svg` | Phosphor Icons `WebhooksLogo` regular path (MIT, `@phosphor-icons/react` 2.1.10) | Generic built-in glyph, not a vendor logo; keep Phosphor MIT attribution. |

## W6 consumption notes

- Treat every mark as a local Vite import from `resources/js/assets/providers/<file>`. Never hotlink.
- Render on a neutral light brand plate (`background: "light"` for all entries). `sendgrid.svg` (597×150) and `twilio.svg` (133×48) are horizontal lockups; use `object-contain` with padding rather than cropping.
- `apns` has no file: render the monogram/text fallback (`APNs`) plus a generic push/bell icon. Do not display an Apple logo without approval.
- `vonage` and `resend`/`plivo`/`expo` marks are monochrome and rely on the light plate for contrast.
- All non-fallback entries were validated with `xmllint --noout`, contain a `viewBox`, and have no scripts, event handlers, external `href`, `<image>`, `foreignObject`, or embedded raster data.

## Blocked for owner/legal approval

- `apns` — Apple mark usage requires approval; fallback recorded.
- Commercial-release review recommended for Amazon SES (AWS icon terms), Twilio/SendGrid/Postmark (brand portals gated or no public kit), and Vonage (Simple Icons + brand portal inaccessible).
