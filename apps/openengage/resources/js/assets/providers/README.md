# Provider logo asset pack

Local SVG marks for channel providers, consumed by W6 (`providerBrand.ts`) through `manifest.json`.

## Rules

- Assets are stored locally and imported by Vite; never hotlink provider logos or fetch them at runtime.
- Every non-fallback asset has an entry in `manifest.json` with source URL, terms URL, license note, variant, background treatment, download date, original file name, and source SHA-256.
- `background: "light"` means the console must render the mark on a neutral light brand plate (the console is dark). Do not place dark wordmarks directly on `--card`.
- Default files are safe on a light plate. No recoloring, cropping, distortion, or tracing was applied. `sendgrid.svg` and `twilio.svg` are official horizontal lockups, not square icons; use `object-contain` within the brand plate.
- Fallback entries have no local file; render a monogram/text fallback using the `alt`/`recommended_label` value. Providers marked `fallback` need brand/legal approval before adding a mark.

## Attribution and trademarks

All third-party logos and trademarks remain the property of their respective owners. Inclusion here identifies a supported integration or provider and does not imply endorsement, sponsorship, or partnership. Use of each mark is subject to the vendor's brand and trademark terms linked in `manifest.json`; several entries (notably Amazon SES, Twilio, SendGrid, Postmark, Vonage, and the APNs fallback) require owner/legal review before commercial release.

Simple Icons assets (`vonage.svg`) come from Simple Icons 16.42.0. The Simple Icons project is licensed CC0-1.0, but its disclaimer notes that per-icon licensing may vary and trademark rights are not waived.

`openengage_in_app.svg` is Open-Engage's own mark (extracted from the inline `BrandMark` in `DashboardLayout.tsx`). `signed_webhook.svg` is a generic built-in webhook glyph from Phosphor Icons (MIT, `@phosphor-icons/react` 2.1.10), not a vendor logo; retain Phosphor Icons attribution in project notices.
