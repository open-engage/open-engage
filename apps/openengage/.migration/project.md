# project

2026-12-28 — whole-project shadcn preset application + Base UI migration — complete

## Changed

- Installed the shadcn skills: `npx skills add shadcn/ui -g -s '*'` (`shadcn`, `migrate-radix-to-base` in `~/.agents/skills`).
- Initialized the dashboard project with `npx shadcn@latest init --preset becIkRR1E -y --force --no-reinstall` (creates `components.json`, adds `@base-ui/react`, `@phosphor-icons/react`, `@fontsource-variable/raleway`, `@fontsource-variable/noto-sans`, `cn`, `shadcn`; rewrites `resources/js/lib/utils.ts` to `export { cn } from "cn"`).
- Ran the requested command: `npx shadcn@latest apply --preset becIkRR1E -y`. It regenerated all 13 existing UI wrappers to `base-sera` (alert, badge, button, card, dialog, dropdown-menu, input, label, sheet, skeleton, sonner, table, tabs) and updated `resources/css/app.css` tokens/fonts (`--primary` indigo, zinc neutrals, Raleway + Noto Sans, `shadcn/tailwind.css`).
- Added the remaining shadcn components needed by the app: `toast`, `field`, `separator`, `textarea`, `native-select`, `alert-dialog`, `empty`, `toggle-group`, `toggle`, `spinner`, `checkbox`.
- Removed the old version: `ui/sonner.tsx`, raw `<select>`/`<textarea>`/checkbox inputs, `selectClass`/`textareaClass`, `asChild` props, `lucide-react` icons, and the dependencies `@radix-ui/*`, `lucide-react`, `sonner`, `next-themes`, `clsx`, `tailwind-merge`.
- Deleted the old Laravel starter leftovers (`resources/js/pages/Welcome.tsx`, `resources/js/welcome/artwork.tsx`, `src/http/handlers/welcome.rs`, `pub mod welcome`) and unused UI wrappers (`dropdown-menu`, `skeleton`, `spinner`).
- App-code sweep:
  - `lib/toast.ts` adapter over the Base UI shadcn toast manager; `Toaster` mounted around the Inertia App in `app.tsx`; all 13 `toast` consumers now import `lib/toast`.
  - All 22 icon-using files import from `@phosphor-icons/react`; icons in buttons use `data-icon="inline-start"`.
  - `components/forms.tsx`: `Field` wrapper over shadcn Field primitives, `ProblemAlert` over Alert, `JsonEditor` over Textarea.
  - `components/shared.tsx`: Empty components, Alert, Button render prop, Phosphor icons, new toast.
  - `components/confirm-dialog.tsx`: AlertDialog primitives.
  - `components/import-create-dialog.tsx`: Textarea + Checkbox + Field rows.
  - `components/segments/RuleBuilder.tsx` / `RuleEditor.tsx`: Toggle/ToggleGroup, NativeSelect, Badge, Label, Button/Input, Phosphor icons, Alert.
  - All dashboard pages: Phosphor icons, NativeSelect for every select, Checkbox for checkboxes, Textarea in template form, `Button render` for link buttons, `sm:max-w-*` dialog sizes.
  - `layouts/DashboardLayout.tsx`: Phosphor nav icons, Base UI Sheet trigger via `render`, new toast, no local Toaster.
  - `vite.config.ts` / `vitest.config.ts`: `@` alias to `resources/js` for the shadcn registry imports.
  - `components/ui/dialog.tsx`: kept a small wrapper customization for tall forms (`max-h-[90vh] overflow-y-auto`, `sm:max-w-lg`).
- Derived leftover count: **0 wrappers remain on Radix** (grep for `radix-ui|@radix-ui|lucide-react|sonner` across `resources/js` and `package.json` is empty).

## Left alone

- No unrelated files were touched.
- Non-registry libraries (`@inertiajs/react`, Tailwind, Laravel Vite plugin, `vite-plus`) untouched.

## Behavior changes

- Base UI dialog/sheet/alert-dialog/tabs/toggle primitives replace Radix equivalents; focus handling and keyboard behavior follow Base UI/shadcn `base-sera`.
- Toasts now use Base UI Toast with `type` icons; `lib/toast.ts` preserves the `success/error/info/warning(title, { description })` call shape.
- Preset theme changes to Sera: indigo primary, zinc base, sharp corners, uppercase tracking, Raleway/Noto Sans fonts.

## Verify by hand

- `npx tsc --noEmit`, `npm run test:unit` (30 passed), `npm run build`, `vp check --no-fmt` (0 errors; pre-existing warnings only).
- Browser: login, all 10 dashboard pages render with zero page errors, segment create/edit dialogs save with Base UI toast, import checkbox toggles, alert-dialog confirm opens/cancels, Sends Tabs switch.
