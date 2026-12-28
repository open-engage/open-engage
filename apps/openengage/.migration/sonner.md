# sonner

2026-12-28 — regenerated via `npx shadcn@latest apply --preset becIkRR1E` (base-sera golden pair) — removed; replaced by Base UI toast

## Changed

- `resources/js/components/ui/sonner.tsx`: Regenerated from the `base-sera` registry (Base UI + Phosphor icons + `cn`).
- Leftover scan: `grep -n "radix-ui\|@radix-ui"` on this component's file is clean.
Removed `resources/js/components/ui/sonner.tsx` and the `sonner` + `next-themes` dependencies. Toasts use the new Base UI `toast` component via the `lib/toast.ts` adapter; `Toaster` is mounted around the Inertia App in `app.tsx`.

## Left alone

- Unrelated app files that consume the component through its stable exports were not rewritten beyond required prop/icon updates.

## Behavior changes

- Base UI primitives and `cn` (from `cn`) replace the previous Radix / clsx+tailwind-merge stack where applicable; visual styling follows the `base-sera` preset (indigo theme, sharp corners, uppercase tracking, Raleway/Noto Sans).
- Icon imports use the preset icon library `@phosphor-icons/react`.

## Verify by hand

- Render a page that uses this component, check keyboard focus and close behavior, and confirm there are no console errors.
