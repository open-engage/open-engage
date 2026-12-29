# card

2026-12-28 — regenerated via `npx shadcn@latest apply --preset becIkRR1E` (base-sera golden pair) — migrated to the new shadcn setup

## Changed

- `resources/js/components/ui/card.tsx`: Regenerated from the `base-sera` registry (Base UI + Phosphor icons + `cn`).
- Leftover scan: `grep -n "radix-ui\|@radix-ui"` on this component's file is clean.
Overview, detail pages and dialogs use the regenerated Card composition unchanged; `CardHeader`/`CardTitle`/`CardDescription`/`CardContent` still map to the same exports.

## Left alone

- Unrelated app files that consume the component through its stable exports were not rewritten beyond required prop/icon updates.

## Behavior changes

- Base UI primitives and `cn` (from `cn`) replace the previous Radix / clsx+tailwind-merge stack where applicable; visual styling follows the `base-sera` preset (indigo theme, sharp corners, uppercase tracking, Raleway/Noto Sans).
- Icon imports use the preset icon library `@phosphor-icons/react`.

## Verify by hand

- Render a page that uses this component, check keyboard focus and close behavior, and confirm there are no console errors.
