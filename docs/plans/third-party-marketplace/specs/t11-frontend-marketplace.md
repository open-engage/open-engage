# t11 — Frontend UI: Marketplace, 4-step Connector Setup wizard, Sync Runs & Delivery Inspector

Worker **t11**. Build the React/Inertia frontend for the refactored third-party integrations marketplace. Backend handlers (`t08`, `t09`, `t10`) are being built in parallel against the EXACT wire contract in `CONTRACTS.md` and `t10`'s spec — do not change API URLs or field names to guesswork; follow the contract below strictly.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §5.3 API endpoints, §5.4 Inertia props (with `t10` prop shapes noted below), §6 TypeScript types, §7 `target` keys and mapping direction convention.
2. `docs/plans/third-party-marketplace/PLAN.md` — §5 providers matrix and §6 user flows & Stitch screen mapping. **Visual reference**: Stitch project `16224502689391426209` screens we designed:
   - `Marketplace — Discover & Connected Apps` (`node_7996641846208419697`)
   - `Connector Setup — Connect Meta (Wizard)` (`node_8255014988110076207`)
   - `Sync Runs & Delivery Inspector` (`node_1265031626732512867`)
   Match their structure, hierarchy and dark Open-Engage shell via `DashboardLayout` and theme tokens.
3. Code patterns in repo (READ THESE before writing imports/props):
   - `apps/openengage/resources/js/pages/Dashboard/Integrations.tsx` and `lib/integrations.ts` and `lib/integrations.test.ts` (existing page you are refactoring)
   - `apps/openengage/resources/js/pages/Dashboard/Destinations.tsx` — GOLD reference for how this codebase writes Inertia pages calling `/v1` APIs: `usePermissions()` from `../../lib/session` (`const { csrf, canManage } = usePermissions()`), `apiGet`, `apiPost`, `apiPatch`, `apiDelete` from `../../lib/api` called with `{ csrf, quiet: true }` (and `{ csrf, quiet: true }` on DELETE too — check `apiDelete` options signature: `apiDelete(url, { csrf, quiet: true })`), `router.reload` / `router.get` from `@inertiajs/react`, `ConfirmDialog` from `../../components/confirm-dialog`, `Field`, `ProblemAlert` from `../../components/forms`, `CopyButton`, `EmptyState`, `JsonView`, `PageHeader`, `StatusBadge`, `Ts` from `../../components/shared`, `Table` parts from `../../components/ui/table`, `Dialog` parts from `../../components/ui/dialog`, `Select` parts from `../../components/ui/select` (or native `<select>` styled with theme classes — native `<select>` with `h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground` is super reliable and avoids Radix/Base-UI Select API differences — prefer styled native `<select>` or copy `Destinations.tsx` `Select` usage verbatim).
   - Read `apps/openengage/resources/js/components/ui/sheet.tsx`, `components/ui/badge.tsx`, `components/shared.tsx` (or `components/shared/index.ts` — locate exact path of `../../components/shared` via `ls`/`glob`) and `components/forms.tsx` to confirm exact exported component names & prop types (`JsonView` props — check what props `JsonView` accepts in `Destinations.tsx` usage, e.g. `value` prop!).

## You may edit / create (STRICT — touch NO other files!)
Edit existing:
- `apps/openengage/resources/js/pages/Dashboard/Integrations.tsx`
- `apps/openengage/resources/js/lib/integrations.ts`
- `apps/openengage/resources/js/lib/integrations.test.ts` (only if needed to keep tests accurate — keep testing real public behavior, don't delete coverage just to pass!)
- `apps/openengage/resources/js/lib/navigation.ts` (OPTIONAL — only to add a `secondary: true` nav item for `/integrations/sync-runs` if you want it in command search; if you edit `navigation.ts`, also update `navigation.test.ts` to match and never break existing expectations)
- `apps/openengage/resources/js/lib/navigation.test.ts` (only if `navigation.ts` changed)

Create new:
- `apps/openengage/resources/js/lib/connectors.ts`
- `apps/openengage/resources/js/lib/connectors.test.ts`
- `apps/openengage/resources/js/pages/Dashboard/ConnectorSetup.tsx`
- `apps/openengage/resources/js/pages/Dashboard/ConnectorRuns.tsx`
- `apps/openengage/resources/js/components/connectors/*.tsx` (optional sub-components you create under this directory — keep module names clean, e.g. `ConnectionSheet.tsx`, `FlowRowActions.tsx`, `FieldMappingEditor.tsx` — do NOT create `mod` collisions with other pages; ONLY files under `apps/openengage/resources/js/components/connectors/`!).

Do NOT edit `DashboardLayout`, `SegmentDetail.tsx`, `JourneyDetail.tsx`, `Overview.tsx`, `Destinations.tsx`, `package.json`, CSS files, or backend files. Never run `git checkout`/`git reset`. Never run `vitest`, `npm run build`, or `tsc` loops waiting on other workers — you MAY run one targeted `npx tsc --noEmit`? No — project `types:check` checks whole project which includes other files; skip running checks during wave (tests run after all development completes per user instruction). Instead be meticulous with imports and TypeScript types yourself!

## Theme & shell rules (critical — user rejected mismatched shells earlier!)
- EVERY page root wraps in `<DashboardLayout>` and sets `<Head title="..." />`.
- Use ONLY existing theme classes like `Integrations.tsx`/`Destinations.tsx` do: `bg-card`, `text-card-foreground` (or `text-foreground`), `bg-muted`, `bg-muted/40`, `bg-primary`, `text-primary-foreground` (check what `Button` uses — use `<Button>` component for buttons rather than manual button colors so variants stay native!), `bg-primary-tint`, `text-on-primary-tint`, `text-muted-foreground`, `border-border`, `bg-warning-tint`, `text-on-warning-tint`, `text-destructive`, `text-success` (`StatusBadge` already styles statuses — check `StatusBadge` in `components/shared` and reuse it where possible!). Do NOT hardcode white backgrounds (`bg-white`, `bg-gray-50`, hex `#fff` backgrounds) or rebuild sidebar/topbar/logo. Provider monogram badges MAY use inline accent tint `style={{ backgroundColor: `${accent}1f`, borderColor: `${accent}44`, color: accent }}` where `accent` is a light hex from manifest (defaults from `connectors.ts` fallback `#60A5FA`).
- Never write tokens/secrets to `localStorage` or `sessionStorage`, never log credentials with `console.log`, never include secret values in URLs.

## API calls & CSRF (exact)
- `const { role, canManage, csrf } = usePermissions();` (`usePermissions` in `lib/session.ts` returns `csrf` and `canManage` — read `session.ts` to verify exact property names and `role` type!).
- `apiGet<T>(url, { quiet: true })`, `apiPost<T>(url, body, { csrf, quiet: true })`, `apiPatch<T>(url, body, { csrf, quiet: true })`, `apiDelete<T>(url, { csrf, quiet: true })` (verify `apiDelete` signature in `lib/api.ts` — takes `(path: string, opts: RequestOptions = {})` and `RequestOptions` has `csrf?: string | null` — yes we read `api.ts` earlier: `apiDelete<T = unknown>(path: string, opts: RequestOptions = {})`!). Always check `res.ok` before reading `res.data`, and on `!res.ok` display `res.error?.detail || res.error?.title || 'Request failed'` inline (and `res.error?.code` optionally as small code tag).
- After mutations that change lists/flows, call `router.reload({ only: [...] })` from `@inertiajs/react` to refresh Inertia props (and also update local state from returned objects where instant feedback matters, e.g. wizard `flow` state).

---

## 1. `lib/connectors.ts` and `lib/connectors.test.ts` (new)

Write all types in CONTRACTS §6 (`ConnectorProviderId`, `FlowKind`, `ConnectorConnection`, `ConnectorFlow`, `ConnectorDelivery`, `SyncStats`, `ConnectorManifestField`, `ConnectorCapability`, `ConnectorManifest`) plus:
- `ConnectorRoadmapItem { id: string; name: string; category?: string; status?: string }`
- `SegmentOption { segment_id: string; name: string; member_count?: number }`
- `IntegrationSummary { connected_apps: number; active_flows: number; delivered_24h: number; needs_attention: number }`
Pure functions (unit-test them in `lib/connectors.test.ts` — meaningful behavior assertions, no implementation detail tests):
- `connectorProviderFallbacks(): Record<string, { name: string; category: string; accent: string; short: string }>` — static fallback branding map for the 7 providers in case a manifest isn't in list.
- `filterConnectorsBySearch<T extends { name: string; keywords?: string; category: string }>(entries: T[], query: string, category: string): T[]` — every whitespace-separated word of query matches in lowercase `(name + keywords + category)` AND `category` empty/`'All'` or exact match. (Or use `filterIntegrations` from `integrations.ts` on `IntegrationEntry` — for `IntegrationEntry` use existing `filterIntegrations` and test it; write `filterConnectorsBySearch` for manifests/connections if needed.)
- `flowKindLabel(kind: string): string` — `audience_sync`→`'Audience sync'`, `event_forward`→`'Event forwarding'`, `record_sync`→`'Contact sync'`, `notification`→`'Notification'` (unknown → returns input).
- `deliveryStatusLabel(status: string): string` — `delivered`→`'Delivered'`, `partial`→`'Partial'`, `dead`→`'Needs action'`, `failed`→`'Retrying'`, `pending`→`'Queued'`, `processing`→`'Processing'`, `cancelled`→`'Cancelled'` (unknown → input).
- `deliveryStatusBadgeValue(status: string): string` — maps to `StatusBadge`-friendly values or use custom pill `<span>` classes — write `deliveryBadgeClass(status: string): string` returning theme-token classes (`bg-success-tint text-on-success-tint` — verify `success-tint` tokens exist in app CSS: `Integrations.tsx` uses `bg-warning-tint text-on-warning-tint`, `StatusBadge` uses success classes — check `StatusBadge` implementation in `components/shared` and either call `<StatusBadge value={status} />` directly for standard values or use classes you SEE in `StatusBadge` source! Best: use `<StatusBadge value={status} />` for connection status and write small pill using exact classes seen in `StatusBadge` for delivery statuses).
- `targetSummary(flow: Pick<ConnectorFlow, 'kind' | 'target'>): string` — concise human summary from `target`: for `audience_sync` `audience_id` / `user_list_resource_name` / `list_id` / `audience_name` (whichever present, fallback `'Auto-create target audience'`); `event_forward` `pixel_id`/`pixel_code`/`measurement_id` summary; `notification` `channel` summary; never include secrets (none in `target`).
- `accountSummary(conn: ConnectorConnection): string` — from `public_config` known non-secret keys `ad_account_id`, `customer_id`, `advertiser_id`, `measurement_id`, `server_prefix` joined with `' · '` (first 2 present), fallback `'Credentials saved (encrypted)'`. Never dump whole `public_config` object raw into UI text (avoid showing unintended keys).
- `normalizeList<T>(input: unknown): T[]` — accepts either an array `T[]` OR `{ data: T[] }` and returns `T[]` (or `[]` for anything else) — USE THIS for `segments`, `manifests`, `connections`, `flows` so Inertia prop wrapper variations can never break rendering!
- `extractNextCursor(input: unknown): string | null` — reads `.next_cursor` string or null from `PageList`-like object.
- `parseEventMappingRows(target: Record<string, unknown>): Array<{ from: string; to: string }>` and `rowsToEventMappings(rows): { event_mappings: Record<string, string>; event_names: string[] }` (skips blank `from` rows; `event_names` = trimmed `from` keys list — used in wizard Step 3!).
- `parseFieldMappingRows(map: unknown): Array<{ from: string; to: string }>` and `rowsToStringMap(rows): Record<string, string>` for `field_mappings` / `param_mapping` / `merge_fields` (`source → destination` direction everywhere — UI columns `From (Open-Engage)` and `To (destination)`!).
- `formatFailureReasons(failureSummary: unknown): Array<{ reason: string; count: number; retriable: boolean }>` — safely parses unknown/array into clean typed items.

In `lib/connectors.test.ts`: write vitest `describe`/`it`/`expect` unit tests for these pure functions (`flowKindLabel`, `deliveryStatusLabel`, `targetSummary` per kind, `accountSummary` never leaks unknown public_config keys, `normalizeList` both shapes + null, `rowsToEventMappings` + `parseEventMappingRows` roundtrip, `rowsToStringMap` direction, `formatFailureReasons` non-array handling). Do NOT run vitest.

Also update `lib/integrations.ts` `IntegrationEntry` to add optional fields: `connector_provider?: string; entry_type?: string; ui_status?: string; connected_count?: number; total_count?: number; attention_count?: number; capabilities_summary?: string[]; accent?: string; short?: string; supports_oauth?: boolean; oauth_configured?: boolean; manifest?: ConnectorManifest;` (`import type { ConnectorManifest } from './connectors';`). Keep all existing exports & behavior of `integrationCategories`, `filterIntegrations`, `isFiltered`, `EMPTY_INTEGRATION_FILTERS` intact so `lib/integrations.test.ts` keeps passing unchanged!

---

## 2. `Integrations.tsx` — Marketplace page (`/integrations`)

Props interface (all fields passed by `t10` — read them defensively with defaults so page never crashes even on partial props):
```ts
interface Props {
    integrations: PageList<IntegrationEntry> | { data: IntegrationEntry[] };
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    flows?: { data?: ConnectorFlow[] } | ConnectorFlow[];
    summary?: Partial<IntegrationSummary>;
    roadmap?: ConnectorRoadmapItem[];
    env?: Record<string, boolean>;
    filters?: { q?: string | null; category?: string | null; tab?: string | null; connection_id?: string | null; segment_id?: string | null };
    indicators_unavailable?: boolean;
    error?: ErrorInfo;
    session?: SessionInfo;
}
```
Normalize `entries = integrations.data ?? []`, `connectionList = normalizeList<ConnectorConnection>(connections)`, `flowList = normalizeList<ConnectorFlow>(flows)`, `segment` filter from `filters?.segment_id`.

Layout & features:
- `<DashboardLayout><Head title="Integrations" /><PageHeader title="Integration Marketplace" description="Connect third-party ad, analytics, CRM and messaging tools. Activate segments and events where your customers already are.">`:
  - Header action buttons: `<Button variant="outline" size="sm" render={<Link href="/integrations/sync-runs" />}>Sync runs</Button>` and `<Button variant="outline" size="sm" render={<Link href="/destinations" />}>Webhooks</Button>` (and `<Button variant="outline" size="sm" render={<Link href="/delivery-logs" />}>Delivery Logs</Button>` — keep existing links working!). Check `Button` `render` prop pattern in `Integrations.tsx` — existing `Integrations.tsx` uses `<Button variant="outline" size="sm" render={<Link href="/destinations" />}>` so copy that exact `render={<Link ... />}` pattern (Base UI button `render` prop — good to copy verbatim!).
- Error banner via `{error ? <ErrorState error={error} /> : null}` and `indicators_unavailable` warning banner (keep accessible `role="status"` and `WarningCircleIcon` like current file).
- KPI strip (4 cards): `Connected apps` (`summary?.connected_apps ?? connectionList.filter(c => c.status === 'connected').length`), `Active flows` (`summary?.active_flows ?? flowList.filter(f => f.status === 'active').length`), `Delivered batches (24h)` (`summary?.delivered_24h ?? 0` formatted with `toLocaleString()`), `Needs attention` (`summary?.needs_attention ?? connectionList.filter(c => c.status === 'needs_attention').length`). Show real numbers only.
- Tabs row (`role="tablist"`): buttons `Discover`, `Connected apps` (count badge), `Flows` (count badge), and a `<Link href="/integrations/sync-runs">Sync runs →</Link>` link styled like a tab. Initial tab from `filters?.tab` if one of `discover`/`connected`/`flows` else `'discover'` (use `React.useState` initialized from `filters?.tab` — and `key` on component or `useEffect` to sync if `filters?.tab` changes via Inertia navigation).
- Permission helper `scopeSatisfied` from existing `Integrations.tsx` kept for built-in cards (`entry.requires_scope`) and `canManage` for third-party connection/flow mutations. When user lacks admin (`!canManage`), show a clean inline note on Connect/manage areas (`"Ask a workspace administrator to connect third-party apps."` — still allow viewing catalog and details!).

### Discover tab
- Search input (`Input` with `MagnifyingGlassIcon` like current page — placeholder `"Search Meta, Google, TikTok, HubSpot, Slack…"`) and category filter buttons (`''` label `'All'` + categories from `integrationCategories(entries)` using `Button` variant `default` when active else `outline` — existing `Integrations.tsx` already has exact this UI — reuse it!). Note `filterIntegrations(entries, { query, category })` already filters exact category and multi-word query — use it!
- Cards grid `grid gap-4 md:grid-cols-2 xl:grid-cols-3` like existing page:
  - For **third-party connector cards** (`entry.connector_provider` or `entry.entry_type === 'connector'`):
    - Top row: monogram badge (`size-10 rounded-md grid place-items-center font-semibold` with accent inline tint using `entry.accent || fallback.accent` and `entry.short || name[0]`) + `<StatusBadge>` or pill showing `ui_status` label: `ui_status === 'not_connected'` → muted pill `"Not connected"`, `ui_status === 'connected'` → `"Connected"` (`StatusBadge value="configured"` or custom span with classes copied from `StatusBadge` for `configured` — inspect `StatusBadge` source and use `<StatusBadge value={...} />` with appropriate existing status value OR a clean text pill with `text-success`/`text-muted-foreground`), `ui_status === 'needs_attention'` → `"Needs attention"` (warning styling). Use clean `<span>` with border and `text-xs` + existing theme color tokens you verified.
    - Title `entry.name` and subtitle `entry.provider` (e.g. `"Meta (Facebook & Instagram)"` — avoid duplicate if `entry.provider` starts with `entry.name` like `"Meta..."` — show `entry.provider` only when `entry.provider !== entry.name` and `!entry.provider.startsWith(entry.name + ' ')`? Simpler: subtitle `entry.category` — clean!).
    - `<p>` body `entry.purpose`.
    - Capability chips row: `(entry.capabilities_summary ?? []).slice(0, 3)` as small bordered `rounded bg-muted/40 px-2 py-0.5 text-xs text-muted-foreground`.
    - Expandable `<details className="...border-t border-border pt-3"><summary>Setup details & data exchanged</summary>` listing `prerequisites` and `data_exchanged` from `entry` (so TikTok 1,000 rule and Google developer token requirement are visible right on the card!).
    - Footer actions:
      - When `!canManage`: permission note text.
      - When `canManage` and `connected_count === 0` (or `ui_status === 'not_connected'`): `<Button size="sm" render={<Link href={`/integrations/setup?provider=${entry.connector_provider}`} />}>Connect</Button>` (or `onClick={() => router.visit(...)}` — use `<Button size="sm" onClick={() => router.visit(href)}>Connect</Button>` — plain `onClick` + `router.visit` avoids `render` typing issues and works with every Button variant! Verify `Button` accepts `onClick` — yes all buttons do!). Primary `Button` default variant for Connect.
      - When connected: `Manage` button (opens `ConnectionSheet` for this provider — local state `managingProvider: string | null`) and `Add flow` secondary/outline button (`router.visit('/integrations/setup?provider=' + entry.connector_provider)`).
  - For **built-in cards** (`entry_type === 'builtin'` or no `connector_provider`): render existing card layout from current `Integrations.tsx` almost verbatim (icon from `ICONS[entry.id] ?? PlugsConnectedIcon`, `<StatusBadge value={entry.status} />`, title, `direction · category`, `purpose`, `<details>Setup details</summary>` block, `action_href` Link button gated by `scopeSatisfied`) — preserves everything users already had!
- Roadmap strip at bottom: from `roadmap` array (fallback empty → hide section if empty) — horizontal flex wrap of muted pills `"{item.name} · Coming soon"`, header `"On the integration roadmap"`.

### Connected apps tab
- Table of `connectionList` (filtered by search query if user typed in search — search input is above tabs so it works across tabs nicely; filter connections by `name`/`provider` matching query words):
  - Columns: `Connection` (`name` + `provider` label underneath), `Account` (`accountSummary(conn)`), `Flows` (`active_flow_count` / active flow count from `flowList` where `connection_id === conn.connection_id && status === 'active'`), `Last test` (`last_test_status` + `last_tested_at` via `<Ts value={...}/>` — check `Ts` prop name in `Destinations.tsx`! Copy `Ts` usage from `Destinations.tsx` — if `Ts` takes `value` or `ts`, copy exact prop name!), `Status` (status pill `connected` → success, `needs_attention` → warning, `paused` → muted), `Actions`:
    - `Test` (`canManage`) → `POST /v1/connectors/connections/{connection_id}/test` with `{ csrf, quiet: true }` → show result inline toast/banner and update local connection list or `router.reload({ only: ['connections', 'summary'] })`. Disable button while testing (`busyId` state) with label `"Testing…"`.
    - `Manage` → opens `ConnectionSheet` (`Sheet` drawer or `Dialog` — use `Dialog` from `../../components/ui/dialog` which `Destinations.tsx` already uses and we know its exact exports `Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle` — **`Dialog` instead of `Sheet` avoids reading unknown `sheet.tsx` exports and is 100% consistent with repo conventions!** Use `Dialog` for connection detail/manage modal — width `max-w-3xl` via `className` on `DialogContent`).
    - `Reconnect / rotate` → opens credentials edit `Dialog` (or inside Manage dialog).
    - `Disconnect` (`canManage`) → opens `ConfirmDialog` (`open`, `onOpenChange`, `title`, `description`, `confirmLabel="Disconnect"`, `confirmVariant="destructive"`, `busy`, `error: actionErrorString | null` — `error` must be `string | null`!), `onConfirm` calls `apiDelete('/v1/connectors/connections/' + id + '?force=true', { csrf, quiet: true })` → on success close dialog, `router.reload({ only: ['connections', 'flows', 'summary'] })`, on error set dialog error string (`res.error?.detail ?? 'Disconnect failed'`).

### Flows tab
- Filter row: connection `<select>` (`All connections` + `connectionList` options) and if `filters?.segment_id` or local `segmentFilter` show segment filter chip with clear button (`Showing flows for segment <short uuid> — Clear`). `New flow` button → opens small `Dialog` with provider `<select>` (7 third-party providers) and `Continue` → `router.visit('/integrations/setup?provider=' + selectedProvider)` (or if flows can attach to existing connection preselect in wizard — wizard lets user pick existing connection on Step 1!).
- Table of filtered `flowList`:
  - Columns: `Flow` (`flow.name` + `targetSummary(flow)` muted below), `Connection` (`connection_name` + `provider` label), `Type` (`flowKindLabel(flow.kind)`), `Test` (`flow.tested_ok ? 'Tested' : 'Untested'` with color hint `text-success` vs `text-muted-foreground`), `Status` (`StatusBadge value={flow.status}` — `active`, `paused` — check `StatusBadge` supports arbitrary string value — it takes string and renders; fine), `Actions` (stack wrap of small buttons):
    - `Test` (`canManage`): `POST /v1/connectors/flows/{flow_id}/test` `{}` → toast or inline row result message (`detail` + passed/failed) and update flow in local state / `router.reload({ only: ['flows'] })`.
    - `Activate` (when `flow.status !== 'active'`): disabled if `!flow.tested_ok` (`title="Run flow test first"`). On click `PATCH /v1/connectors/flows/{flow_id}` `{ status: 'active' }` → on `!res.ok` with code `flow_test_required` show inline error banner above table with `"Run flow test with current settings first."` and button to open Edit wizard.
    - `Pause` (when `flow.status === 'active'`): `PATCH` `{ status: 'paused' }`.
    - `Sync now` (for `audience_sync` / `record_sync` with `flow.segment_id`, active & tested): `POST /v1/connectors/flows/{flow_id}/sync` `{}` → on success toast `Sync queued` and provide link to `/integrations/sync-runs` (use `toast.success` from `../../lib/toast` — check `lib/toast.ts` exports `toast` — `Destinations.tsx` imports `{ toast } from '../../lib/toast'` and uses `toast.error(...)` — check `toast.success` exists in `lib/toast.ts` via grep/read before calling; if only `toast` fn, call `toast('Sync queued')` after checking signature!).
    - `Edit` → `router.visit('/integrations/setup?provider=' + flow.provider + '&connection_id=' + flow.connection_id + '&flow_id=' + flow.flow_id)`.
    - `Delete` (`canManage`, `ConfirmDialog` destructive): `DELETE /v1/connectors/flows/{flow_id}` → reload flows.
- Connection `Manage` `Dialog` (`DialogContent className="max-w-3xl"`):
  - Shows connection `name`, provider, `StatusBadge`, `accountSummary`, `last_test` info (`health_detail` / `last_test_error` if present), buttons: `Test connection`, `Rotate credentials` (opens inline form inside dialog or separate dialog with manifest `auth_fields` password inputs — sends ONLY non-empty filled fields to `PATCH /v1/connectors/connections/{id}` `{ credentials: nonEmptyCreds, public_config: mergedPublicConfig }` — remember backend `t08` merges non-empty credentials onto existing and skips empty strings! Still only include non-empty keys in `credentials` for cleanliness — backend also skips blank strings so double safe), `Add flow` (`router.visit('/integrations/setup?provider=' + conn.provider + '&connection_id=' + conn.connection_id)` — wizard Step 1 preselects `connection` and goes straight to Step 2!), `Disconnect` (ConfirmDialog), and list of flows for this connection with Test/Activate/Pause/Edit actions (reuse the same row action handler functions to avoid duplicating logic — factor a small helper component or shared `renderFlowActions(flow)` function inside `Integrations.tsx`!).

---

## 3. `ConnectorSetup.tsx` — 4-step wizard (`/integrations/setup`, `Dashboard/ConnectorSetup`)

Props from `t10` (normalize defensively!):
```ts
interface Props {
    provider: string;
    manifest?: ConnectorManifest | null;
    connection?: ConnectorConnection | null;
    flow?: ConnectorFlow | null;
    initial_connection?: ConnectorConnection | null;
    initial_flow?: ConnectorFlow | null;
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    segments?: { data?: SegmentOption[] } | SegmentOption[];
    manifests?: ConnectorManifest[];
    env?: Record<string, boolean>;
    oauth_start_url?: string | null;
    oauth_error?: string | null;
    segment_id?: string | null;
    session?: SessionInfo;
}
```
Initialize:
- `initialConn = connection ?? initial_connection ?? null`, `initialFlow = flow ?? initial_flow ?? null`.
- `manifest`: prop `manifest` if present and `manifest.id` else find in `(manifests ?? [])` matching `initialConn?.provider ?? provider` else build fallback manifest for provider id (have a `fallbackManifest(providerId): ConnectorManifest` helper in `lib/connectors.ts` or local component helper so `auth_fields`/`config_fields`/`capabilities` are NEVER empty even if prop missing! Include full 7 providers fallback in a local constant `FALLBACK_MANIFESTS` in `lib/connectors.ts` — ensures UI is resilient and complete).
- `conn` state: `ConnectorConnection | null` = `initialConn`.
- `flow` state: `ConnectorFlow | null` = `initialFlow`, `flowId` derived `flow?.flow_id ?? null`.
- `step` state: `1 | 2 | 3 | 4` — initial `step = initialFlow ? (initialFlow.tested_ok ? 4 : 3) : initialConn ? 2 : 1` (returning from OAuth with `?connection_id=...` lands on Step 2 automatically — matches our Stitch/flow spec!).
- `kind` state (`FlowKind`): `initialFlow?.kind` if valid else `manifest.capabilities[0]?.kind ?? 'audience_sync'`.
- `segmentId` state: `initialFlow?.segment_id ?? props.segment_id ?? segmentsList[0]?.segment_id ?? ''`.
- `target` state (`Record<string, unknown>`): `initialFlow?.target` if object else sensible defaults per `kind`:
  - `audience_sync` defaults: `identifier_priority: ['email', 'phone']`, `remove_on_exit: true`, `remove_on_erasure: true` (plus provider defaults: TikTok `calculate_type: 'EMAIL_SHA256'`, Mailchimp `status_on_add: 'subscribed'`, `unsubscribe_on_remove: true`, Google `ad_user_data_consent: 'GRANTED'`, `membership_life_span: 30`).
  - `event_forward` defaults: Meta `action_source: 'website'`, `graph_api_version: 'v25.0'`; `param_mapping: {}` etc.
  - `notification` defaults: `text_template` from kind default.
- `dirtyTarget` boolean state — set `true` whenever user edits `target`, `kind`, or `segmentId` after flow creation; reset to `false` after `saveDraft()` succeeds or `flow.test` returns refreshed flow.

Header & stepper:
- `<DashboardLayout><Head title={`Connect ${manifest.name} — Open-Engage`} />`
- Back link `<Link href="/integrations" className="text-sm text-muted-foreground hover:text-foreground">← Marketplace</Link>`
- `<PageHeader title={initialFlow ? `Configure ${manifest.name}` : `Connect ${manifest.name}`} description="Connect an account, pick a target, test safely, then activate." />`
- OAuth error banner: if `props.oauth_error` non-empty render alert `<div role="alert" className="... border border-border bg-warning-tint text-on-warning-tint ...">OAuth connection could not be completed: {oauth_error}</div>`.
- 4-step stepper buttons (`Connect`, `Target`, `Map & test`, `Review`):
  - Clickable to already-reachable steps (`step <= maxReachedStep` — track `maxReachedStep` state initialized to current `step` so user can click Back freely and return forward to completed steps; also allow clicking `Connect` anytime to switch connection).
  - Active style `bg-primary-tint text-on-primary-tint` (exact theme classes used in repo — verify `bg-primary-tint` & `text-on-primary-tint` used in `Integrations.tsx` line 159 — yes!), completed steps show check icon (`CheckCircleIcon` from `@phosphor-icons/react` — already used across repo, import icons that exist in `@phosphor-icons/react`: `CheckCircleIcon`, `WarningCircleIcon`, `MagnifyingGlassIcon`, `PlugsConnectedIcon`, `ArrowRightIcon`, `ArrowLeftIcon` — verify icon names exist by grepping other files for `ArrowRightIcon` / `CheckCircleIcon` before importing! Use icons you confirm exist in repo via `grep` or avoid uncertain icon names and use plain text arrows `→`/`←` — text arrows are 100% safe and zero import risk. Prefer confirmed icons only!).
- `!canManage` → show permission notice and render read-only summary (disable form submit buttons via `disabled={!canManage}`).

### Step 1 (`Connect`)
- Left/main column:
  - `Connection` chooser: if `existingConns` (from `connections` prop normalized, filtered to this provider) non-empty, show list/cards of existing connections with radio-style select (`Choose existing: <conn.name>` + `status`) — selecting sets `selectedExistingId` state. Button `Use selected connection` sets `conn` to that connection and `setStep(2)` (also if `initialConn` already set, show banner `Connected as {conn.name}` with `Continue to target` button → Step 2, and `Use a different account` button).
  - OAuth block (when `manifest.supports_oauth`):
    - If `manifest.oauth_configured` (or `env?.meta_oauth` etc. — check `manifest.oauth_configured` prop from manifest): render `<a href={oauth_start_url || `/v1/connectors/oauth/${manifest.id}/start`}>` styled via `<Button render={<a href={...} />}>Connect with {manifest.name}</Button>` — `t11` can use `<Button onClick={() => { window.location.assign(oauthStartUrl); }}>` — plain `window.location.assign` to `/v1/connectors/oauth/...` triggers full browser navigation + 302 external OAuth redirect with ZERO Inertia XHR CORS issues! Use `window.location.assign(url)` on button click — simplest and 100% reliable for OAuth redirects!). Text explains user will be redirected to provider and returned here.
    - If OAuth NOT configured (`!manifest.oauth_configured` and `env` flag false): render muted info box `"One-click OAuth is not configured on this server (set OPENENGAGE_* app credentials in environment). You can still connect below with an access token or API key."` (no broken OAuth button).
  - Manual credentials form:
    - Connection name input (`formName` state default `""` placeholder `${manifest.name} production` — send `name: formName.trim() || defaultName` on create).
    - Render `manifest.config_fields` inputs (text/number inputs writing `publicConfig[field.key] = value`) and `manifest.auth_fields` inputs (`type="password"` when `field.secret !== false`, `autoComplete="off"`, text otherwise; helper `<p>` `field.help` when non-empty; placeholder `field.placeholder`). Keep secrets in React state ONLY for submit, clear `credentials` form state after successful create (`setCredentialsForm({})`) so tokens aren't lingering in form fields.
    - Validation: check every field with `required === true` (in `auth_fields` and `config_fields`) has non-empty value — for `google_ads` special: either `refresh_token` OR `access_token` required (check `manifest.id === 'google_ads'` custom rule so user isn't blocked because both `refresh_token` and `access_token` have `required: false` and one IS required — display note `"Provide refresh_token or access_token"` and enforce `(credentialsForm.refresh_token || credentialsForm.access_token)` non-empty!). On missing field show inline field error string.
    - Submit `Save & continue` (`canManage`): `POST /v1/connectors/connections` `{ provider: manifest.id, name: resolvedName, auth_type: defaultAuthType, credentials: nonEmptyCredentials, public_config: publicConfig }` with `{ csrf, quiet: true }`. On success: set `conn` state to `res.data` (`ConnectorConnection` — verify `res.data` has `connection_id`), clear secret form state, set `step = 2`. On failure: inline error `res.error?.detail` and field errors list (`res.error?.errors` `FieldProblem[]` if present — render first few `field` + `message` strings safely).

### Step 2 (`Target`)
- Capability picker (when `manifest.capabilities.length > 1` e.g. Meta & TikTok): button cards for each capability (`cap.label`, `cap.description`, selected border `border-primary bg-primary-tint/30` — `border-primary` exists in Tailwind config since `border-primary/40` used — use `border-primary` or `ring-1 ring-primary`). Changing capability: update `kind`, set `target` defaults for new kind (merge sensible defaults), `segmentId` only needed for `audience_sync`/`record_sync`.
- Flow name input (`flowName` state default `""` placeholder auto name like `"Cart abandoners → Meta Custom Audience"` — compute default name on save when blank: `${segmentName ? segmentName + ' → ' : ''}${manifest.name} ${flowKindLabel(kind)}`.slice(0, 200)).
- Segment selector when `kind` in `['audience_sync', 'record_sync']`: `<select>` over `segmentsList` options (`value={segmentId}`) displaying `{seg.name} ({seg.member_count?.toLocaleString() ?? '—'} profiles)` + `<Link href="/segments/new">Create new segment</Link>` muted link. If `segmentId` empty or not in `segmentsList` allow empty with placeholder option `"Select a segment…"`.
- Target fields per `(manifest.id, kind)` — explicit clean labeled inputs bound to `target` state via helper `setT(key, value)` (`setTarget(prev => ({ ...prev, [key]: value }))` + `setDirtyTarget(true)`):
  - Meta `audience_sync`: `Ad account ID` (`target.ad_account_id`, default `conn.public_config.ad_account_id` as placeholder/value initial — write into `target` when edited), `Custom Audience ID` (`target.audience_id` — placeholder `"Leave blank to create a new audience"`), `New audience name` (`target.audience_name`).
  - Meta `event_forward`: `Pixel ID` (`target.pixel_id`), `Action source` `<select>` (`website`, `app`, `system_generated`), `Graph API version` (`target.graph_api_version` default `"v25.0"`), `Test event code` (`target.test_event_code` — help text `"Optional — required only if you want to send test events to Meta Test Events"`).
  - Google Ads `audience_sync`: `Customer ID` (`target.customer_id` — default from `conn.public_config.customer_id` placeholder, note if connection lacks customer_id it's needed), `Customer Match list resource name` (`target.user_list_resource_name` — placeholder `"customers/123.../userLists/456 (leave blank to create)"`), `New list name` (`target.user_list_name`), `Membership life span (days)` `<input type="number" min={0} max={540}>` (`target.membership_life_span` number), consent checkbox `<input type="checkbox">` checked by default (`target.ad_user_data_consent !== 'DENIED'` — store `"GRANTED"` or `"DENIED"` in `target.ad_user_data_consent`) with label `"I confirm these profiles consented to ad user data use (Google consent requirement)"`. Info note about `developer-token` env or credential and MCC `login-customer-id`.
  - TikTok `audience_sync`: `Advertiser ID` (`target.advertiser_id` placeholder from conn `public_config.advertiser_id`), `Custom Audience ID` (`target.audience_id` optional), `New audience name` (`target.audience_name`), `Identifier type for audience file` `<select>` (`EMAIL_SHA256`, `PHONE_SHA256`) → `target.calculate_type`. Warning info box: `"TikTok requires at least 1,000 matched users after audience updates. File uploads are SHA-256 hashed per identifier type."`
  - TikTok `event_forward`: `Pixel code` (`target.pixel_code` placeholder from `conn.public_config.pixel_code`).
  - GA4 `event_forward`: `Measurement ID` (`target.measurement_id` placeholder from `conn.public_config.measurement_id`).
  - HubSpot `record_sync`: `ID property` (`target.id_property` default `"email"`), `field_mappings` row editor (columns `From profile field (e.g. first_name, email, phone)` and `To HubSpot property (e.g. firstname)` — `target.field_mappings` stored as `{ [from]: to }` via `rowsToStringMap` — store rows in local state initialized via `parseFieldMappingRows(target.field_mappings)` and sync to `target.field_mappings` on row change!), `default_properties` row editor (optional — `From` label `"HubSpot property"`, `To` label `"Static value"` writing `target.default_properties`).
  - Mailchimp `audience_sync`: `Mailchimp Audience / List ID` (`target.list_id` required), `Status for new members` `<select>` (`subscribed`, `pending`) → `target.status_on_add`, checkbox `Unsubscribe on segment exit` (`target.unsubscribe_on_remove` default true), merge fields rows: `From profile attribute (e.g. first_name)` → `To Mailchimp tag (e.g. FNAME)` → stored in `target.merge_fields` as `{ [from]: to }` (`{"first_name":"FNAME"}` — source → destination per CONTRACTS §7!). Label columns clearly so direction is obvious!
  - Slack `notification`:
    - `Channel` input (`target.channel` required — help `"Channel ID like C0123456789 (invite the Slack bot to the channel first)"`).
    - `Message template` `<textarea>` (`target.text_template` — help showing available variables `{{user_id}}`, `{{event_type}}`, `{{segment_id}}`, `{{event_name}}` — keep help accurate to payload fields! Payload vars in CONTRACTS §3 `notification` include `user_id`, `event_type`, `event_id`, `occurred_at`, `segment_id`, `action`, `journey_id` and `properties` merged by engine — list `{{user_id}}`, `{{event_type}}`, `{{segment_id}}`, `{{journey_id}}` which are definitely present).
    - Segment trigger optional: `<select>` with first option `value=""` label `"Trigger on selected events (no single segment)"` and all `segmentsList` segments — binds `segmentId` (`null` when `""`). When `segmentId` empty show `event_types` checkbox list of lifecycle events (`journey.entered`, `journey.completed`, `journey.exited`, `message.sent`, `message.delivered`, `message.bounced`, `message.failed`) writing `target.event_types` array (default `["journey.entered"]`).
- Footer: `Back` button (`setStep(step-1)` or to Marketplace on Step 1 via `<Link>`), `Save & continue` primary button:
  - `saveDraft(nextKind, nextSegment, nextTarget)`: validates minimal client fields (`segmentId` non-empty when kind in `audience_sync`/`record_sync` else show inline error `"Choose a segment for this sync"`; `kind === 'notification'` requires `target.channel` non-empty → inline error; `mailchimp` requires `target.list_id` → inline error).
  - Builds body `{ connection_id: conn.connection_id, name: resolvedFlowName, kind, segment_id: needsSegment ? segmentId : null, target: cleanTarget }` (`cleanTarget` ensures `target` is plain JSON object without React-only state).
  - If `flowId` exists → `apiPatch('/v1/connectors/flows/' + flowId, { name, segment_id, target }, { csrf, quiet: true })` (NOTE: `PATCH` with `segment_id: null` on `event_forward` is fine — `t09` handles null segment_id); else `apiPost('/v1/connectors/flows', body, { csrf, quiet: true })`.
  - On success: set `flow` state to `res.data` (`ConnectorFlow` — has `flow_id`, `tested_ok`, `status`), reset `dirtyTarget` false, `setMaxReachedStep` to 3, `setStep(3)`. On failure show inline error (`detail` + field errors).

### Step 3 (`Map & test`) — matching Stitch `Connector Setup — Connect Meta (Wizard)` layout
- Two-column responsive layout `grid grid-cols-1 lg:grid-cols-3 gap-4`:
  - Left `lg:col-span-2 space-y-4`:
    - Summary strip of connected account (`conn.name`, `accountSummary(conn)` or target account, token security note `"Token encrypted at rest — never logged"`).
    - Mapping card (sections depend on `kind`):
      - For `audience_sync` or `event_forward`: `Identifier priority` section — 3 toggleable chips/rows for `Email (SHA-256)`, `Phone (SHA-256)`, `External ID (SHA-256)` with order numbers `1.`, `2.` and `Up` / `Down` small buttons to reorder enabled ones, plus remove/re-add toggles (keep at least 1 enabled or show inline hint). Maintains `identifierPriority: string[]` state initialized from `target.identifier_priority` (default `['email','phone']`) and writes `target.identifier_priority` into `target` via `useEffect` or explicit update on change (explicit handler updates both state and `target` + marks dirty).
      - For `audience_sync`: checkboxes `Remove users on segment exit` (`remove_on_exit` default true) and `Remove users on GDPR erasure` (`remove_on_erasure` default true). Note for TikTok: `"TikTok file sync uses the single identifier type chosen in Step 2 ({calculate_type})."`
      - For `event_forward`: `Event mapping` table rows (`From (Open-Engage event name)` e.g. `order_completed` → `To ({provider} event name)` e.g. `Purchase`) with `Add mapping` button and remove-per-row button. Store rows in state initialized from `target.event_mappings` (or default 1 row `{ from: '', to: '' }` — for Meta default rows `[{from:'', to:''}]` clean). On change sync via `rowsToEventMappings(rows)` into `target.event_mappings` and `target.event_names` (source keys!). Also `Custom parameter mapping` rows (`param_mapping`) for `param_mapping` (`From property key` → `To custom_data/params key`) via `rowsToStringMap`.
      - For `record_sync` / `notification`: brief read-only recap of field mappings/template from Step 2 with `Back to edit target` button.
    - Illustrative sample payload preview `<pre>` (`font-mono text-xs bg-muted/40 border border-border rounded-md p-4 overflow-x-auto`) per provider/kind — static hashed/placeholder example (like Stitch: `schema: EMAIL_SHA256`, `data: [["9b431636bd16…"]]`, CAPI `event_id`, `em: ["…"]`, TikTok `context.user.email` hashed, GA4 `client_id` + `events`, Slack `channel`+`text`) with caption `"Illustrative preview — identifiers are hashed from the encrypted vault at send time; tokens and query secrets never appear in previews."` (Never render actual secret inputs in preview!).
  - Right `lg:col-span-1 space-y-4` (`Connection test` card + `Review preview` card like Stitch):
    - `Connection test` card:
      - Status result box when `testResult` state non-null: `{ ok: boolean, detail: string, latency_ms?: number }` — green/success classes if `testResult.ok` else warning/destructive classes. Also show `flow.tested_ok` badge (`Tested ✓` / `Not tested yet` or `Test stale after edits` when `dirtyTarget && flow.tested_ok` — show amber hint `"You have unsaved mapping changes — test again to update the saved test."`).
      - `Run test` primary/outline button (`canManage`, disabled while `testing`):
        1. Calls `saveDraft()` (silent save of current target/kind/segment/name — must succeed; if fails show inline save error and stop).
        2. Calls `apiPost('/v1/connectors/flows/' + savedFlowId + '/test', {}, { csrf, quiet: true })` (`res.data` shape `{ ok, latency_ms, detail, flow }`).
        3. Updates `testResult` (`{ ok: data.ok, detail: data.detail, latency_ms: data.latency_ms }`) and if `data.flow` set `flow` state to `data.flow` (`setFlow(data.flow)`, `setDirtyTarget(false)`). On `!res.ok` set `testResult({ ok: false, detail: res.error?.detail ?? 'Test request failed' })`.
      - Non-destructive note: `"Test checks credentials and target access without adding users or sending live conversions."`
      - Explicit test-send secondary buttons (`canManage`, clearly labeled):
        - Meta `event_forward` with non-empty `target.test_event_code`: button `"Send test event to Meta Test Events"` — saves draft then `POST .../test` `{ send_test_event: true }`, shows returned `detail` in `testResult`. Warns `"Sends one test event with your test_event_code (visible in Meta Test Events only)."`
        - Slack `notification`: button `"Send test message to Slack"` — saves draft then `POST .../test` `{ send_test_event: true }`, shows result. Label makes clear it posts one real message to selected channel!
    - `Review preview` card (`Step 4 preview` like Stitch):
      - Small summary list of flow name, segment + member count (look up selected `segmentsList` item), identifier priority joined `' → '`, initial backfill note.
      - Primary button `Continue to review` (enabled when `flow` exists; even if `!flow.tested_ok` allow clicking through to Review where user can test again — on Review `Activate` requires tested flow and auto-tests if needed!). Enabled when `!canManage` false.

### Step 4 (`Review & activate`)
- Summary card (clean two-column key/value list): Provider & connection name, Flow name, Flow kind label, Segment name & member count (if segment-bound), Target summary (`targetSummary(flow ?? {kind, target})`), `Remove on exit` / `Erasure removal` (for audience sync), Test status (`flow?.tested_ok ? 'Tested with current settings' : 'Not tested with current settings' — amber`).
- Options:
  - Checkbox `Sync all current segment members now after activation` (`backfillNow` state default `true` when kind in `audience_sync`/`record_sync` and segment set) — after activation calls `POST /v1/connectors/flows/{flow_id}/sync` `{}`.
- Actions:
  - `Activate flow` primary button (`canManage`): if `!flow || dirtyTarget || !flow.tested_ok` → first `saveDraft()` then `POST .../test` `{}` — only proceed to activate if `test` returned `ok` true (if test failed show result card error and offer `Go back to Map & test` button — do NOT force users to hunt for test button, auto-testing on Activate is smooth UX!). Then `PATCH /v1/connectors/flows/{flow_id}` `{ status: 'active' }`. Handle `!res.ok` → inline error with `code` (`flow_test_required` → message + button `Back to test`). On activation success: if `backfillNow` and `segmentId` and kind in `audience_sync`/`record_sync` → call `POST .../sync` `{}` (tolerate backfill error separately with warning note if sync failed while flow IS active). Then set `activated = true` success view:
    - Success card: check icon, `"Flow is active"`, summary text (`"Segment changes and matching events will now sync to {manifest.name}."`), buttons `<Link href="/integrations/sync-runs">` `"View sync runs"` primary and `<Link href="/integrations">` `"Back to Marketplace"` outline.
  - `Save paused` secondary button: `saveDraft()` then `PATCH` `{ status: 'paused' }` → on success show saved-paused message with links to Sync runs and Marketplace (or navigate back to `/integrations?tab=flows` via `router.visit` — showing inline saved confirmation with clear links is nice; `router.visit('/integrations?tab=flows')` navigates right back to Flows tab — use `router.visit('/integrations?tab=flows')` after paused save so user sees flow listed in Flows tab!).

---

## 4. `ConnectorRuns.tsx` — Sync Runs & Delivery Inspector (`/integrations/sync-runs`)

Props from `t10`:
```ts
interface Props {
    deliveries?: { data?: ConnectorDelivery[]; next_cursor?: string | null };
    summary?: Partial<SyncStats>;
    flows?: { data?: ConnectorFlow[] } | ConnectorFlow[];
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    filters?: { flow_id?: string | null; connection_id?: string | null; provider?: string | null; status?: string | null };
    session?: SessionInfo;
}
```
- Local `rows` state (`ConnectorDelivery[]`) initialized/synced from `deliveries?.data ?? []` via `useEffect(() => setRows(deliveries?.data ?? []), [deliveries])` (simplest: derive `rows` from local `loadedMore` list concatenated or just use `deliveries.data` directly and implement `Load older` via `apiGet` fetching next cursor and appending to `extraRows` state — `useEffect` resetting `extraRows` to `[]` when `deliveries` changes keeps clean!). Simpler: maintain `rows` state + `useEffect` syncing when `deliveries` changes, `Load older` appends unique `delivery_id`s and updates `nextCursor` state. Clean and bug-free.
- Filter local state `providerFilter`, `statusFilter`, `flowFilter` initialized from `filters` (`?? ''`). `Apply filters` button calls `router.get('/integrations/sync-runs', paramsObj, { preserveState: true, replace: true })` (`paramsObj` only non-empty keys — `router.get` from `@inertiajs/react` supports data object as 2nd arg — check other pages for `router.get` usage — grep `router.get(` in `resources/js/pages/Dashboard` to copy exact signature! `router.get('/integrations/sync-runs', { provider: ..., status: ... }, { preserveState: true })` is standard Inertia v1/v2 React signature — copy pattern from repo). Also provide `Reset` button clearing filters.
- Header & KPI cards as planned:
  - `<PageHeader title="Sync Runs & Delivery Inspector" description="Batches sent to third-party partners with retries, partial failures and redacted payloads.">` with `Back to Marketplace` (`Link href="/integrations"` outline button or `router.visit`) and `Refresh` (`router.reload({ only: ['deliveries', 'summary'] })`) and `Replay retriable` primary/outline button opening `ConfirmDialog` (`description` explains how many retryable items — show `summary.retrying` and `summary.needs_action` — `"Replay failed and dead deliveries that have retriable errors on active flows."` — `error` prop on ConfirmDialog is `string | null` only!). `onConfirm` calls `apiPost('/v1/connectors/deliveries/replay-batch', { limit: 200 }, { csrf, quiet: true })` → on `res.ok` close dialog + `router.reload({ only: ['deliveries', 'summary'] })` + toast/success banner `"Queued {res.data.replayed} batches for retry"`; else set `replayError` string passed to ConfirmDialog `error` prop.
- KPI cards (4): `Delivered (24h)` (`summary.delivered_24h ?? 0`, subtext success rate = `rate = del / max(1, del + failed_24h)` formatted `%` 1 decimal), `Queued / in flight` (`summary.queued ?? 0`), `Retrying` (`summary.retrying ?? 0`), `Needs action` (`summary.needs_action ?? 0`).
- Main grid `grid grid-cols-1 xl:grid-cols-5 gap-4 items-start`:
  - Left `xl:col-span-3` `Card` with `Table`:
    - Header row: `Flow / Partner`, `Type`, `Items`, `Status`, `Provider ref`.
    - Rows: clickable `<TableRow onClick={() => selectDelivery(d)} className="cursor-pointer ...">` — selected row highlighted `bg-primary-tint/40` (or `bg-muted` — use `bg-muted` safe theme token!). Show `d.flow_name` + `d.provider` below in muted text; `Type` = `d.op` + kind hint (`d.kind === 'audience_snapshot'` → `'Snapshot'`); `Items` = `item_count` (+ if `failed_count > 0` show small muted `{failed_count} failed` below); `Status` = clean status pill with label from `deliveryStatusLabel(d.status)` and color classes from a small map using verified theme tokens (`text-success`/`bg-success-tint` — check `StatusBadge` classes and mirror or use `<StatusBadge value={d.status} />`? `StatusBadge` might render raw text `"partial"` — use custom `<span className={...}>{deliveryStatusLabel(d.status)}</span>` with classes verified from `StatusBadge` source so labels read `"Needs action"`, `"Retrying"`, `"Delivered"` cleanly like Stitch!). Also show `"Attempt {attempts}/{max_attempts}"` tiny text below status when `status === 'failed'`.
    - `provider_ref` in `font-mono text-xs` truncated (`ShortId` component from `components/shared`? `ShortId` is used for UUIDs — just render string with `truncate max-w-[140px]` and `title={d.provider_ref}` or `'—'`).
    - Empty state `<EmptyState title="No sync batches yet" message="Activate a flow or click Sync now on a segment flow to see deliveries here." />` when `rows.length === 0`.
    - `Load older` button below table when `nextCursor` present → `apiGet('/v1/connectors/deliveries?limit=50&cursor=' + encodeURIComponent(nextCursor), { quiet: true })` appends new items (dedupe by `delivery_id`).
  - Right `xl:col-span-2` `Card` — Delivery Inspector panel (rendered below table on mobile thanks to responsive grid):
    - State `selected: ConnectorDelivery | null` and `detailLoading` — `selectDelivery(d)` sets `selected` basic row immediately (so panel responds instantly!) and fetches detail `apiGet('/v1/connectors/deliveries/' + d.delivery_id, { quiet: true })` → if `res.ok && res.data?.delivery` set `selected(res.data.delivery)` (check response shape: `t10` returns `{"delivery": delivery_detail_json}` — support `res.data.delivery ?? res.data` defensively!). Track `requestSeq` ref (`React.useRef(0)`) so slow earlier response can't overwrite newer selection (increment counter on each click and check equality before setting detail — clean race guard!).
    - Auto-select first row on mount / when `deliveries` changes and selected null: `useEffect` if `!selected && rows.length > 0` call `selectDelivery(rows[0])` (include guard so it only auto-selects once per filter set, not overriding user's deselection).
    - Panel content when `selected`:
      - Header: flow name, `delivery_id` mono short, status pill.
      - 3 mini stat boxes: `Items` (`item_count`), `HTTP` (`last_status_code ?? '—'`), `Attempts` (`${attempts}/${max_attempts}`).
      - `last_error` alert box if present (muted destructive border/text).
      - `Failure breakdown` section when `formatFailureReasons(selected.failure_summary).length > 0` — rows `reason` (replace `_` with space or keep code style), `count`, `retriable` badge (`Retriable` vs `Permanent`).
      - `Request preview` section: `<pre className="font-mono text-xs bg-muted/40 border border-border rounded-md p-3 overflow-x-auto max-h-64 overflow-y-auto">{JSON.stringify(selected.request_preview ?? {}, null, 2)}</pre>` — payload JSON is already redacted/safe from backend (`user_ids` or hashed samples only — safe to pretty-print).
      - `<details>` `Response preview` with same `<pre>` for `selected.response_preview` (and `<details>` `Batch input reference` for `selected.payload` if present — clearly labeled contains profile IDs only).
      - Footer: `Replay batch` button (`canManage` — enabled for statuses `['failed','dead','cancelled','partial']` else disabled with title `"Only failed, dead, cancelled or partial batches can be replayed"`): `POST /v1/connectors/deliveries/{selected.delivery_id}/replay` `{}` → on `res.ok` reload list (`router.reload({ only: ['deliveries', 'summary'] })`) and show confirmation text `"Batch queued for retry"`; on `!res.ok` show inline error (`res.error?.detail`) inside inspector panel (`inspectorError` state string | null).
    - Placeholder when `selected` null: `"Select a batch on the left to inspect its redacted request and response."`

---

## Code quality & TypeScript discipline
- Strict TypeScript (repo has `types:check` — avoid `any`; use `unknown` + type guards/`normalizeList` for untrusted JSON). Avoid unused imports (TS `noUnusedLocals` might be enabled — check `tsconfig.json` quickly with `read` and ensure NO unused imports or variables in all files you write!). This is important: read `apps/openengage/tsconfig.json` (or root `tsconfig.json`) first to see `noUnusedLocals` / `strict` settings and write code accordingly.
- All `.tsx` files default-export page component (`export default function Integrations(...)`, `export default function ConnectorSetup(...)`, `export default function ConnectorRuns(...)`) because Inertia resolves page components by filename default export! Verify `Integrations.tsx` current default export (`export default function Integrations(...)` — yes).
- Props types import `PageList`, `ErrorInfo`, `SessionInfo` from `../../lib/types` — verify exact names in `lib/types.ts` (`ErrorInfo`, `PageList`, `SessionInfo` — current `Integrations.tsx` imports them so they exist).
- Do NOT run vitest, build, or `tsc` during wave (user directive — coordinator runs them after all workers finish). Just write clean, self-checked code.
- Double-check every relative import path from `pages/Dashboard/*.tsx` (`../../layouts/DashboardLayout`, `../../components/ui/...`, `../../lib/...`, `../../components/shared`, `../../components/confirm-dialog`, `../../components/forms` — match `Integrations.tsx` and `Destinations.tsx` exact relative paths!).

Placement: this machine (local), local workspace shared with coordinator and swarm.
