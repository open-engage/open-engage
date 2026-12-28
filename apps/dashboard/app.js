"use strict";
/*
 * Open-Engage console (CARD-011) — single-page read-only dashboard.
 * Vanilla JS, no dependencies, no build step. Assets (index.html/app.js/
 * styles.css) are embedded by apps/api and served under /console/*.
 *
 * Auth: oe_session cookie only; GET /console/session supplies the principal
 * {user_id,email,display_name,role,scopes[],csrf}. All POSTs echo
 * X-CSRF-Token. If /console/session is 404 (endpoint not yet wired), the
 * login form is shown defensively; a 401 does the same with `next` preserved.
 * Data comes only from existing read endpoints (01); the only browser
 * mutations are those of 05 §1.2 (segment preview, erasure create, retention
 * purge, delivery replay) plus DSAR export create and import resume, which
 * the CARD-011 task explicitly requests for the console (flagged deviation
 * from the 05 §1.2 enumeration in the handoff summary).
 */

const $ = (s, r) => (r || document).querySelector(s);
const $$ = (s, r) => [...(r || document).querySelectorAll(s)];

let session = null;
let csrfToken = null;
let permBannerShown = false;
let pageToken = 0;
let purgeDryRun = null; // { candidatesText, result } from this session's dry-run

function esc(v) {
  if (v === null || v === undefined) return "";
  return String(v)
    .replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}
function fmtTime(v) {
  if (!v) return '<span class="muted">—</span>';
  return `<time datetime="${esc(v)}" title="${esc(v)}">${esc(v)}</time>`;
}
function truncId(v, n = 18) {
  const s = String(v ?? "");
  return s.length > n ? `${s.slice(0, n)}…` : s;
}
function copyable(v) {
  if (v === null || v === undefined || v === "") return '<span class="muted">—</span>';
  const s = String(v);
  return `<code class="copy" tabindex="0" role="button" data-copy="${esc(s)}" title="${esc(s)} (click to copy)" aria-label="Copy ${esc(truncId(s))}">${esc(truncId(s))}</code>`;
}
function jsonDetails(obj, label = "JSON") {
  if (obj === null || obj === undefined) return "";
  return `<details><summary>${esc(label)}</summary><pre>${esc(JSON.stringify(obj, null, 2))}</pre></details>`;
}
function qs(params) {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params || {})) {
    if (v !== null && v !== undefined && v !== "") sp.set(k, String(v));
  }
  const s = sp.toString();
  return s ? `?${s}` : "";
}
function announce(msg) {
  const live = $("#live");
  live.textContent = "";
  // let assistive tech pick up the change
  setTimeout(() => { live.textContent = msg; }, 30);
}
function showNotice(msg) {
  const n = $("#notice");
  n.textContent = msg;
  n.hidden = false;
  announce(msg);
}
function hideNotice() { $("#notice").hidden = true; }
function skeletonHtml() {
  return `<div class="skeleton" aria-busy="true" aria-label="Loading"><div></div><div></div></div>`;
}
function emptyState(icon, title, bodyHtml) {
  return `<div class="empty-state"><span class="icon" aria-hidden="true">${icon}</span><strong>${esc(title)}</strong><div>${bodyHtml}</div></div>`;
}

// ---------------------------------------------------------------------------
// HTTP layer
// ---------------------------------------------------------------------------

class ApiError extends Error {
  constructor(status, problem, retryAfter) {
    super(problem?.detail || problem?.title || `HTTP ${status}`);
    this.status = status;
    this.problem = problem || {};
    this.retryAfter = retryAfter || null;
  }
}

async function rawFetch(path, { method = "GET", body, csrf = false } = {}) {
  const headers = { Accept: "application/json" };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (csrf && csrfToken) headers["X-CSRF-Token"] = csrfToken;
  const resp = await fetch(path, {
    method, credentials: "include", headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await resp.text().catch(() => "");
  let parsed = null;
  if (text) { try { parsed = JSON.parse(text); } catch { parsed = null; } }
  return { ok: resp.ok, status: resp.status, body: parsed, text, headers: resp.headers };
}

function normalizeProblem(r) {
  const b = r.body && typeof r.body === "object" ? r.body : {};
  return {
    type: b.type || "about:blank",
    title: b.title || "Request failed",
    status: typeof b.status === "number" ? b.status : r.status,
    detail: b.detail || "",
    instance: b.instance || "",
    code: b.code || `http_${r.status}`,
    request_id: b.request_id || r.headers?.get?.("x-request-id") || "",
    errors: Array.isArray(b.errors) ? b.errors : [],
  };
}

function safeNext(next) {
  if (typeof next === "string" && next.startsWith("/console/") && !next.startsWith("//")) return next;
  return "/console/overview";
}
function currentPathWithQuery() {
  return location.pathname + location.search;
}
function redirectToLogin() {
  const next = encodeURIComponent(safeNext(currentPathWithQuery()));
  location.href = `/console/login?next=${next}`;
}

async function api(path, { method = "GET", body } = {}) {
  const r = await rawFetch(path, { method, body, csrf: method !== "GET" });
  if (!r.ok) {
    const problem = normalizeProblem(r);
    const err = new ApiError(r.status, problem, r.headers?.get?.("retry-after"));
    if (r.status === 401) { redirectToLogin(); throw err; }
    if (r.status === 403) { refetchSessionAfter403(); }
    throw err;
  }
  return r.body;
}

let sessionRefetchInFlight = null;
function refetchSessionAfter403() {
  if (sessionRefetchInFlight) return sessionRefetchInFlight;
  sessionRefetchInFlight = loadSession().finally(() => { sessionRefetchInFlight = null; });
  return sessionRefetchInFlight;
}

async function loadSession() {
  const r = await rawFetch("/console/session");
  if (r.ok && r.body && typeof r.body === "object") {
    const prev = session;
    session = r.body;
    csrfToken = r.body.csrf || null;
    updateSessionBox();
    const changed = prev && (prev.role !== r.body.role ||
      JSON.stringify(prev.scopes || []) !== JSON.stringify(r.body.scopes || []));
    if (changed && !permBannerShown) {
      permBannerShown = true;
      $("#perm-banner").hidden = false;
    }
    return true;
  }
  if (r.status === 401 || r.status === 404) {
    renderLogin(new URLSearchParams({ next: safeNext(currentPathWithQuery()) }));
    return false;
  }
  pageShell("Open-Engage Console", errorCardHtml(new ApiError(r.status, normalizeProblem(r))));
  return false;
}

function updateSessionBox() {
  const box = $("#sessionbox");
  if (!session) { box.hidden = true; return; }
  const name = session.display_name || session.email || session.user_id || "";
  const role = session.role ? ` (${session.role})` : "";
  $("#session-user").textContent = name + role;
  box.hidden = false;
}

function isOwner() { return session?.role === "owner"; }
function isOwnerOrAdmin() { return session?.role === "owner" || session?.role === "admin"; }
function hasScope(scope) {
  return Array.isArray(session?.scopes) && (!scope || session.scopes.includes(scope));
}

// ---------------------------------------------------------------------------
// Shared rendering helpers
// ---------------------------------------------------------------------------

function pageShell(title, innerHtml) {
  const app = $("#app");
  app.setAttribute("aria-busy", "false");
  app.innerHTML = `<h1 tabindex="-1" id="page-title">${esc(title)}</h1>${innerHtml}`;
  const h = $("#page-title");
  if (h) h.focus({ preventScroll: true });
}

function errorCardHtml(err, heading) {
  const p = err?.problem || {};
  const status = err?.status || p.status || 0;
  let title = heading || p.title || "Something went wrong";
  let guidance = "";
  if (status === 403) {
    title = heading || "Permission denied";
    guidance = `<p>This session lacks the required scope or role. ${esc(p.detail || "")}</p>`;
  } else if (status === 404) {
    title = heading || "Not found";
    guidance = `<p>The requested resource does not exist (or the link is stale).</p>`;
  } else if (status === 410) {
    title = heading || "Profile erased";
    guidance = `<p>This profile has been erased and can no longer be read.</p>`;
  } else if (status === 429) {
    title = heading || "Rate limited";
    const wait = err?.retryAfter ? ` Retry after ${esc(err.retryAfter)}s.` : "";
    guidance = `<p>Too many requests. Please wait before retrying.${esc(wait)}</p>`;
  } else if (status === 401) {
    title = heading || "Session expired";
    guidance = `<p>Please <a href="/console/login">log in</a> again.</p>`;
  }
  const retryable = status === 429 || status >= 500;
  return `
  <div class="problem-card" role="alert">
    <h2>⚠ ${esc(title)}</h2>
    ${guidance}
    ${p.detail && status !== 403 ? `<p>${esc(p.detail)}</p>` : ""}
    <dl class="kv">
      ${p.code ? `<dt>Code</dt><dd><code>${esc(p.code)}</code></dd>` : ""}
      ${p.request_id ? `<dt>Request ID</dt><dd>${copyable(p.request_id)}</dd>` : ""}
      ${status ? `<dt>Status</dt><dd>${esc(status)}</dd>` : ""}
    </dl>
    ${p.errors?.length ? jsonDetails({ errors: p.errors }, "Field errors") : ""}
    ${retryable ? `<p><button type="button" class="btn btn-secondary" data-retry>Retry</button></p>` : ""}
  </div>`;
}

function kvRows(obj, skipKeys = []) {
  if (!obj || typeof obj !== "object") return "";
  return Object.entries(obj)
    .filter(([k]) => !skipKeys.includes(k))
    .map(([k, v]) => `<dt>${esc(k)}</dt><dd>${typeof v === "object" && v !== null ? esc(JSON.stringify(v)) : esc(v ?? "—")}</dd>`)
    .join("");
}
function badge(text, kind = "") {
  return `<span class="badge ${kind ? `badge-${kind}` : ""}">${esc(text)}</span>`;
}
function exactnessBadge(count, exact, computedAt) {
  if (count === null || count === undefined) return '<span class="muted">—</span>';
  if (exact === false) return `${badge(`≈ ${count} (estimate, computed ${computedAt || "…"})`, "warn")}`;
  return esc(count);
}

async function mountCursorList({ tbodyId, buttonId, emptyText, fetchPage, rowHtml }) {
  const tbody = document.getElementById(tbodyId);
  const btn = document.getElementById(buttonId);
  if (!tbody) return { reload: async () => {} };
  let cursor = null;
  let loading = false;
  async function load(reset = false) {
    if (loading) return;
    loading = true;
    if (btn) { btn.disabled = true; btn.textContent = "Loading…"; }
    if (reset) { tbody.innerHTML = ""; cursor = null; }
    try {
      const page = await fetchPage(cursor);
      const rows = Array.isArray(page?.data) ? page.data : [];
      if (reset && rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="99">${esc(emptyText)}</td></tr>`;
      } else {
        tbody.insertAdjacentHTML("beforeend", rows.map(rowHtml).join(""));
      }
      cursor = page?.next_cursor || null;
      if (btn) btn.hidden = !cursor;
    } catch (e) {
      if (e instanceof ApiError && e.status === 422 && e.problem.code === "invalid_cursor" && !reset) {
        showNotice("Link expired — showing most recent results.");
        loading = false;
        return load(true);
      }
      tbody.insertAdjacentHTML("beforeend", `<tr><td colspan="99">${errorCardHtml(e)}</td></tr>`);
      if (btn) btn.hidden = true;
    } finally {
      loading = false;
      if (btn) { btn.disabled = false; btn.textContent = "Load more"; }
    }
  }
  if (btn) btn.addEventListener("click", () => load(false));
  await load(true);
  return { reload: () => load(true) };
}

function filterForm(id, fieldsHtml, submitLabel = "Apply filters") {
  return `
  <form id="${id}" class="filters" method="get">
    ${fieldsHtml}
    <button type="submit" class="btn btn-secondary">${esc(submitLabel)}</button>
  </form>`;
}
function fieldInput(name, label, value = "", type = "text") {
  return `<label class="field">${esc(label)}<input name="${esc(name)}" type="${esc(type)}" value="${esc(value)}"></label>`;
}
function fieldSelect(name, label, options, selected = "") {
  const opts = options.map(([v, l]) =>
    `<option value="${esc(v)}" ${v === selected ? "selected" : ""}>${esc(l)}</option>`).join("");
  return `<label class="field">${esc(label)}<select name="${esc(name)}">${opts}</select></label>`;
}
function formValues(form) {
  const out = {};
  for (const el of form.elements) if (el.name) out[el.name] = el.value;
  return out;
}

// ---------------------------------------------------------------------------
// Confirm dialog (05 §4.5)
// ---------------------------------------------------------------------------

let dialogState = null; // { onConfirm, requireText, resolve, lastFocus }

function openConfirm({ title, desc = "", bodyHtml = "", confirmLabel = "Confirm", requireText = null, requirePrompt = "", onConfirm }) {
  return new Promise((resolve) => {
    dialogState = { onConfirm, requireText, resolve, lastFocus: document.activeElement };
    $("#dialog-title").textContent = title;
    $("#dialog-desc").textContent = desc;
    $("#dialog-body").innerHTML = bodyHtml;
    const errEl = $("#dialog-error");
    errEl.hidden = true; errEl.textContent = "";
    const typeLabel = $("#dialog-type-label");
    const typeInput = $("#dialog-type-input");
    const confirmBtn = $("#dialog-confirm");
    confirmBtn.textContent = confirmLabel;
    confirmBtn.disabled = !!requireText;
    if (requireText) {
      typeLabel.hidden = false;
      $("#dialog-type-prompt").textContent = requirePrompt || `Type ${requireText} to confirm`;
      typeInput.value = "";
      typeInput.setAttribute("aria-describedby", "dialog-desc");
    } else {
      typeLabel.hidden = true;
    }
    $("#dialog-backdrop").hidden = false;
    $("#dialog-cancel").focus();
  });
}
function closeDialog(value) {
  if (!dialogState) return;
  const { resolve, lastFocus } = dialogState;
  dialogState = null;
  $("#dialog-backdrop").hidden = true;
  if (lastFocus && typeof lastFocus.focus === "function") lastFocus.focus();
  resolve(value);
}
function wireDialog() {
  const typeInput = $("#dialog-type-input");
  typeInput.addEventListener("input", () => {
    if (dialogState?.requireText) {
      $("#dialog-confirm").disabled = typeInput.value !== dialogState.requireText;
    }
  });
  $("#dialog-cancel").addEventListener("click", () => closeDialog(null));
  $("#dialog-backdrop").addEventListener("click", (e) => {
    if (e.target === e.currentTarget) closeDialog(null);
  });
  $("#dialog-confirm").addEventListener("click", async () => {
    if (!dialogState || $("#dialog-confirm").disabled) return;
    const errEl = $("#dialog-error");
    errEl.hidden = true;
    $("#dialog-confirm").disabled = true;
    try {
      const result = await dialogState.onConfirm();
      closeDialog(result ?? true);
    } catch (e) {
      errEl.textContent = e?.problem?.detail || e?.message || "Request failed";
      errEl.hidden = false;
      $("#dialog-confirm").disabled = false;
      $("#dialog-cancel").focus();
    }
  });
  document.addEventListener("keydown", (e) => {
    if (!dialogState) return;
    if (e.key === "Escape") { e.preventDefault(); closeDialog(null); return; }
    if (e.key === "Tab") {
      const focusables = $$('#dialog button:not([disabled]), #dialog input').filter((el) => el.offsetParent !== null);
      if (!focusables.length) return;
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    }
  });
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

function parseRoute() {
  let path = location.pathname;
  let query = new URLSearchParams(location.search);
  if (location.hash.startsWith("#/")) {
    const hashPath = location.hash.slice(1);
    const [p, q] = hashPath.split("?");
    path = "/console" + (p.startsWith("/") ? p : `/${p}`);
    query = new URLSearchParams(q || "");
  }
  let rel = path;
  if (rel.startsWith("/console")) rel = rel.slice("/console".length);
  const segments = rel.split("/").filter(Boolean);
  return { segments, query };
}

function navCurrent() {
  const { segments } = parseRoute();
  const map = { overview: "overview", profiles: "profiles", segments: "segments", journeys: "journeys", sends: "sends", destinations: "destinations", privacy: "privacy", imports: "imports", usage: "usage", settings: segments[1] === "audit" ? "audit" : "usage" };
  const current = map[segments[0] || "overview"];
  $$("[data-nav]").forEach((a) => {
    if (a.dataset.nav === current) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
}

async function navigate(path) {
  history.pushState({}, "", path);
  await render();
}

async function render() {
  const token = ++pageToken;
  hideNotice();
  $("#perm-banner").hidden = true;
  navCurrent();
  const { segments, query } = parseRoute();

  if (segments[0] === "login") {
    renderLogin(query);
    return;
  }
  const ok = await loadSession();
  if (!ok || token !== pageToken) return;
  try {
    if (!segments.length || segments[0] === "overview") await renderOverview();
    else if (segments[0] === "profiles" && segments[1]) await renderProfileDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "profiles") await renderProfiles(query);
    else if (segments[0] === "segments" && segments[1]) await renderSegmentDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "segments") await renderSegments(query);
    else if (segments[0] === "journeys" && segments[1] && segments[2] === "runs") await renderJourneyRuns(decodeURIComponent(segments[1]), query);
    else if (segments[0] === "journeys" && segments[1]) await renderJourneyDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "journeys") await renderJourneys(query);
    else if (segments[0] === "journey-runs" && segments[1]) await renderJourneyRun(decodeURIComponent(segments[1]));
    else if (segments[0] === "sends") await renderSends(query);
    else if (segments[0] === "destinations" && segments[1]) await renderDestinationDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "destinations") await renderDestinations(query);
    else if (segments[0] === "privacy" && segments[1] === "erasure" && segments[2]) await renderErasureDetail(decodeURIComponent(segments[2]));
    else if (segments[0] === "privacy") await renderPrivacy(query);
    else if (segments[0] === "imports" && segments[1] && segments[2] === "errors") await renderImportErrors(decodeURIComponent(segments[1]), query);
    else if (segments[0] === "imports" && segments[1]) await renderImportDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "imports") await renderImports(query);
    else if (segments[0] === "settings" && segments[1] === "audit") await renderAudit(query);
    else if (segments[0] === "usage" || segments[0] === "settings") await renderUsageLimits();
    else await renderOverview();
  } catch (e) {
    pageShell("Open-Engage Console", errorCardHtml(e));
  }
}

// ---------------------------------------------------------------------------
// Login
// ---------------------------------------------------------------------------

function renderLogin(query) {
  navCurrent();
  const next = safeNext(query.get("next") || "/console/overview");
  pageShell("Log in", `
  <div class="login-wrap">
    <form id="login-form" class="panel" method="post" action="/console/login">
      <div id="login-error" class="inline-error" role="alert" hidden></div>
      <label class="field">Email
        <input name="email" type="email" autocomplete="username" required>
      </label>
      <label class="field">Password
        <input name="password" type="password" autocomplete="current-password" required>
      </label>
      <button type="submit" class="btn">Log in</button>
      <p class="muted small">Session cookie authentication. The browser never holds an API key.</p>
    </form>
  </div>`);
  $("#login-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const errEl = $("#login-error");
    errEl.hidden = true;
    const body = { email: e.target.email.value, password: e.target.password.value };
    const r = await rawFetch("/console/login", { method: "POST", body });
    if (r.ok) {
      session = null; // force fresh principal load at next render
      location.href = next;
      return;
    }
    const problem = normalizeProblem(r);
    let msg = problem.detail || problem.title || "Login failed";
    if (r.status === 429) {
      const wait = r.headers?.get?.("retry-after");
      msg = `Too many login attempts.${wait ? ` Retry after ${wait}s.` : ""}`;
    } else if (r.status === 404) {
      msg = "Login endpoint not available (404). The console session endpoint has not been wired yet — sign-in will work once /console/login is served.";
    }
    errEl.textContent = msg;
    errEl.hidden = false;
  });
}

// ---------------------------------------------------------------------------
// Overview
// ---------------------------------------------------------------------------

async function renderOverview() {
  pageShell("Overview", `
    <div class="grid">
      <section class="panel" id="ov-ready" aria-busy="true"><h2>Readiness</h2>${skeletonHtml()}</section>
      <section class="panel" id="ov-usage" aria-busy="true"><h2>Usage</h2>${skeletonHtml()}</section>
      <section class="panel" id="ov-limits" aria-busy="true"><h2>Limits</h2>${skeletonHtml()}</section>
    </div>
    <section class="panel" id="ov-audit" aria-busy="true"><h2>Recent audit</h2>${skeletonHtml()}</section>`);
  const sections = [
    ["ov-ready", async () => {
      const r = await rawFetch("/readyz");
      if (!r.ok) throw new ApiError(r.status, normalizeProblem(r));
      const checks = r.body?.checks && typeof r.body.checks === "object" ? r.body.checks : {};
      const rows = Object.entries(checks).map(([k, v]) =>
        `<dt>${esc(k)}</dt><dd>${v === true || v === "ok" ? badge("ok", "ok") : esc(JSON.stringify(v))}</dd>`).join("");
      return rows ? `<dl class="kv">${rows}</dl>` : badge("ready", "ok");
    }],
    ["ov-usage", async () => {
      const u = await api("/v1/usage");
      const cards = [
        ["Events ingested", u?.events_ingested],
        ["Profiles", u?.profiles],
        ["Segments", u?.segments],
        ["Journeys", u?.journeys],
        ["Duplicates", u?.duplicates],
        ["Rejected", u?.rejected],
        ["Quarantined", u?.quarantined],
      ].filter(([, v]) => v !== undefined && v !== null)
        .map(([l, v]) => `<div><div class="stat">${esc(v)}</div><div class="stat-label">${esc(l)}</div></div>`).join("");
      let quota = "";
      if (typeof u?.monthly_event_quota === "number" && u.monthly_event_quota > 0) {
        const remaining = u.monthly_event_quota_remaining ?? 0;
        const usedPct = Math.min(100, Math.max(0, 100 * (1 - remaining / u.monthly_event_quota)));
        quota = `<p class="small">Monthly quota: ${esc(remaining)} of ${esc(u.monthly_event_quota)} remaining</p>
          <div class="quota" role="img" aria-label="Monthly event quota ${esc(Math.round(usedPct))}% used"><div style="width:${esc(usedPct)}%"></div></div>`;
      }
      const expiring = Array.isArray(u?.api_keys_expiring_soon) ? u.api_keys_expiring_soon : [];
      const expHtml = expiring.length
        ? `<p class="small">API keys expiring soon: ${expiring.map((k) => `<code>${esc(k.name || k.prefix || k)}</code>`).join(", ")}</p>` : "";
      return cards ? `<div class="grid">${cards}</div>${quota}${expHtml}`
        : emptyState("◎", "No usage data yet", `This looks like a fresh instance — ingest some events via the API to see usage here.`);
    }],
    ["ov-limits", async () => {
      const l = await api("/v1/limits");
      const version = l?.registry_version || l?.version;
      const groups = l && typeof l === "object"
        ? Object.keys(l).filter((k) => typeof l[k] === "object" && l[k] !== null) : [];
      return `<p>Limits registry${version ? ` <code>${esc(version)}</code>` : ""}</p>
        <p>${groups.length ? groups.map((g) => badge(g)).join(" ") : '<span class="muted">No groups returned</span>'}</p>
        <p><a href="/console/usage">View limits &amp; usage →</a></p>`;
    }],
    ["ov-audit", async () => {
      const page = await api(`/v1/audit-log${qs({ limit: 10 })}`);
      const rows = Array.isArray(page?.data) ? page.data : [];
      if (!rows.length) return emptyState("◷", "No audit entries", "Audit events will appear here once administrative actions occur.");
      return `<div class="tablewrap"><table><caption>Recent audit entries</caption>
        <thead><tr><th scope="col">Created</th><th scope="col">Event</th><th scope="col">Actor</th><th scope="col">Subject</th></tr></thead>
        <tbody>${rows.map((r) => `<tr><td>${fmtTime(r.created_at)}</td><td><code>${esc(r.event_type)}</code></td>
          <td>${esc(r.actor_type)} ${esc(r.actor_id || "")}</td><td>${esc(r.subject_type)}:${esc(truncId(r.subject_id))}</td></tr>`).join("")}</tbody></table></div>
        <p><a href="/console/settings/audit">Open audit log →</a></p>`;
    }],
  ];
  for (const [id, fn] of sections) {
    const el = document.getElementById(id);
    if (!el) continue;
    try { el.innerHTML = el.querySelector("h2").outerHTML + await fn(); el.removeAttribute("aria-busy"); }
    catch (e) { el.innerHTML = el.querySelector("h2").outerHTML + errorCardHtml(e); el.removeAttribute("aria-busy"); }
  }
}

// ---------------------------------------------------------------------------
// Profiles
// ---------------------------------------------------------------------------

async function renderProfiles(query) {
  const userId = query.get("user_id") || "";
  pageShell("Profiles", `
  <section class="panel">
    <h2>Look up a profile</h2>
    <p class="muted">There is no profile-list endpoint in v0.1 — look up by canonical <code>user_id</code> (<code>usr_…</code>).</p>
    <form id="profile-lookup" class="filters" method="get" action="/console/profiles">
      <label class="field">User ID<input name="user_id" value="${esc(userId)}" placeholder="usr_…" size="38"></label>
      <button type="submit" class="btn">Look up</button>
    </form>
    <div id="lookup-result">${userId ? skeletonHtml() : ""}</div>
  </section>`);
  $("#profile-lookup").addEventListener("submit", (e) => {
    e.preventDefault();
    const id = e.target.user_id.value.trim();
    if (id) navigate(`/console/profiles/${encodeURIComponent(id)}`);
  });
  if (userId) {
    const box = $("#lookup-result");
    try {
      const p = await api(`/v1/profiles/${encodeURIComponent(userId)}`);
      box.innerHTML = `<p>Found profile <a href="/console/profiles/${encodeURIComponent(userId)}">${esc(userId)}</a> — status ${esc(p.status || "")}</p>`;
    } catch (e) { box.innerHTML = errorCardHtml(e); }
  }
}

async function renderProfileDetail(userId) {
  pageShell("Profile", `
    <p><a href="/console/profiles">← All profiles (lookup)</a></p>
    <div id="profile-main" aria-busy="true">${skeletonHtml()}</div>
    <section class="panel" id="profile-consents" aria-busy="true"><h2>Consents</h2>${skeletonHtml()}</section>
    <section class="panel" id="profile-events" aria-busy="true"><h2>Event timeline</h2>${skeletonHtml()}</section>
    <section class="panel" id="profile-sends" aria-busy="true"><h2>Sends</h2>${skeletonHtml()}</section>
    <section class="panel" id="profile-dsar"><h2>DSAR export</h2><div id="dsar-body"></div></section>`);

  let profile = null;
  let unmasked = false;
  const canUnmask = isOwnerOrAdmin();

  async function loadProfile() {
    const main = $("#profile-main");
    try {
      const params = unmasked ? { include_pii: "true" } : {};
      profile = await api(`/v1/profiles/${encodeURIComponent(userId)}${qs(params)}`);
    } catch (e) {
      if (e.status === 410) {
        main.innerHTML = `<div class="problem-card" role="alert"><h2>⛔ Profile erased</h2>
          <p>This profile has been erased. No profile data is available.</p>
          ${e.problem?.detail ? `<p>${esc(e.problem.detail)}</p>` : ""}
          <dl class="kv"><dt>User ID</dt><dd>${copyable(userId)}</dd>
          ${e.problem?.request_id ? `<dt>Request ID</dt><dd>${copyable(e.problem.request_id)}</dd>` : ""}</dl></div>`;
        // downstream panels show erased guidance instead of firing doomed calls
        for (const id of ["profile-consents", "profile-events", "profile-sends"]) {
          const el = document.getElementById(id);
          if (el) el.innerHTML = el.querySelector("h2").outerHTML + `<p class="muted">Profile erased — nothing to show.</p>`;
        }
        $("#dsar-body").innerHTML = `<p class="muted">Profile erased — no DSAR export available.</p>`;
        return false;
      }
      main.innerHTML = errorCardHtml(e, e.status === 404 ? "Profile not found" : undefined);
      return false;
    }
    const p = profile;
    const identifiers = Array.isArray(p.identifiers) ? p.identifiers : [];
    const identRows = identifiers.map((i) =>
      `<tr><td><code>${esc(i.type)}</code></td><td>${esc(i.value)}</td><td>${fmtTime(i.created_at)}</td></tr>`).join("");
    const attrs = p.attributes && typeof p.attributes === "object" ? p.attributes : {};
    const attrRows = Object.entries(attrs).map(([k, v]) =>
      `<dt>${esc(k)}</dt><dd>${typeof v === "object" && v !== null ? esc(JSON.stringify(v)) : esc(v)}</dd>`).join("");
    const suppressed = p.suppressed ? badge("suppressed", "danger") : badge("not suppressed", "ok");
    const suppressionReasons = Array.isArray(p.suppression_reasons) && p.suppression_reasons.length
      ? `<p>Suppression reasons: ${p.suppression_reasons.map((r) => badge(typeof r === "string" ? r : JSON.stringify(r), "warn")).join(" ")}</p>` : "";
    main.innerHTML = `
    ${unmasked ? `<div class="banner banner-warn" role="status">⚠ Unmasked PII visible — this access was audit-logged. Values are cleared on navigation and never stored.</div>` : ""}
    <section class="panel">
      <h2>${esc(p.user_id || userId)} ${badge(p.status || "unknown")}</h2>
      <dl class="kv">
        <dt>User ID</dt><dd>${copyable(p.user_id || userId)}</dd>
        ${p.anonymous_id ? `<dt>Anonymous ID</dt><dd>${copyable(p.anonymous_id)}</dd>` : ""}
        <dt>Suppressed</dt><dd>${suppressed}</dd>
        ${p.merged_into ? `<dt>Merged into</dt><dd><a href="/console/profiles/${encodeURIComponent(p.merged_into)}">${esc(p.merged_into)}</a></dd>` : ""}
        ${p.created_at ? `<dt>Created</dt><dd>${fmtTime(p.created_at)}</dd>` : ""}
        ${p.updated_at ? `<dt>Updated</dt><dd>${fmtTime(p.updated_at)}</dd>` : ""}
      </dl>
      ${suppressionReasons}
      ${canUnmask ? `<label class="checkline"><input type="checkbox" id="unmask-toggle" ${unmasked ? "checked" : ""}> Unmask PII (owner/admin; audit-logged)</label>` : ""}
    </section>
    <section class="panel"><h2>Identifiers</h2>
      ${identifiers.length ? `<div class="tablewrap"><table><caption>Identifiers for ${esc(p.user_id || userId)}</caption>
        <thead><tr><th scope="col">Type</th><th scope="col">Value ${unmasked ? "" : "(masked)"}</th><th scope="col">Created</th></tr></thead>
        <tbody>${identRows}</tbody></table></div>` : `<p class="muted">No identifiers.</p>`}
    </section>
    <section class="panel"><h2>Attributes</h2>
      ${Object.keys(attrs).length ? `<dl class="kv">${attrRows}</dl>` : `<p class="muted">No attributes.</p>`}
      ${jsonDetails(attrs, "Raw attributes JSON")}
    </section>
    ${jsonDetails(p, "Full profile JSON")}`;
    const toggle = $("#unmask-toggle");
    if (toggle) toggle.addEventListener("change", async (e) => {
      unmasked = e.target.checked;
      await loadProfile();
    });
    return true;
  }

  const loaded = await loadProfile();
  if (!loaded) return;

  // Consents
  {
    const el = $("#profile-consents");
    el.innerHTML = el.querySelector("h2").outerHTML + `
      <label class="checkline"><input type="checkbox" id="consent-history"> Show full history</label>
      <div class="tablewrap"><table><caption>Consent records</caption>
      <thead><tr><th scope="col">Channel</th><th scope="col">Purpose</th><th scope="col">Status</th><th scope="col">Occurred</th><th scope="col">Recorded</th></tr></thead>
      <tbody id="consent-rows"></tbody></table></div>
      <button type="button" class="btn btn-secondary loadmore" id="consent-more" hidden>Load more</button>`;
    const list = await mountCursorList({
      tbodyId: "consent-rows", buttonId: "consent-more",
      emptyText: "No consent records for this profile.",
      fetchPage: (cursor) => api(`/v1/profiles/${encodeURIComponent(userId)}/consents${qs({
        history: $("#consent-history")?.checked ? "true" : undefined, limit: 50, cursor })}`),
      rowHtml: (r) => `<tr><td><code>${esc(r.channel)}</code></td><td>${esc(r.purpose)}</td><td>${esc(r.status)}</td><td>${fmtTime(r.occurred_at)}</td><td>${fmtTime(r.recorded_at)}</td></tr>`,
    });
    $("#consent-history").addEventListener("change", () => list.reload());
    el.removeAttribute("aria-busy");
  }

  // Events timeline
  {
    const el = $("#profile-events");
    el.innerHTML = el.querySelector("h2").outerHTML + `
      ${filterForm("events-filter", `
        ${fieldInput("type", "Type")}
        ${fieldInput("from", "From (ISO)", "", "datetime-local")}
        ${fieldInput("to", "To (ISO)", "", "datetime-local")}`)}
      <div class="tablewrap"><table><caption>Events for ${esc(userId)}</caption>
      <thead><tr><th scope="col">Type</th><th scope="col">Occurred</th><th scope="col">Received</th><th scope="col">Properties</th><th scope="col">Event ID</th><th scope="col">Message ID</th></tr></thead>
      <tbody id="event-rows"></tbody></table></div>
      <button type="button" class="btn btn-secondary loadmore" id="event-more" hidden>Load more</button>`;
    const list = await mountCursorList({
      tbodyId: "event-rows", buttonId: "event-more",
      emptyText: "No events match these filters.",
      fetchPage: (cursor) => {
        const v = formValues($("#events-filter"));
        return api(`/v1/profiles/${encodeURIComponent(userId)}/events${qs({ type: v.type, from: v.from, to: v.to, limit: 50, cursor })}`);
      },
      rowHtml: (r) => `<tr><td><code>${esc(r.type)}</code></td><td>${fmtTime(r.occurred_at)}</td><td>${fmtTime(r.received_at)}</td>
        <td>${jsonDetails(r.properties ?? {}, "properties")}</td><td>${copyable(r.event_id)}</td><td>${copyable(r.message_id)}</td></tr>`,
    });
    $("#events-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
    el.removeAttribute("aria-busy");
  }

  // Sends (messages for this user)
  await fillSendsPanel("/v1/messages", { user_id: userId }, "profile-sends", "No sends for this profile.");

  // Segments / runs: explanatory empty states (no profile→segments/runs endpoint in 01)
  const main = $("#profile-main");
  if (main) {
    main.insertAdjacentHTML("beforeend", `
    <section class="panel"><h2>Segment memberships &amp; journey runs</h2>
      <p class="muted">The API has no profile→segments or profile→runs listing in v0.1, so memberships are not fabricated here.
      Browse <a href="/console/segments">segments</a> or <a href="/console/journeys">journeys</a> instead.</p></section>`);
  }

  // DSAR export
  wireDsar(userId);
}

async function fillSendsPanel(basePath, fixedParams, panelId, emptyText, extraParamsFn) {
  const el = document.getElementById(panelId);
  if (!el) return;
  const heading = el.querySelector("h2")?.outerHTML || "<h2>Sends</h2>";
  el.innerHTML = heading + `
    <div class="tablewrap"><table><caption>Sends</caption>
    <thead><tr><th scope="col">Created</th><th scope="col">Channel</th><th scope="col">Origin</th><th scope="col">Status</th><th scope="col">Provider</th><th scope="col">Attempts</th><th scope="col"><span class="visually-hidden">Details</span></th></tr></thead>
    <tbody id="${panelId}-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="${panelId}-more" hidden>Load more</button>`;
  const list = await mountCursorList({
    tbodyId: `${panelId}-rows`, buttonId: `${panelId}-more`, emptyText,
    fetchPage: (cursor) => api(`${basePath}${qs({ ...(extraParamsFn ? extraParamsFn() : {}), ...fixedParams, limit: 50, cursor })}`),
    rowHtml: (r, i) => sendRowHtml(r, `${panelId}-rows`),
  });
  el.removeAttribute("aria-busy");
  return list;
}

function sendRowHtml(r, tbodyId) {
  const idx = `${tbodyId}-${Math.abs([...String(r.message_id || r.idempotency_key || JSON.stringify(r))].reduce((a, c) => a + c.charCodeAt(0), 0))}-${Math.floor(Math.random() * 1e9)}`;
  const statusCell = `${esc(r.status)}${r.status_reason ? ` <span class="muted">(${esc(r.status_reason)})</span>` : ""}`;
  return `<tr>
    <td>${fmtTime(r.created_at)}</td><td><code>${esc(r.channel)}</code></td><td>${esc(r.origin)}</td>
    <td>${statusCell}</td><td>${esc(r.provider || "—")}</td><td>${esc(r.attempts ?? "—")}</td>
    <td><button type="button" class="btn btn-ghost btn-sm" data-expand="${esc(idx)}" aria-expanded="false">Details</button></td></tr>
  <tr class="detail-row" id="${esc(idx)}" hidden><td colspan="7"><dl class="kv">
    <dt>Message ID</dt><dd>${copyable(r.message_id)}</dd>
    <dt>Idempotency key</dt><dd>${copyable(r.idempotency_key)}</dd>
    <dt>Provider message ID</dt><dd>${copyable(r.provider_message_id)}</dd>
    <dt>Recipient hash</dt><dd>${copyable(r.recipient_hash)}</dd>
    ${r.scheduled_at ? `<dt>Scheduled (held until)</dt><dd>${fmtTime(r.scheduled_at)}</dd>` : ""}
    <dt>Status reason</dt><dd>${esc(r.status_reason || "—")}</dd>
    ${r.user_id ? `<dt>User</dt><dd><a href="/console/profiles/${encodeURIComponent(r.user_id)}">${esc(r.user_id)}</a></dd>` : ""}
    ${r.run_id ? `<dt>Journey run</dt><dd><a href="/console/journey-runs/${encodeURIComponent(r.run_id)}">${esc(r.run_id)}</a></dd>` : ""}
  </dl>${jsonDetails(r, "Full send record JSON")}</td></tr>`;
}

function wireDsar(userId) {
  const box = $("#dsar-body");
  if (!box) return;
  const allowed = !Array.isArray(session?.scopes) || session.scopes.includes("admin");
  if (!allowed) {
    box.innerHTML = `<p class="muted">DSAR export creation requires the <code>admin</code> scope for this session.</p>`;
    return;
  }
  box.innerHTML = `
    <p class="muted">Creates a DSAR access export (profile, events, consents, sends, erasure requests, suppressions, memberships, runs) and polls until ready.</p>
    <button type="button" class="btn btn-secondary" id="dsar-create">Create DSAR export</button>
    <div id="dsar-status" aria-live="polite"></div>`;
  $("#dsar-create").addEventListener("click", async () => {
    const statusEl = $("#dsar-status");
    const btn = $("#dsar-create");
    btn.disabled = true;
    statusEl.innerHTML = `<p>Creating export…</p>`;
    try {
      const info = await api(`/v1/profiles/${encodeURIComponent(userId)}/export`, { method: "POST", body: { format: "json" } });
      const exportId = info.export_id;
      if (!exportId) throw new Error("Server did not return an export_id");
      statusEl.innerHTML = `<p>Export <code>${esc(exportId)}</code> created — status: <strong>${esc(info.status || "pending")}</strong>. Polling…</p>`;
      for (let i = 0; i < 40; i++) {
        await new Promise((r) => setTimeout(r, 3000));
        const cur = await api(`/v1/profiles/${encodeURIComponent(userId)}/export/${encodeURIComponent(exportId)}`);
        if (cur.status === "completed") {
          const href = cur.download_url || `/v1/exports/${encodeURIComponent(exportId)}`;
          statusEl.innerHTML = `<p>✅ Export ready. <a href="${esc(href)}" download>Download DSAR export</a> <span class="muted small">(expires ${esc(cur.expires_at || "—")})</span></p>`;
          announce("DSAR export ready for download");
          btn.disabled = false;
          return;
        }
        if (cur.status === "failed" || cur.status === "cancelled") {
          statusEl.innerHTML = errorCardHtml(new ApiError(500, { title: `Export ${cur.status}`, detail: cur.error || "", code: "export_failed", request_id: "" }));
          btn.disabled = false;
          return;
        }
        statusEl.innerHTML = `<p>Export <code>${esc(exportId)}</code> — status: <strong>${esc(cur.status)}</strong>. Polling…</p>`;
      }
      statusEl.innerHTML = `<p>Export still pending after polling. <a href="/v1/exports/${encodeURIComponent(exportId)}">Try the download URL</a> later.</p>`;
    } catch (e) {
      statusEl.innerHTML = errorCardHtml(e);
    } finally {
      btn.disabled = false;
    }
  });
}

// ---------------------------------------------------------------------------
// Segments
// ---------------------------------------------------------------------------

async function renderSegments(query) {
  pageShell("Segments", `
  <section class="panel">
    ${filterForm("segments-filter", `
      ${fieldInput("q", "Search (q)", query.get("q") || "")}
      ${fieldSelect("kind", "Kind", [["", "All kinds"], ["dynamic", "dynamic"], ["static", "static"]], query.get("kind") || "")}`)}
    <div class="tablewrap"><table><caption>Segments</caption>
    <thead><tr><th scope="col">Name</th><th scope="col">Kind</th><th scope="col">Status</th><th scope="col">Members</th><th scope="col">Updated</th></tr></thead>
    <tbody id="segment-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="segment-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "segment-rows", buttonId: "segment-more",
    emptyText: "No segments yet — create one via POST /v1/segments (see API docs).",
    fetchPage: (cursor) => {
      const v = formValues($("#segments-filter"));
      return api(`/v1/segments${qs({ q: v.q, kind: v.kind, limit: 50, cursor })}`);
    },
    rowHtml: (s) => `<tr><td><a href="/console/segments/${encodeURIComponent(s.segment_id)}">${esc(s.name || s.segment_id)}</a></td>
      <td>${esc(s.kind)}</td><td>${badge(s.status || "")}</td>
      <td>${exactnessBadge(s.member_count, s.member_count_exact, s.member_count_computed_at)}</td><td>${fmtTime(s.updated_at || s.created_at)}</td></tr>`,
  });
  $("#segments-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

function renderRuleNode(node, depth = 0) {
  if (!node || typeof node !== "object") return `<li>${esc(JSON.stringify(node))}</li>`;
  const type = node.type || node.kind || "";
  if (Array.isArray(node.children)) {
    const op = type || (node.operator === "and" ? "AND" : node.operator === "or" ? "OR" : "group");
    return `<li><strong>${esc(op)}</strong><ul class="rule-list">${node.children.map((c) => renderRuleNode(c, depth + 1)).join("")}</ul></li>`;
  }
  if (type === "not" && node.child) return `<li><strong>NOT</strong><ul class="rule-list">${renderRuleNode(node.child, depth + 1)}</ul></li>`;
  const parts = [];
  if (node.attribute) parts.push(`attribute <code>${esc(node.attribute)}</code>`);
  if (node.field) parts.push(`field <code>${esc(node.field)}</code>`);
  if (node.event || node.event_type) parts.push(`event <code>${esc(node.event || node.event_type)}</code>`);
  if (node.operator || node.op) parts.push(`operator <code>${esc(node.operator || node.op)}</code>`);
  if (node.value !== undefined) parts.push(`value ${esc(JSON.stringify(node.value))}`);
  if (node.window) parts.push(`window <code>${esc(node.window)}</code>`);
  if (!parts.length) parts.push(esc(JSON.stringify(node)));
  return `<li>${esc(type ? `${type}: ` : "")}${parts.join(" · ")}</li>`;
}

async function renderSegmentDetail(segmentId) {
  pageShell("Segment", `<div id="seg-main" aria-busy="true">${skeletonHtml()}</div>
  <section class="panel" id="seg-preview"><h2>Preview</h2><div id="preview-body"><p class="muted">Loads after the segment…</p></div></section>
  <section class="panel" id="seg-members"><h2>Members</h2>
    <div class="tablewrap"><table><caption>Segment members</caption>
    <thead><tr><th scope="col">User ID</th><th scope="col">Matched at</th><th scope="col">Attributes</th></tr></thead>
    <tbody id="member-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="member-more" hidden>Load more</button></section>`);
  const main = $("#seg-main");
  let seg;
  try {
    seg = await api(`/v1/segments/${encodeURIComponent(segmentId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Segment not found" : undefined);
    return;
  }
  document.title = `Segment ${seg.name || segmentId} · Open-Engage Console`;
  main.innerHTML = `
  <section class="panel">
    <h2>${esc(seg.name || segmentId)}</h2>
    <dl class="kv">
      <dt>Segment ID</dt><dd>${copyable(seg.segment_id || segmentId)}</dd>
      <dt>Kind</dt><dd>${esc(seg.kind)}</dd>
      <dt>Status</dt><dd>${badge(seg.status || "")}</dd>
      <dt>Members</dt><dd>${exactnessBadge(seg.member_count, seg.member_count_exact, seg.member_count_computed_at)}</dd>
      <dt>Mode</dt><dd>${esc(seg.mode ?? "—")}</dd>
      <dt>Rule version</dt><dd>${esc(seg.rule_version ?? "—")}</dd>
      <dt>Evaluated at</dt><dd>${fmtTime(seg.evaluated_at)}</dd>
      <dt>Reconciled at</dt><dd>${fmtTime(seg.reconciled_at)}</dd>
      <dt>Freshness SLO</dt><dd>${esc(seg.freshness_slo ?? "—")}</dd>
      ${seg.last_run ? `<dt>Last run</dt><dd>${esc(JSON.stringify(seg.last_run))}</dd>` : ""}
    </dl>
    <p class="muted small">Manage via API: <code>POST /v1/segments</code> · <code>PATCH /v1/segments/{id}</code> (the console is read-only for authoring).</p>
  </section>
  <section class="panel"><h2>Rule (read-only)</h2>
    ${seg.rule ? `<ul class="rule-list">${renderRuleNode(seg.rule)}</ul>` : `<p class="muted">No rule.</p>`}
    ${jsonDetails(seg.rule ?? {}, "Raw rule JSON")}
  </section>`;
  $("#page-title").textContent = seg.name || "Segment";

  // Preview (POST, read-only by contract)
  const previewBody = $("#preview-body");
  previewBody.innerHTML = `
    <form id="preview-form" class="filters">
      <label class="field">Sample limit (1–50)<input name="limit" type="number" min="1" max="50" value="10"></label>
      <label class="checkline"><input type="checkbox" name="estimate"> Estimate only</label>
      <button type="submit" class="btn btn-secondary">Run preview</button>
    </form>
    <div id="preview-result" aria-live="polite"></div>`;
  const token = pageToken;
  $("#preview-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const limit = Math.min(50, Math.max(1, parseInt(v.limit || "10", 10) || 10));
    const estimate = !!e.target.estimate.checked;
    const out = $("#preview-result");
    out.innerHTML = skeletonHtml();
    try {
      const res = await api(`/v1/segments/${encodeURIComponent(segmentId)}/preview`, {
        method: "POST", body: { limit, estimate },
      });
      const estimating = estimate && res.count_exact === false;
      const sample = Array.isArray(res.sample) ? res.sample : [];
      out.innerHTML = `
        <dl class="kv">
          <dt>Count</dt><dd>${esc(res.count ?? "—")} ${estimating ? badge("Estimate — exact count running", "warn") : res.count_exact === false ? badge("estimate", "warn") : badge("exact", "ok")}</dd>
          <dt>Count exact</dt><dd>${esc(res.count_exact)}</dd>
          <dt>Estimate</dt><dd>${esc(res.estimate)}</dd>
          ${res.job_id ? `<dt>Job ID</dt><dd>${copyable(res.job_id)}</dd>` : ""}
        </dl>
        ${sample.length ? `<div class="tablewrap"><table><caption>Preview sample</caption>
          <thead><tr><th scope="col">User ID</th><th scope="col">Matched at</th><th scope="col">Attributes</th></tr></thead>
          <tbody>${sample.map((s) => `<tr>
            <td><a href="/console/profiles/${encodeURIComponent(s.user_id)}">${esc(s.user_id)}</a></td>
            <td>${fmtTime(s.matched_at)}</td>
            <td>${jsonDetails(s.attributes ?? {}, "attributes")}</td></tr>`).join("")}</tbody></table></div>`
          : `<p class="muted">No sample members returned.</p>`}`;
      if (estimating) {
        // Poll the segment detail until the exact count flips (or ~30s pass).
        for (let i = 0; i < 6 && token === pageToken; i++) {
          await new Promise((r) => setTimeout(r, 5000));
          try {
            const cur = await api(`/v1/segments/${encodeURIComponent(segmentId)}`);
            if (cur.member_count_exact === true) {
              announce(`Segment exact count ready: ${cur.member_count}`);
              showNotice(`Exact count ready: ${cur.member_count} members (computed ${cur.member_count_computed_at || ""}).`);
              break;
            }
          } catch { break; }
        }
      }
    } catch (err) {
      out.innerHTML = errorCardHtml(err);
    }
  });

  await mountCursorList({
    tbodyId: "member-rows", buttonId: "member-more",
    emptyText: "No members returned.",
    fetchPage: (cursor) => api(`/v1/segments/${encodeURIComponent(segmentId)}/members${qs({ limit: 50, cursor })}`),
    rowHtml: (m) => `<tr><td><a href="/console/profiles/${encodeURIComponent(m.user_id)}">${esc(m.user_id)}</a></td>
      <td>${fmtTime(m.matched_at || m.added_at || m.created_at)}</td>
      <td>${jsonDetails(m.attributes ?? {}, "attributes")}</td></tr>`,
  });
}

// ---------------------------------------------------------------------------
// Journeys
// ---------------------------------------------------------------------------

async function renderJourneys(query) {
  pageShell("Journeys", `
  <section class="panel">
    ${filterForm("journeys-filter", `
      ${fieldInput("q", "Search (q)", query.get("q") || "")}
      ${fieldSelect("status", "Status", [["", "All"], ["draft", "draft"], ["active", "active"], ["paused", "paused"]], query.get("status") || "")}`)}
    <div class="tablewrap"><table><caption>Journeys</caption>
    <thead><tr><th scope="col">Name</th><th scope="col">Status</th><th scope="col">Version</th><th scope="col">Active version</th><th scope="col">Updated</th></tr></thead>
    <tbody id="journey-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="journey-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "journey-rows", buttonId: "journey-more",
    emptyText: "No journeys yet — create one via POST /v1/journeys (see API docs).",
    fetchPage: (cursor) => {
      const v = formValues($("#journeys-filter"));
      return api(`/v1/journeys${qs({ q: v.q, status: v.status, limit: 50, cursor })}`);
    },
    rowHtml: (j) => `<tr><td><a href="/console/journeys/${encodeURIComponent(j.journey_id)}">${esc(j.name || j.journey_id)}</a></td>
      <td>${badge(j.status || "")}</td><td>${esc(j.version ?? "—")}</td><td>${esc(j.active_version ?? "—")}</td><td>${fmtTime(j.updated_at || j.created_at)}</td></tr>`,
  });
  $("#journeys-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

function journeyDefinitionHtml(journey) {
  const defs = [journey.definition, journey];
  let nodes = null;
  for (const d of defs) {
    if (d && Array.isArray(d.nodes)) { nodes = d.nodes; break; }
  }
  const scalarRows = kvRows(journey, ["definition", "nodes", "edges"]);
  const nodeHtml = nodes && nodes.length
    ? `<h3>Nodes</h3><ul class="rule-list">${nodes.map((n) =>
        `<li><code>${esc(n.node_id || n.id || "?")}</code> — ${esc(n.type || n.kind || "")}</li>`).join("")}</ul>
       ${Array.isArray(journey.edges) || Array.isArray(journey.definition?.edges)
        ? `<h3>Edges</h3><ul class="rule-list">${(journey.edges || journey.definition?.edges || []).map((e) =>
            `<li><code>${esc(e.from || e.source || "?")}</code> → <code>${esc(e.to || e.target || "?")}</code></li>`).join("")}</ul>` : ""}`
    : `<p class="muted">No node list in this representation — see raw definition JSON below.</p>`;
  return `
    <dl class="kv">${scalarRows}
      ${journey.trigger ? `<dt>Trigger</dt><dd>${esc(JSON.stringify(journey.trigger))}</dd>` : ""}
    </dl>
    ${nodeHtml}
    ${jsonDetails(journey.definition ?? journey, "Definition JSON")}`;
}

async function renderJourneyDetail(journeyId) {
  pageShell("Journey", `<div id="journey-main" aria-busy="true">${skeletonHtml()}</div>`);
  const main = $("#journey-main");
  let journey;
  try {
    journey = await api(`/v1/journeys/${encodeURIComponent(journeyId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Journey not found" : undefined);
    return;
  }
  $("#page-title").textContent = journey.name || "Journey";
  main.innerHTML = `<section class="panel">
    <h2>${esc(journey.name || journeyId)} ${badge(journey.status || "")}</h2>
    <p><a href="/console/journeys/${encodeURIComponent(journeyId)}/runs">View runs →</a></p>
    ${journeyDefinitionHtml(journey)}
    <p class="muted small">Authoring (create/edit/activate/cancel) is API-only in v0.1.</p>
  </section>`;
}

async function renderJourneyRuns(journeyId, query) {
  pageShell("Journey runs", `
  <p><a href="/console/journeys/${encodeURIComponent(journeyId)}">← Journey</a></p>
  <section class="panel">
    ${filterForm("runs-filter", `
      ${fieldInput("status", "Status", query.get("status") || "")}
      ${fieldInput("user_id", "User ID", query.get("user_id") || "")}`)}
    <div class="tablewrap"><table><caption>Runs</caption>
    <thead><tr><th scope="col">Run</th><th scope="col">Status</th><th scope="col">User</th><th scope="col">Started</th><th scope="col">Updated</th><th scope="col">Current node</th></tr></thead>
    <tbody id="run-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="run-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "run-rows", buttonId: "run-more",
    emptyText: "No runs match these filters.",
    fetchPage: (cursor) => {
      const v = formValues($("#runs-filter"));
      return api(`/v1/journeys/${encodeURIComponent(journeyId)}/runs${qs({ status: v.status, user_id: v.user_id, limit: 50, cursor })}`);
    },
    rowHtml: (r) => `<tr><td><a href="/console/journey-runs/${encodeURIComponent(r.run_id)}">${esc(truncId(r.run_id))}</a></td>
      <td>${badge(r.status || "")}</td>
      <td>${r.user_id ? `<a href="/console/profiles/${encodeURIComponent(r.user_id)}">${esc(truncId(r.user_id))}</a>` : "—"}</td>
      <td>${fmtTime(r.started_at)}</td><td>${fmtTime(r.updated_at)}</td><td>${esc(r.current_node_id || "—")}</td></tr>`,
  });
  $("#runs-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

async function renderJourneyRun(runId) {
  pageShell("Journey run", `<div id="run-main" aria-busy="true">${skeletonHtml()}</div>
  <section class="panel" id="run-sends"><h2>Linked sends</h2><div id="run-sends-body">${skeletonHtml()}</div></section>`);
  const main = $("#run-main");
  let run;
  try {
    run = await api(`/v1/journey-runs/${encodeURIComponent(runId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Run not found" : undefined);
    $("#run-sends-body").innerHTML = `<p class="muted">Run not found.</p>`;
    return;
  }
  const waiting = run.waiting_on && typeof run.waiting_on === "object"
    ? `<p>${badge("waiting", "warn")} Waiting for <code>${esc(run.waiting_on.event_type || run.waiting_on.wait_type || "event")}</code> at node <code>${esc(run.waiting_on.node_id || "")}</code>${run.waiting_on.due_at ? ` (due ${fmtTime(run.waiting_on.due_at)})` : ""}</p>` : "";
  const timelineFields = [
    ["Started", run.started_at], ["Updated", run.updated_at], ["Ended", run.ended_at],
    ["Created", run.created_at],
  ].filter(([, v]) => v).sort((a, b) => String(a[1]).localeCompare(String(b[1])));
  const ctx = run.context && typeof run.context === "object" ? run.context : {};
  main.innerHTML = `
  <section class="panel">
    <h2>Run ${esc(truncId(run.run_id || runId))} ${badge(run.status || "")} ${run.goal_name ? badge(`goal: ${run.goal_name}`, "ok") : ""}</h2>
    <dl class="kv">
      <dt>Run ID</dt><dd>${copyable(run.run_id || runId)}</dd>
      <dt>Journey</dt><dd>${run.journey_id ? `<a href="/console/journeys/${encodeURIComponent(run.journey_id)}">${esc(run.journey_id)}</a>` : "—"}</dd>
      <dt>Journey version</dt><dd>${esc(run.journey_version ?? "—")}</dd>
      <dt>Entry epoch</dt><dd>${esc(run.entry_epoch ?? "—")}</dd>
      <dt>Current node</dt><dd>${esc(run.current_node_id || "—")}</dd>
      <dt>End reason</dt><dd>${esc(run.end_reason || "—")}</dd>
      ${run.user_id ? `<dt>User</dt><dd><a href="/console/profiles/${encodeURIComponent(run.user_id)}">${esc(run.user_id)}</a></dd>` : ""}
    </dl>
    ${waiting}
  </section>
  <section class="panel"><h2>Timeline</h2>
    ${timelineFields.length ? `<ol class="timeline">${timelineFields.map(([l, v]) => `<li>${esc(l)} — ${fmtTime(v)}</li>`).join("")}</ol>`
      : `<p class="muted">No timestamps on this run.</p>`}
    <p class="muted small">Per-node history is not part of the v0.1 API — this timeline uses only run fields.</p>
  </section>
  <section class="panel"><h2>Context</h2>
    ${Object.keys(ctx).length ? `<dl class="kv">${kvRows(ctx)}</dl>` : `<p class="muted">No context.</p>`}
    ${jsonDetails(run, "Full run JSON")}
  </section>`;
  await fillSendsPanel("/v1/messages", { run_id: runId }, "run-sends", "No sends linked to this run.");
}

// ---------------------------------------------------------------------------
// Sends
// ---------------------------------------------------------------------------

async function renderSends(query) {
  pageShell("Sends", `
  <section class="panel">
    ${filterForm("sends-filter", `
      ${fieldInput("user_id", "User ID", query.get("user_id") || "")}
      ${fieldInput("journey_id", "Journey ID", query.get("journey_id") || "")}
      ${fieldInput("run_id", "Run ID", query.get("run_id") || "")}
      ${fieldInput("status", "Status", query.get("status") || "")}
      ${fieldInput("channel", "Channel", query.get("channel") || "")}`)}
    <div class="tablewrap"><table><caption>Send ledger</caption>
    <thead><tr><th scope="col">Created</th><th scope="col">Channel</th><th scope="col">Origin</th><th scope="col">Status</th><th scope="col">Provider</th><th scope="col">Attempts</th><th scope="col"><span class="visually-hidden">Details</span></th></tr></thead>
    <tbody id="sends-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="sends-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "sends-rows", buttonId: "sends-more",
    emptyText: "No sends match these filters.",
    fetchPage: (cursor) => {
      const v = formValues($("#sends-filter"));
      return api(`/v1/messages${qs({ user_id: v.user_id, journey_id: v.journey_id, run_id: v.run_id, status: v.status, channel: v.channel, limit: 50, cursor })}`);
    },
    rowHtml: (r) => sendRowHtml(r, "sends-rows"),
  });
  $("#sends-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

// ---------------------------------------------------------------------------
// Destinations
// ---------------------------------------------------------------------------

async function renderDestinations(query) {
  pageShell("Destinations", `
  <section class="panel">
    <div class="tablewrap"><table><caption>Destinations</caption>
    <thead><tr><th scope="col">Name</th><th scope="col">Endpoint</th><th scope="col">Event types</th><th scope="col">Concurrency</th><th scope="col">Timeout</th><th scope="col">Max attempts</th></tr></thead>
    <tbody id="dest-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="dest-more" hidden>Load more</button>
  </section>`);
  await mountCursorList({
    tbodyId: "dest-rows", buttonId: "dest-more",
    emptyText: "No destinations yet — create one via POST /v1/destinations (see API docs).",
    fetchPage: (cursor) => api(`/v1/destinations${qs({ limit: 50, cursor })}`),
    rowHtml: (d) => `<tr>
      <td><a href="/console/destinations/${encodeURIComponent(d.destination_id)}">${esc(d.name || d.destination_id)}</a></td>
      <td><code>${esc(d.endpoint_url || "—")}</code></td>
      <td>${Array.isArray(d.event_types) && d.event_types.length ? d.event_types.map((t) => badge(t)).join(" ") : badge("All events")}</td>
      <td>${esc(d.concurrency_limit ?? "—")}</td><td>${esc(d.timeout_ms ?? "—")}</td><td>${esc(d.max_attempts ?? "—")}</td></tr>`,
  });
}

async function renderDestinationDetail(destinationId) {
  pageShell("Destination", `<div id="dest-main" aria-busy="true">${skeletonHtml()}</div>
  <section class="panel"><h2>Deliveries</h2>
    ${filterForm("deliveries-filter", fieldSelect("status", "Status", [["", "All"], ["pending", "pending"], ["sending", "sending"], ["delivered", "delivered"], ["failed", "failed"], ["dead", "dead"], ["cancelled", "cancelled"]]))}
    <div class="tablewrap"><table><caption>Outbound deliveries</caption>
    <thead><tr><th scope="col">Event</th><th scope="col">Status</th><th scope="col">Attempts</th><th scope="col">Due</th><th scope="col">Last status</th><th scope="col">Last error</th><th scope="col">Actions</th></tr></thead>
    <tbody id="delivery-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="delivery-more" hidden>Load more</button>
  </section>`);
  const main = $("#dest-main");
  let dest;
  try {
    dest = await api(`/v1/destinations/${encodeURIComponent(destinationId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Destination not found" : undefined);
    return;
  }
  $("#page-title").textContent = dest.name || "Destination";
  const secretPrefix = dest.signing_secret_prefix
    ? `<dt>Signing secret prefix</dt><dd><code>${esc(dest.signing_secret_prefix)}</code></dd>` : "";
  main.innerHTML = `<section class="panel">
    <h2>${esc(dest.name || destinationId)} ${badge(dest.status || "")}</h2>
    <dl class="kv">
      <dt>Destination ID</dt><dd>${copyable(dest.destination_id || destinationId)}</dd>
      <dt>Endpoint</dt><dd><code>${esc(dest.endpoint_url || "—")}</code></dd>
      <dt>Event types</dt><dd>${Array.isArray(dest.event_types) && dest.event_types.length ? dest.event_types.map((t) => badge(t)).join(" ") : badge("All events")}</dd>
      <dt>Concurrency limit</dt><dd>${esc(dest.concurrency_limit ?? "—")}</dd>
      <dt>Timeout (ms)</dt><dd>${esc(dest.timeout_ms ?? "—")}</dd>
      <dt>Max attempts</dt><dd>${esc(dest.max_attempts ?? "—")}</dd>
      ${secretPrefix}
      ${dest.last_tested_at ? `<dt>Last tested</dt><dd>${fmtTime(dest.last_tested_at)} — ${esc(dest.last_test_status || "")}</dd>` : ""}
    </dl>
    ${jsonDetails(dest, "Full destination JSON (secrets are never returned by GET)")}
  </section>`;

  const deliveries = await mountCursorList({
    tbodyId: "delivery-rows", buttonId: "delivery-more",
    emptyText: "No deliveries match.",
    fetchPage: (cursor) => {
      const v = formValues($("#deliveries-filter"));
      return api(`/v1/destinations/${encodeURIComponent(destinationId)}/deliveries${qs({ status: v.status, limit: 50, cursor })}`);
    },
    rowHtml: (d) => deliveryRowHtml(d, destinationId),
  });
  $("#deliveries-filter").addEventListener("submit", (e) => { e.preventDefault(); deliveries.reload(); });
  // Replay buttons (delegated; rows are re-rendered by pagination too)
  $("#delivery-rows").addEventListener("click", async (e) => {
    const btn = e.target.closest("[data-replay]");
    if (!btn) return;
    const deliveryId = btn.dataset.replay;
    const summary = btn.dataset.summary || "";
    const ok = await openConfirm({
      title: "Replay delivery?",
      desc: "A new delivery row is created with replay_of pointing at the original. The original stays visible.",
      bodyHtml: `<p>${esc(summary)}</p><p class="muted">Delivery <code>${esc(deliveryId)}</code></p>`,
      confirmLabel: "Replay delivery",
      onConfirm: async () => {
        await api(`/v1/destinations/${encodeURIComponent(destinationId)}/deliveries/${encodeURIComponent(deliveryId)}/replay`, { method: "POST", body: {} });
      },
    });
    if (ok) {
      announce("Replay queued — a new delivery row was created.");
      await deliveries.reload();
    }
  });
}

function deliveryRowHtml(d, destinationId) {
  const replayable = ["failed", "dead", "cancelled"].includes(d.status);
  const summaryBits = [
    d.event_type ? `event ${d.event_type}` : "",
    d.webhook_event_id ? `webhook_event_id ${d.webhook_event_id}` : "",
    d.attempts !== undefined ? `attempts ${d.attempts}` : "",
    d.last_error ? `last error: ${d.last_error}` : "",
  ].filter(Boolean).join(" · ");
  const payload = d.payload ?? d.envelope ?? null;
  return `<tr>
    <td><code>${esc(d.event_type || "—")}</code>${d.dead_lettered_at ? `<div class="small muted">dead-lettered ${fmtTime(d.dead_lettered_at)}</div>` : ""}
      ${payload ? jsonDetails(payload, "payload") : ""}</td>
    <td>${badge(d.status || "")}${d.replay_of ? `<div class="small">replay of <code>${esc(truncId(d.replay_of))}</code></div>` : ""}</td>
    <td>${esc(d.attempts ?? "—")}</td><td>${fmtTime(d.due_at)}</td>
    <td>${esc(d.last_status_code ?? "—")}</td><td>${esc(d.last_error || "—")}</td>
    <td>${replayable ? `<button type="button" class="btn btn-secondary btn-sm" data-replay="${esc(d.delivery_id)}" data-summary="${esc(summaryBits)}">Replay</button>` : '<span class="muted small">—</span>'}</td></tr>`;
}

// ---------------------------------------------------------------------------
// Privacy: erasure + retention purge
// ---------------------------------------------------------------------------

async function renderPrivacy(query) {
  const canErase = !Array.isArray(session?.scopes) || session.scopes.includes("privacy:erase");
  pageShell("Privacy", `
  <section class="panel">
    ${filterForm("erasure-filter", `
      ${fieldInput("user_id", "User ID", query.get("user_id") || "")}
      ${fieldSelect("status", "Status", [["", "All"], ["pending", "pending"], ["running", "running"], ["completed", "completed"], ["failed", "failed"]], query.get("status") || "")}`)}
    <div class="tablewrap"><table><caption>Erasure requests</caption>
    <thead><tr><th scope="col">Request</th><th scope="col">User</th><th scope="col">Status</th><th scope="col">Reason</th><th scope="col">Requested</th><th scope="col">Completed</th></tr></thead>
    <tbody id="erasure-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="erasure-more" hidden>Load more</button>
  </section>
  <section class="panel">
    <h2>New erasure request</h2>
    ${canErase ? `
    <form id="erasure-create" class="filters">
      <label class="field">User ID<input name="user_id" required size="38" placeholder="usr_…"></label>
      <label class="field">Reason<select name="reason">
        <option value="user_request">user_request</option><option value="legal">legal</option><option value="admin">admin</option>
      </select></label>
      <button type="submit" class="btn btn-danger">Request erasure…</button>
    </form>
    <p class="muted small">Requires type-to-confirm. This starts an irreversible erasure saga for the profile.</p>`
    : `<p class="muted">Creating erasure requests requires the <code>privacy:erase</code> scope — hidden for this session.</p>`}
  </section>
  <section class="panel">
    <h2>Retention purge</h2>
    <p class="muted">Dry-run reports candidate counts without deleting anything. Execution requires the <code>owner</code> role and type-to-confirm.</p>
    <p>
      <button type="button" class="btn btn-secondary" id="purge-dry">Report candidates (dry run)</button>
      <button type="button" class="btn btn-danger" id="purge-exec" disabled>Execute purge…</button>
      <span class="muted small" id="purge-exec-hint">${isOwner() ? "Run a dry run first." : "Requires owner role."}</span>
    </p>
    <div id="purge-result" aria-live="polite"></div>
  </section>`);

  const list = await mountCursorList({
    tbodyId: "erasure-rows", buttonId: "erasure-more",
    emptyText: "No erasure requests.",
    fetchPage: (cursor) => {
      const v = formValues($("#erasure-filter"));
      return api(`/v1/privacy/erasure${qs({ status: v.status, user_id: v.user_id, limit: 50, cursor })}`);
    },
    rowHtml: (r) => `<tr>
      <td><a href="/console/privacy/erasure/${encodeURIComponent(r.request_id)}">${esc(truncId(r.request_id))}</a></td>
      <td><a href="/console/profiles/${encodeURIComponent(r.user_id)}">${esc(truncId(r.user_id))}</a></td>
      <td>${badge(r.status || "")}</td><td>${esc(r.reason || "")}</td>
      <td>${fmtTime(r.requested_at)}</td><td>${fmtTime(r.completed_at)}</td></tr>`,
  });
  $("#erasure-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });

  const createForm = $("#erasure-create");
  if (createForm) {
    createForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      const userIdVal = e.target.user_id.value;
      const reason = e.target.reason.value;
      if (!userIdVal) return;
      const result = await openConfirm({
        title: "Erase this profile?",
        desc: `This starts an irreversible erasure for user ${userIdVal}. Type the exact user_id to confirm.`,
        requireText: userIdVal,
        requirePrompt: `Type the exact user_id: ${userIdVal}`,
        confirmLabel: "Request erasure",
        onConfirm: async () => {
          return api("/v1/privacy/erasure", { method: "POST", body: { user_id: userIdVal, reason } });
        },
      });
      if (result && typeof result === "object") {
        if (result.request_id) await navigate(`/console/privacy/erasure/${encodeURIComponent(result.request_id)}`);
        else await list.reload();
      }
    });
  }

  // Retention purge
  const purgeResult = $("#purge-result");
  const execBtn = $("#purge-exec");
  function purgeCandidatesText(res) {
    const c = res?.candidates || {};
    const parts = Object.entries(c)
      .filter(([, v]) => v !== null && v !== undefined)
      .map(([k, v]) => `${k}: ${Array.isArray(v) ? v.join(", ") : v}`);
    return parts.length ? parts.join(" · ") : "no candidates reported";
  }
  function renderPurgeResult(res, executedLabel) {
    const c = res?.candidates || {};
    const rows = Object.entries(c).map(([k, v]) =>
      `<dt>${esc(k)}</dt><dd>${esc(Array.isArray(v) ? v.join(", ") : String(v))}</dd>`).join("");
    return `<p>${badge(executedLabel)} <span class="muted small">at ${esc(res.at || "")} · retention_days ${esc(JSON.stringify(res.retention_days || {}))}</span></p>
      ${rows ? `<dl class="kv">${rows}</dl>` : `<p class="muted">No candidate counts returned.</p>`}
      ${jsonDetails(res, "Full result JSON")}`;
  }
  $("#purge-dry").addEventListener("click", async () => {
    purgeResult.innerHTML = skeletonHtml();
    try {
      const res = await api("/v1/privacy/retention/purge", { method: "POST", body: { dry_run: true } });
      purgeDryRun = { result: res, candidatesText: purgeCandidatesText(res) };
      purgeResult.innerHTML = renderPurgeResult(res, "dry run — nothing deleted");
      if (isOwner()) { execBtn.disabled = false; $("#purge-exec-hint").textContent = "Dry run complete — execute requires typing PURGE."; }
    } catch (e) {
      purgeResult.innerHTML = errorCardHtml(e);
    }
  });
  execBtn.addEventListener("click", async () => {
    if (!purgeDryRun) return;
    const ok = await openConfirm({
      title: "Execute retention purge?",
      desc: `This permanently deletes data past retention. Dry-run candidates: ${purgeDryRun.candidatesText}. Type PURGE to confirm.`,
      bodyHtml: `<p>Dry-run candidates: <strong>${esc(purgeDryRun.candidatesText)}</strong></p>`,
      requireText: "PURGE",
      requirePrompt: "Type PURGE exactly (case-sensitive)",
      confirmLabel: "Execute purge",
      onConfirm: async () => api("/v1/privacy/retention/purge", { method: "POST", body: { dry_run: false } }),
    });
    if (ok && typeof ok === "object") {
      purgeResult.innerHTML = renderPurgeResult(ok, "executed");
      announce("Retention purge executed");
    }
  });
}

async function renderErasureDetail(requestId) {
  pageShell("Erasure request", `<div id="erase-main" aria-busy="true">${skeletonHtml()}</div>`);
  const main = $("#erasure-main") || $("#erase-main");
  let req;
  try {
    req = await api(`/v1/privacy/erasure/${encodeURIComponent(requestId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Erasure request not found" : undefined);
    return;
  }
  const steps = Array.isArray(req.steps) ? req.steps : [];
  const canary = req.canary_result && typeof req.canary_result === "object" ? req.canary_result : {};
  main.innerHTML = `
  ${req.status === "failed" ? `<div class="problem-card" role="alert"><h2>⚠ Erasure failed</h2><p>${esc(req.error || "See step errors below.")}</p></div>` : ""}
  <section class="panel">
    <h2>Request ${esc(truncId(req.request_id || requestId))} ${badge(req.status || "")}</h2>
    <dl class="kv">
      <dt>Request ID</dt><dd>${copyable(req.request_id || requestId)}</dd>
      <dt>User</dt><dd><a href="/console/profiles/${encodeURIComponent(req.user_id)}">${esc(req.user_id)}</a></dd>
      <dt>Reason</dt><dd>${esc(req.reason || "—")}</dd>
      <dt>Requested</dt><dd>${fmtTime(req.requested_at)}</dd>
      <dt>Completed</dt><dd>${fmtTime(req.completed_at)}</dd>
      ${req.key_destroyed_at ? `<dt>Key destroyed</dt><dd>${fmtTime(req.key_destroyed_at)}</dd>` : ""}
      ${Array.isArray(req.related_user_ids) && req.related_user_ids.length
        ? `<dt>Related users</dt><dd>${req.related_user_ids.map((u) => `<a href="/console/profiles/${encodeURIComponent(u)}">${esc(u)}</a>`).join(", ")}</dd>` : ""}
    </dl>
  </section>
  <section class="panel"><h2>Steps</h2>
    ${steps.length ? `<ol class="timeline">${steps
      .slice()
      .sort((a, b) => (a.step_order ?? 0) - (b.step_order ?? 0))
      .map((s) => `<li><strong>${esc(s.step_name || "?")}</strong> — ${badge(s.status || "")} (attempts ${esc(s.attempts ?? "—")})${s.error ? `<div class="small" style="color:var(--danger)">${esc(s.error)}</div>` : ""}</li>`).join("")}</ol>`
      : `<p class="muted">No step detail returned.</p>`}
  </section>
  <section class="panel"><h2>Canary result</h2>
    ${Object.keys(canary).length ? `<dl class="kv">${kvRows(canary)}</dl>` : `<p class="muted">Not available yet.</p>`}
  </section>
  ${jsonDetails(req, "Full request JSON")}`;
}

// ---------------------------------------------------------------------------
// Imports
// ---------------------------------------------------------------------------

const IMPORT_COUNTERS = [
  "rows_read", "rows_ok", "rows_skipped", "rows_errored", "events_filtered",
  "profiles_created", "profiles_matched", "profiles_merged", "profiles_quarantined",
  "events_ingested", "events_duplicate",
];

async function renderImports(query) {
  pageShell("Imports", `
  <section class="panel">
    ${filterForm("imports-filter", `
      ${fieldInput("state", "State", query.get("state") || "")}
      ${fieldSelect("dry_run", "Dry run", [["", "All"], ["true", "dry-run only"], ["false", "real runs"]], query.get("dry_run") || "")}
      ${fieldInput("source_type", "Source type", query.get("source_type") || "")}
      ${fieldInput("provider", "Provider", query.get("provider") || "")}`)}
    <div class="tablewrap"><table><caption>Imports</caption>
    <thead><tr><th scope="col">Import</th><th scope="col">State</th><th scope="col">Dry run</th><th scope="col">Rows read / ok / errored</th><th scope="col">Progress</th><th scope="col">Created</th><th scope="col">Completed</th></tr></thead>
    <tbody id="import-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="import-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "import-rows", buttonId: "import-more",
    emptyText: "No imports yet — start one via POST /v1/imports (see API docs).",
    fetchPage: (cursor) => {
      const v = formValues($("#imports-filter"));
      return api(`/v1/imports${qs({ state: v.state, dry_run: v.dry_run, source_type: v.source_type, provider: v.provider, limit: 50, cursor })}`);
    },
    rowHtml: (r) => `<tr>
      <td><a href="/console/imports/${encodeURIComponent(r.import_id)}">${esc(truncId(r.import_id, 14))}</a></td>
      <td>${badge(r.state || "")}</td>
      <td>${r.dry_run ? badge("dry_run", "warn") : '<span class="muted">—</span>'}</td>
      <td>${esc(r.rows_read ?? "—")} / ${esc(r.rows_ok ?? "—")} / ${esc(r.rows_errored ?? "—")}</td>
      <td>${typeof r.percent_complete === "number"
        ? `<progress value="${esc(r.percent_complete)}" max="100" aria-valuenow="${esc(r.percent_complete)}" aria-valuemin="0" aria-valuemax="100"></progress> ${esc(r.percent_complete)}%`
        : '<span class="muted">—</span>'}</td>
      <td>${fmtTime(r.created_at)}</td><td>${fmtTime(r.completed_at)}</td></tr>`,
  });
  $("#imports-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

function counterRows(obj) {
  if (!obj || typeof obj !== "object") return "";
  const keys = IMPORT_COUNTERS.filter((k) => obj[k] !== undefined);
  const extra = Object.keys(obj).filter((k) => !IMPORT_COUNTERS.includes(k) && typeof obj[k] === "number");
  return [...keys, ...extra].map((k) => `<dt>${esc(k)}</dt><dd>${esc(obj[k])}</dd>`).join("");
}

async function renderImportDetail(importId) {
  pageShell("Import", `<div id="import-main" aria-busy="true">${skeletonHtml()}</div>
  <section class="panel"><h2>Report</h2><div id="import-report">${skeletonHtml()}</div></section>`);
  const main = $("#import-main");
  let imp;
  try {
    imp = await api(`/v1/imports/${encodeURIComponent(importId)}`);
  } catch (e) {
    main.innerHTML = errorCardHtml(e, e.status === 404 ? "Import not found" : undefined);
    $("#import-report").innerHTML = `<p class="muted">Import not found.</p>`;
    return;
  }
  const byCode = imp.error_summary?.by_code && typeof imp.error_summary.by_code === "object" ? imp.error_summary.by_code : {};
  const canResume = imp.state === "failed" || imp.state === "paused";
  main.innerHTML = `
  ${imp.state === "failed" ? `<div class="problem-card" role="alert"><h2>⚠ Import failed</h2><p>${esc(imp.last_error || "See error summary / DLQ.")}</p></div>` : ""}
  <section class="panel">
    <h2>Import ${esc(truncId(imp.import_id || importId, 18))} ${badge(imp.state || "")}
      ${imp.dry_run ? badge("dry_run", "warn") : ""} ${imp.dry_run_passed === true ? badge("dry_run passed", "ok") : imp.dry_run_passed === false ? badge("dry_run failed", "danger") : ""}</h2>
    <dl class="kv">
      <dt>Import ID</dt><dd>${copyable(imp.import_id || importId)}</dd>
      <dt>Source type</dt><dd>${esc(imp.source_type || "—")}</dd>
      <dt>Provider</dt><dd>${esc(imp.provider || "—")}</dd>
      ${imp.dry_run_id ? `<dt>Dry-run import</dt><dd><a href="/console/imports/${encodeURIComponent(imp.dry_run_id)}">${esc(imp.dry_run_id)}</a></dd>` : ""}
      <dt>Parity status</dt><dd>${esc(imp.parity_status || "—")}</dd>
      <dt>Created</dt><dd>${fmtTime(imp.created_at)}</dd>
      <dt>Completed</dt><dd>${fmtTime(imp.completed_at)}</dd>
      ${typeof imp.percent_complete === "number" ? `<dt>Progress</dt><dd><progress value="${esc(imp.percent_complete)}" max="100" aria-valuenow="${esc(imp.percent_complete)}" aria-valuemin="0" aria-valuemax="100"></progress> ${esc(imp.percent_complete)}%</dd>` : ""}
    </dl>
    <dl class="kv">${counterRows(imp)}</dl>
    <p>
      <a class="btn btn-secondary" href="/console/imports/${encodeURIComponent(importId)}/errors">Inspect DLQ errors →</a>
      ${canResume ? `<button type="button" class="btn" id="import-resume">Resume import (retry)</button>` : ""}
    </p>
    ${imp.dry_run_passed === false ? `<div class="banner banner-error" role="alert">⛔ Dry-run did not pass — a real run requires <code>allow_errors</code> (see API: <code>import_dry_run_has_errors</code>). The console offers no “run anyway” action.</div>` : ""}
  </section>
  <section class="panel"><h2>Error summary</h2>
    ${Object.keys(byCode).length ? `<div class="tablewrap"><table><caption>Errors by code</caption>
      <thead><tr><th scope="col">Code</th><th scope="col">Count</th></tr></thead>
      <tbody>${Object.entries(byCode).map(([c, n]) => `<tr><td><code>${esc(c)}</code></td><td>${esc(n)}</td></tr>`).join("")}</tbody></table></div>`
      : `<p class="muted">No error summary.</p>`}
    ${Array.isArray(imp.warnings) && imp.warnings.length ? `<h3>Warnings</h3><ul>${imp.warnings.map((w) => `<li>${esc(typeof w === "string" ? w : JSON.stringify(w))}</li>`).join("")}</ul>` : ""}
    ${Array.isArray(imp.files) && imp.files.length ? `<h3>Files</h3><ul>${imp.files.map((f) => `<li><code>${esc(typeof f === "string" ? f : f.file_name || f.name || JSON.stringify(f))}</code></li>`).join("")}</ul>` : ""}
  </section>
  ${jsonDetails(imp, "Full import JSON")}`;
  const resumeBtn = $("#import-resume");
  if (resumeBtn) {
    resumeBtn.addEventListener("click", async () => {
      const ok = await openConfirm({
        title: "Resume this import?",
        desc: `POST /v1/imports/${importId}/resume will retry the import from its recorded state.`,
        confirmLabel: "Resume import",
        onConfirm: async () => api(`/v1/imports/${encodeURIComponent(importId)}/resume`, { method: "POST", body: {} }),
      });
      if (ok) { announce("Import resume requested"); renderImportDetail(importId); }
    });
  }

  // Report + dry-run diff
  const reportBox = $("#import-report");
  async function loadReport(id) {
    return api(`/v1/imports/${encodeURIComponent(id)}/report`);
  }
  try {
    const report = await loadReport(importId);
    let dryReport = null;
    if (imp.dry_run_id) {
      try { dryReport = await loadReport(imp.dry_run_id); } catch { dryReport = null; }
    }
    const counters = report && typeof report === "object" ? report : {};
    const keys = IMPORT_COUNTERS.filter((k) => counters[k] !== undefined || (dryReport && dryReport[k] !== undefined));
    let html = "";
    if (dryReport && keys.length) {
      html += `<div class="tablewrap"><table><caption>Dry-run (would) vs actual</caption>
        <thead><tr><th scope="col">Counter</th><th scope="col">Dry-run (would) · ${esc(truncId(imp.dry_run_id, 12))}</th><th scope="col">Run (actual) · ${esc(truncId(importId, 12))}</th><th scope="col">Delta (actual − would)</th></tr></thead>
        <tbody>${keys.map((k) => {
          const d = typeof dryReport[k] === "number" ? dryReport[k] : null;
          const a = typeof counters[k] === "number" ? counters[k] : null;
          const delta = d !== null && a !== null ? a - d : null;
          const grown = k.includes("error") && delta !== null && delta > 0;
          return `<tr><td><code>${esc(k)}</code></td><td>${esc(d ?? "—")}</td><td>${esc(a ?? "—")}${grown ? " ⚠" : ""}</td><td>${esc(delta ?? "—")}</td></tr>`;
        }).join("")}</tbody></table></div>`;
    } else if (keys.length) {
      html += `<dl class="kv">${counterRows(counters)}</dl>`;
    } else {
      html += `<p class="muted">Report returned no counters.</p>`;
    }
    const byCodeR = counters.error_summary?.by_code;
    if (byCodeR && typeof byCodeR === "object" && Object.keys(byCodeR).length) {
      html += `<h3>Report errors by code</h3><dl class="kv">${Object.entries(byCodeR).map(([c, n]) => `<dt><code>${esc(c)}</code></dt><dd>${esc(n)}</dd>`).join("")}</dl>`;
    }
    if (counters.estimate) html += jsonDetails(counters.estimate, "Estimate");
    if (Array.isArray(counters.warnings) && counters.warnings.length) {
      html += `<h3>Warnings</h3><ul>${counters.warnings.map((w) => `<li>${esc(typeof w === "string" ? w : JSON.stringify(w))}</li>`).join("")}</ul>`;
    }
    if (Array.isArray(counters.sample_errors) && counters.sample_errors.length) {
      html += `<h3>Sample errors (first ${esc(counters.sample_errors.length)})</h3>${jsonDetails(counters.sample_errors, "sample_errors")}`;
    }
    reportBox.innerHTML = html || `<p class="muted">Empty report.</p>`;
  } catch (e) {
    if (e instanceof ApiError && e.problem.code === "import_report_not_ready") {
      reportBox.innerHTML = `<div class="empty-state"><span class="icon" aria-hidden="true">◷</span><strong>Report not ready</strong>
        <div>The report is still being generated. Refresh this page in a few seconds.</div></div>`;
    } else {
      reportBox.innerHTML = errorCardHtml(e);
    }
  }
}

async function renderImportErrors(importId, query) {
  pageShell("Import DLQ", `
  <p><a href="/console/imports/${encodeURIComponent(importId)}">← Import detail</a></p>
  <section class="panel">
    <h2>Import errors (DLQ)</h2>
    <p class="muted">Rows are terminal diagnostics — fixing the source and running a new import via the API is the retry path. Raw rows are shown exactly as stored (redacted server-side), as text only.</p>
    <p>
      <a class="btn btn-secondary" href="/v1/imports/${encodeURIComponent(importId)}/errors/export?format=csv" download>Export CSV</a>
      <a class="btn btn-secondary" href="/v1/imports/${encodeURIComponent(importId)}/errors/export?format=jsonl" download>Export JSONL</a>
    </p>
    ${filterForm("dlq-filter", `
      ${fieldInput("error_code", "Error code", query.get("error_code") || "")}
      ${fieldInput("file_index", "File index", query.get("file_index") || "", "number")}
      ${fieldInput("row_min", "Row min", query.get("row_min") || "", "number")}
      ${fieldInput("row_max", "Row max", query.get("row_max") || "", "number")}`)}
    <div class="tablewrap"><table><caption>Import DLQ rows</caption>
    <thead><tr><th scope="col">Error ID</th><th scope="col">File</th><th scope="col">Row</th><th scope="col">Code</th><th scope="col">Field</th><th scope="col">Message</th><th scope="col">Raw row</th><th scope="col">Dry run</th><th scope="col">Created</th></tr></thead>
    <tbody id="dlq-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="dlq-more" hidden>Load more</button>
  </section>`);
  const list = await mountCursorList({
    tbodyId: "dlq-rows", buttonId: "dlq-more",
    emptyText: "No DLQ rows match.",
    fetchPage: (cursor) => {
      const v = formValues($("#dlq-filter"));
      return api(`/v1/imports/${encodeURIComponent(importId)}/errors${qs({ error_code: v.error_code, file_index: v.file_index, row_min: v.row_min, row_max: v.row_max, limit: 50, cursor })}`);
    },
    rowHtml: (r) => `<tr>
      <td>${copyable(r.error_id)}</td><td>${esc(r.file_name || "—")}${r.file_index !== undefined ? ` <span class="muted">(#${esc(r.file_index)})</span>` : ""}</td>
      <td>${esc(r.row_number ?? "—")}${r.byte_offset !== undefined ? `<div class="small muted">byte ${esc(r.byte_offset)}</div>` : ""}</td>
      <td><code>${esc(r.error_code || "")}</code></td><td>${esc(r.field || "—")}</td><td>${esc(r.message || "")}</td>
      <td><code>${esc(truncId(r.raw_row ?? "", 80))}</code>${r.raw_row_truncated ? ` ${badge("truncated")}` : ""}</td>
      <td>${r.dry_run ? badge("dry_run", "warn") : "—"}</td><td>${fmtTime(r.created_at)}</td></tr>`,
  });
  $("#dlq-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

// ---------------------------------------------------------------------------
// Usage / limits + audit
// ---------------------------------------------------------------------------

function renderLimitsGeneric(limits) {
  if (!limits || typeof limits !== "object") return `<p class="muted">No limits returned.</p>`;
  const groups = Object.entries(limits)
    .filter(([k, v]) => v && typeof v === "object" && !Array.isArray(v) && k !== "registry_version");
  let html = "";
  if (limits.registry_version) html += `<p>Limits registry version <code>${esc(limits.registry_version)}</code></p>`;
  // top-level scalars first
  const scalars = Object.entries(limits).filter(([, v]) => typeof v !== "object" || v === null);
  if (scalars.length && !limits.registry_version) {
    html += `<dl class="kv">${scalars.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("")}</dl>`;
  }
  for (const [group, values] of groups) {
    const scalarEntries = Object.entries(values).filter(([, v]) => typeof v !== "object" || v === null);
    const nested = Object.entries(values).filter(([, v]) => v && typeof v === "object");
    html += `<h3>${esc(group)}</h3>`;
    if (scalarEntries.length) {
      html += `<div class="tablewrap"><table><caption>Limits — ${esc(group)}</caption>
        <thead><tr><th scope="col">Key</th><th scope="col">Value</th></tr></thead>
        <tbody>${scalarEntries.map(([k, v]) => `<tr><td><code>${esc(k)}</code></td><td>${esc(v)}</td></tr>`).join("")}</tbody></table></div>`;
    }
    for (const [nk, nv] of nested) {
      html += `<p class="small"><code>${esc(group)}.${esc(nk)}</code>: ${esc(JSON.stringify(nv))}</p>`;
    }
    if (!scalarEntries.length && !nested.length) html += `<p class="muted">Empty group.</p>`;
  }
  if (!groups.length && !scalars.length) html += `<p class="muted">No limit groups returned.</p>`;
  return html;
}

async function renderUsageLimits() {
  pageShell("Usage & Limits", `
  <section class="panel" id="usage-panel" aria-busy="true"><h2>Usage</h2>${skeletonHtml()}</section>
  <section class="panel" id="limits-panel" aria-busy="true"><h2>Limits registry</h2>${skeletonHtml()}</section>
  <p class="muted small">Limits are shown read-only; they are changed via CLI/SQL, not from the console.</p>`);
  const usageEl = $("#usage-panel");
  try {
    const u = await api("/v1/usage");
    const numeric = Object.entries(u || {}).filter(([, v]) => typeof v === "number");
    let quota = "";
    if (typeof u?.monthly_event_quota === "number" && u.monthly_event_quota > 0) {
      const remaining = u.monthly_event_quota_remaining ?? 0;
      const usedPct = Math.min(100, Math.max(0, 100 * (1 - remaining / u.monthly_event_quota)));
      quota = `<p>Monthly event quota: ${esc(remaining)} of ${esc(u.monthly_event_quota)} remaining</p>
        <div class="quota" role="img" aria-label="Monthly quota ${esc(Math.round(usedPct))}% used"><div style="width:${esc(usedPct)}%"></div></div>`;
    }
    const expiring = Array.isArray(u?.api_keys_expiring_soon) ? u.api_keys_expiring_soon : [];
    usageEl.innerHTML = usageEl.querySelector("h2").outerHTML +
      (numeric.length ? `<dl class="kv">${numeric.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("")}</dl>${quota}` : `<p class="muted">No usage counters.</p>`) +
      (expiring.length ? `<h3>API keys expiring soon</h3><ul>${expiring.map((k) => `<li><code>${esc(k.name || k.prefix || k)}</code> <span class="muted small">${esc(k.expires_at || "")}</span></li>`).join("")}</ul>` : "");
  } catch (e) {
    usageEl.innerHTML = usageEl.querySelector("h2").outerHTML + errorCardHtml(e);
  }
  usageEl.removeAttribute("aria-busy");

  const limitsEl = $("#limits-panel");
  try {
    const limits = await api("/v1/limits");
    limitsEl.innerHTML = limitsEl.querySelector("h2").outerHTML + renderLimitsGeneric(limits);
  } catch (e) {
    limitsEl.innerHTML = limitsEl.querySelector("h2").outerHTML + errorCardHtml(e);
  }
  limitsEl.removeAttribute("aria-busy");
}

async function renderAudit(query) {
  pageShell("Audit log", `
  <section class="panel">
    ${filterForm("audit-filter", `
      ${fieldInput("event_type", "Event type", query.get("event_type") || "")}
      ${fieldInput("actor_type", "Actor type", query.get("actor_type") || "")}
      ${fieldInput("subject_type", "Subject type", query.get("subject_type") || "")}
      ${fieldInput("subject_id", "Subject ID", query.get("subject_id") || "")}
      ${fieldInput("from", "From (ISO)", query.get("from") || "", "datetime-local")}
      ${fieldInput("to", "To (ISO)", query.get("to") || "", "datetime-local")}`)}
    <div class="tablewrap"><table><caption>Audit log</caption>
    <thead><tr><th scope="col">Created</th><th scope="col">Event</th><th scope="col">Actor</th><th scope="col">Subject</th><th scope="col">Seq</th><th scope="col"><span class="visually-hidden">Details</span></th></tr></thead>
    <tbody id="audit-rows"></tbody></table></div>
    <button type="button" class="btn btn-secondary loadmore" id="audit-more" hidden>Load more</button>
  </section>`);
  function subjectLink(r) {
    const id = r.subject_id;
    if (!id) return '<span class="muted">—</span>';
    const routes = {
      segment: `/console/segments/${id}`, journey: `/console/journeys/${id}`,
      profile: `/console/profiles/${id}`, destination: `/console/destinations/${id}`,
      import: `/console/imports/${id}`,
    };
    const href = routes[r.subject_type];
    const label = `${esc(r.subject_type || "")}:${esc(truncId(id))}`;
    return href ? `<a href="${esc(href)}">${label}</a>` : label;
  }
  const list = await mountCursorList({
    tbodyId: "audit-rows", buttonId: "audit-more",
    emptyText: "No audit entries match.",
    fetchPage: (cursor) => {
      const v = formValues($("#audit-filter"));
      return api(`/v1/audit-log${qs({
        event_type: v.event_type, actor_type: v.actor_type, subject_type: v.subject_type,
        subject_id: v.subject_id, from: v.from, to: v.to, limit: 50, cursor })}`);
    },
    rowHtml: (r) => {
      const detailId = `audit-detail-${esc(r.entry_id || Math.random())}`;
      return `<tr><td>${fmtTime(r.created_at)}</td><td><code>${esc(r.event_type)}</code></td>
        <td>${esc(r.actor_type)} ${esc(truncId(r.actor_id || "", 24))}</td>
        <td>${subjectLink(r)}</td><td>${esc(r.seq ?? "—")}</td>
        <td><button type="button" class="btn btn-ghost btn-sm" data-expand="${esc(detailId)}" aria-expanded="false">Details</button></td></tr>
      <tr class="detail-row" id="${esc(detailId)}" hidden><td colspan="6">
        ${r.payload !== undefined ? jsonDetails(r.payload, "Payload (non-PII by contract)") : ""}
        <dl class="kv">
          <dt>Entry ID</dt><dd>${copyable(r.entry_id)}</dd>
          <dt>Prev hash</dt><dd>${copyable(r.prev_hash)}</dd>
          <dt>Entry hash</dt><dd>${copyable(r.entry_hash)}</dd>
        </dl></td></tr>`;
    },
  });
  $("#audit-filter").addEventListener("submit", (e) => { e.preventDefault(); list.reload(); });
}

// ---------------------------------------------------------------------------
// Global wiring
// ---------------------------------------------------------------------------

function wireGlobal() {
  wireDialog();

  document.addEventListener("click", async (e) => {
    const expandBtn = e.target.closest("[data-expand]");
    if (expandBtn) {
      const row = document.getElementById(expandBtn.dataset.expand);
      if (row) {
        const open = row.hidden;
        row.hidden = !open;
        expandBtn.setAttribute("aria-expanded", String(open));
        expandBtn.textContent = open ? "Hide" : "Details";
      }
      return;
    }
    const copyEl = e.target.closest("[data-copy]");
    if (copyEl) {
      try { await navigator.clipboard.writeText(copyEl.dataset.copy); announce("Copied to clipboard"); }
      catch { /* clipboard unavailable */ }
      return;
    }
    if (e.target.closest("[data-retry]")) { render(); return; }
    const anchor = e.target.closest('a[href^="/console/"]');
    if (anchor && !e.metaKey && !e.ctrlKey && !e.shiftKey && e.button === 0) {
      e.preventDefault();
      navigate(anchor.getAttribute("href"));
    }
  });

  document.addEventListener("keydown", async (e) => {
    const copyEl = e.target.closest?.("[data-copy]");
    if (copyEl && (e.key === "Enter" || e.key === " ")) {
      e.preventDefault();
      try { await navigator.clipboard.writeText(copyEl.dataset.copy); announce("Copied to clipboard"); }
      catch { /* clipboard unavailable */ }
    }
  });

  window.addEventListener("popstate", () => render());

  $("#logout-btn")?.addEventListener("click", async () => {
    try {
      await rawFetch("/console/logout", { method: "POST", body: {}, csrf: true });
    } catch { /* session may already be gone */ }
    session = null; csrfToken = null;
    location.href = "/console/login";
  });
}

wireGlobal();
render();
