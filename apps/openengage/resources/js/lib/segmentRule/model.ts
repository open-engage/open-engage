/**
 * Segment Rule IR v1 — builder domain model.
 *
 * The dashboard edits a lossless, UI-friendly draft (stable node ids, string
 * inputs, explicit value types) and converts it to/from the wire contract
 * (Rule IR v1 JSON, spec 01 §7.1). Validation mirrors the server limits so
 * operators get inline feedback before the request leaves the browser; the
 * server remains the source of truth.
 */

export type AttributeOp = 'eq' | 'neq' | 'in' | 'gt' | 'gte' | 'lt' | 'lte' | 'exists' | 'contains';
export type AttributeValueType = 'string' | 'number' | 'boolean' | 'null';
export type EventOp = 'gte' | 'lte' | 'eq';
export type EventFilterOp = 'eq' | 'neq' | 'gt' | 'gte' | 'lt' | 'lte' | 'exists';
export type EventFilterValueType = 'string' | 'number' | 'boolean';

/** Sampled field discovery supplied by the server; null when unavailable. */
export interface SegmentCatalog {
    attributes: string[];
    events: string[];
    properties: Record<string, string[]>;
}
export type ConsentChannel = 'email' | 'sms' | 'webhook' | 'push' | 'in_app';
export type ConsentStatus = 'granted' | 'denied' | 'revoked';
export type WindowUnit = 'seconds' | 'minutes' | 'hours' | 'days';
export type AttributeValueKind = 'typed' | 'list' | 'number' | 'boolean' | 'text';

export interface AttributeDraft {
    id: string;
    kind: 'attribute';
    negated: boolean;
    attribute: string;
    op: AttributeOp;
    valueType: AttributeValueType;
    value: string;
}

export interface EventFilterDraft {
    id: string;
    property: string;
    op: EventFilterOp;
    valueType: EventFilterValueType;
    value: string;
}

export interface EventDraft {
    id: string;
    kind: 'event';
    negated: boolean;
    event: string;
    op: EventOp;
    count: string;
    windowAmount: string;
    windowUnit: WindowUnit;
    /** Occurrence filters: every filter must match on the same event occurrence. */
    filters: EventFilterDraft[];
}

export interface ConsentDraft {
    id: string;
    kind: 'consent';
    negated: boolean;
    channel: ConsentChannel;
    purpose: string;
    status: ConsentStatus;
}

export interface GroupDraft {
    id: string;
    kind: 'group';
    negated: boolean;
    combinator: 'and' | 'or';
    children: DraftNode[];
}

export type DraftNode = AttributeDraft | EventDraft | ConsentDraft | GroupDraft;

export type RuleIssueField =
    | 'rule'
    | 'attribute'
    | 'op'
    | 'value'
    | 'event'
    | 'count'
    | 'window'
    | 'filters'
    | 'children'
    | 'depth'
    | 'channel'
    | 'purpose'
    | 'status';

export interface RuleIssue {
    nodeId: string;
    field: RuleIssueField;
    message: string;
}

export type RuleJson = Record<string, unknown>;

export type BuildResult = { ok: true; rule: RuleJson } | { ok: false; issues: RuleIssue[] };

export const RULE_LIMITS = {
    maxDepth: 8,
    maxNodes: 100,
    maxChildren: 20,
    maxEventPredicates: 20,
    maxEventFilters: 5,
    maxAttributePredicates: 50,
    maxInValues: 100,
    maxWindowSeconds: 90 * 86_400,
    maxCount: 1_000_000,
    maxStringLength: 1024,
} as const;

export const ATTRIBUTE_OPERATORS: ReadonlyArray<{
    value: AttributeOp;
    label: string;
    valueKind: AttributeValueKind;
}> = [
    { value: 'eq', label: 'is', valueKind: 'typed' },
    { value: 'neq', label: 'is not', valueKind: 'typed' },
    { value: 'in', label: 'is one of', valueKind: 'list' },
    { value: 'gt', label: 'greater than', valueKind: 'number' },
    { value: 'gte', label: 'greater than or equal', valueKind: 'number' },
    { value: 'lt', label: 'less than', valueKind: 'number' },
    { value: 'lte', label: 'less than or equal', valueKind: 'number' },
    { value: 'exists', label: 'exists', valueKind: 'boolean' },
    { value: 'contains', label: 'contains', valueKind: 'text' },
];

export const EVENT_OPERATORS: ReadonlyArray<{ value: EventOp; label: string }> = [
    { value: 'gte', label: 'at least' },
    { value: 'lte', label: 'at most' },
    { value: 'eq', label: 'exactly' },
];

export const EVENT_FILTER_OPERATORS: ReadonlyArray<{
    value: EventFilterOp;
    label: string;
    valueKind: 'typed' | 'number' | 'boolean';
}> = [
    { value: 'eq', label: 'is', valueKind: 'typed' },
    { value: 'neq', label: 'is not', valueKind: 'typed' },
    { value: 'gt', label: 'greater than', valueKind: 'number' },
    { value: 'gte', label: 'greater than or equal', valueKind: 'number' },
    { value: 'lt', label: 'less than', valueKind: 'number' },
    { value: 'lte', label: 'less than or equal', valueKind: 'number' },
    { value: 'exists', label: 'exists', valueKind: 'boolean' },
];

export const EVENT_FILTER_VALUE_TYPES: ReadonlyArray<{ value: EventFilterValueType; label: string }> = [
    { value: 'string', label: 'Text' },
    { value: 'number', label: 'Number' },
    { value: 'boolean', label: 'Boolean' },
];

/** Longest allowed event window given the configured raw-event retention (days). */
export function retentionWindowSeconds(retentionDays?: number): number {
    if (retentionDays === undefined || !Number.isFinite(retentionDays)) {
        return RULE_LIMITS.maxWindowSeconds;
    }
    const days = Math.min(90, Math.max(1, Math.floor(retentionDays)));
    return days * 86_400;
}

export const CONSENT_CHANNELS: ReadonlyArray<{ value: ConsentChannel; label: string }> = [
    { value: 'email', label: 'Email' },
    { value: 'push', label: 'Push' },
    { value: 'in_app', label: 'In-App' },
    { value: 'sms', label: 'SMS' },
    { value: 'webhook', label: 'Webhook' },
];

export const CONSENT_STATUSES: ReadonlyArray<{ value: ConsentStatus; label: string }> = [
    { value: 'granted', label: 'Granted' },
    { value: 'denied', label: 'Denied' },
    { value: 'revoked', label: 'Revoked' },
];

export const WINDOW_UNITS: ReadonlyArray<{ value: WindowUnit; label: string; plural: string }> = [
    { value: 'seconds', label: 'second', plural: 'seconds' },
    { value: 'minutes', label: 'minute', plural: 'minutes' },
    { value: 'hours', label: 'hour', plural: 'hours' },
    { value: 'days', label: 'day', plural: 'days' },
];

export const COMMON_ATTRIBUTES: ReadonlyArray<string> = [
    'country',
    'city',
    'plan',
    'email_verified',
    'lifecycle_stage',
    'signup_source',
    'utm_source',
    'utm_campaign',
    'loyalty_tier',
    'total_orders',
    'lifetime_value',
    'preferred_language',
    'company.size',
    'company.industry',
];

export const COMMON_EVENTS: ReadonlyArray<string> = [
    'page_viewed',
    'product_viewed',
    'cart_item_added',
    'cart_abandoned',
    'checkout_started',
    'order_completed',
    'signed_up',
    'login',
    'email_clicked',
    'trial_started',
];

const UNIT_SECONDS: Record<WindowUnit, number> = {
    seconds: 1,
    minutes: 60,
    hours: 3_600,
    days: 86_400,
};

const ATTRIBUTE_RE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$/;
const EVENT_RE = /^[a-z][a-z0-9_]{0,99}$/;
const PURPOSE_RE = /^[a-z][a-z0-9_]{0,99}$/;

const ATTRIBUTE_MSG = {
    required: 'Attribute is required.',
    invalid: 'Use letters, digits, and underscores; up to 4 dot-separated segments.',
    valueRequired: 'A value is required.',
    valueNumber: 'Enter a number.',
    valueBoolean: 'Choose true or false.',
    valueTooLong: 'Keep values to 1024 characters or fewer.',
    listEmpty: 'Enter at least one value.',
    listMax: 'At most 100 values are allowed.',
    listBoolean: 'Each value must be true or false.',
    exists: 'Choose exists or does not exist.',
};

const EVENT_MSG = {
    required: 'Event name is required.',
    invalid: 'Use lowercase letters, digits, and underscores; start with a letter.',
    count: 'Enter a whole number from 0 to 1,000,000.',
    window: 'Window must be between 1 second and 90 days.',
    purpose: 'Use lowercase letters, digits and underscores; start with a letter.',
};

let idCounter = 0;

function nextId(prefix: string): string {
    idCounter += 1;
    return `${prefix}_${idCounter}`;
}

export function newAttribute(overrides: Partial<Omit<AttributeDraft, 'id' | 'kind'>> = {}): AttributeDraft {
    return {
        id: nextId('attr'),
        kind: 'attribute',
        negated: false,
        attribute: '',
        op: 'eq',
        valueType: 'string',
        value: '',
        ...overrides,
    };
}

export function newEventFilter(
    overrides: Partial<Omit<EventFilterDraft, 'id'>> = {},
): EventFilterDraft {
    return {
        id: nextId('filter'),
        property: '',
        op: 'eq',
        valueType: 'string',
        value: '',
        ...overrides,
    };
}

export function newEvent(overrides: Partial<Omit<EventDraft, 'id' | 'kind'>> = {}): EventDraft {
    return {
        id: nextId('event'),
        kind: 'event',
        negated: false,
        event: '',
        op: 'gte',
        count: '1',
        windowAmount: '7',
        windowUnit: 'days',
        filters: [],
        ...overrides,
    };
}

export function newConsent(overrides: Partial<Omit<ConsentDraft, 'id' | 'kind'>> = {}): ConsentDraft {
    return {
        id: nextId('consent'),
        kind: 'consent',
        negated: false,
        channel: 'email',
        purpose: 'marketing',
        status: 'granted',
        ...overrides,
    };
}

export function newGroup(overrides: Partial<Omit<GroupDraft, 'id' | 'kind'>> = {}): GroupDraft {
    return {
        id: nextId('group'),
        kind: 'group',
        negated: false,
        combinator: 'and',
        children: [],
        ...overrides,
    };
}

/** Starter state for a new segment: one blank attribute condition in an AND group. */
export function defaultRuleDraft(): GroupDraft {
    return newGroup({ children: [newAttribute()] });
}

// ---------------------------------------------------------------------------
// Parsing Rule IR -> draft
// ---------------------------------------------------------------------------

function parseWindowSeconds(window: string): number | null {
    const match = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$/.exec(window);
    if (!match) {
        return null;
    }
    const [, days, hours, minutes, seconds] = match;
    const hasTimePart = window.includes('T');
    if (hasTimePart && !hours && !minutes && !seconds) {
        return null;
    }
    if (!days && !hours && !minutes && !seconds) {
        return null;
    }
    const total =
        Number(days ?? 0) * UNIT_SECONDS.days +
        Number(hours ?? 0) * UNIT_SECONDS.hours +
        Number(minutes ?? 0) * UNIT_SECONDS.minutes +
        Number(seconds ?? 0);
    return total > 0 ? total : null;
}

function splitWindow(totalSeconds: number): { amount: string; unit: WindowUnit } {
    const units: WindowUnit[] = ['days', 'hours', 'minutes'];
    for (const unit of units) {
        if (totalSeconds % UNIT_SECONDS[unit] === 0) {
            return { amount: String(totalSeconds / UNIT_SECONDS[unit]), unit };
        }
    }
    return { amount: String(totalSeconds), unit: 'seconds' };
}

function parseScalarValue(raw: unknown): { valueType: AttributeValueType; value: string } | null {
    if (raw === null) {
        return { valueType: 'null', value: '' };
    }
    if (typeof raw === 'string') {
        return { valueType: 'string', value: raw };
    }
    if (typeof raw === 'number' && Number.isFinite(raw)) {
        return { valueType: 'number', value: String(raw) };
    }
    if (typeof raw === 'boolean') {
        return { valueType: 'boolean', value: raw ? 'true' : 'false' };
    }
    return null;
}

function parseInValue(raw: unknown): { valueType: AttributeValueType; value: string } | null {
    if (!Array.isArray(raw) || raw.length === 0) {
        return null;
    }
    const first = parseScalarValue(raw[0]);
    if (!first || first.valueType === 'null') {
        return null;
    }
    const parts: string[] = [];
    for (const item of raw) {
        const parsed = parseScalarValue(item);
        if (!parsed || parsed.valueType !== first.valueType) {
            return null;
        }
        parts.push(parsed.value);
    }
    return { valueType: first.valueType, value: parts.join(', ') };
}

function parseAttributeNode(obj: Record<string, unknown>): AttributeDraft | null {
    const attribute = typeof obj.attribute === 'string' ? obj.attribute : null;
    const op = typeof obj.op === 'string' ? obj.op : '';
    if (attribute === null || !ATTRIBUTE_OPERATORS.some((entry) => entry.value === op)) {
        return null;
    }
    const attributeOp = op as AttributeOp;
    let typed: { valueType: AttributeValueType; value: string } | null;
    switch (attributeOp) {
        case 'in':
            typed = parseInValue(obj.value);
            break;
        case 'gt':
        case 'gte':
        case 'lt':
        case 'lte':
            typed =
                typeof obj.value === 'number' && Number.isFinite(obj.value)
                    ? { valueType: 'number', value: String(obj.value) }
                    : null;
            break;
        case 'exists':
            typed =
                typeof obj.value === 'boolean' ? { valueType: 'boolean', value: obj.value ? 'true' : 'false' } : null;
            break;
        case 'contains':
            typed = typeof obj.value === 'string' ? { valueType: 'string', value: obj.value } : null;
            break;
        default:
            typed = parseScalarValue(obj.value);
            break;
    }
    if (!typed) {
        return null;
    }
    return newAttribute({ attribute, op: attributeOp, valueType: typed.valueType, value: typed.value });
}

function utf8ByteLength(raw: string): number {
    return new TextEncoder().encode(raw).length;
}

function parseEventFilter(raw: unknown): Omit<EventFilterDraft, 'id'> | null {
    if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
        return null;
    }
    const obj = raw as Record<string, unknown>;
    const keys = Object.keys(obj);
    if (keys.length !== 3 || !('property' in obj) || !('op' in obj) || !('value' in obj)) {
        return null;
    }
    const property = typeof obj.property === 'string' ? obj.property : null;
    const op = typeof obj.op === 'string' ? (obj.op as EventFilterOp) : null;
    if (
        property === null ||
        property.length > 128 ||
        !ATTRIBUTE_RE.test(property) ||
        op === null ||
        !EVENT_FILTER_OPERATORS.some((entry) => entry.value === op)
    ) {
        return null;
    }
    const operator = EVENT_FILTER_OPERATORS.find((entry) => entry.value === op);
    const value = obj.value;
    if (operator?.valueKind === 'number') {
        return typeof value === 'number' && Number.isFinite(value)
            ? { property, op, valueType: 'number', value: String(value) }
            : null;
    }
    if (operator?.valueKind === 'boolean') {
        return typeof value === 'boolean'
            ? { property, op, valueType: 'boolean', value: value ? 'true' : 'false' }
            : null;
    }
    if (typeof value === 'string') {
        return utf8ByteLength(value) <= RULE_LIMITS.maxStringLength
            ? { property, op, valueType: 'string', value }
            : null;
    }
    if (typeof value === 'number' && Number.isFinite(value)) {
        return { property, op, valueType: 'number', value: String(value) };
    }
    if (typeof value === 'boolean') {
        return { property, op, valueType: 'boolean', value: value ? 'true' : 'false' };
    }
    return null;
}

function parseEventNode(obj: Record<string, unknown>): EventDraft | null {
    if (Object.keys(obj).some((key) => !['type', 'event', 'window', 'op', 'count', 'filters'].includes(key))) {
        return null;
    }
    const event = typeof obj.event === 'string' ? obj.event : null;
    const window = typeof obj.window === 'string' ? parseWindowSeconds(obj.window) : null;
    const op = obj.op === 'gte' || obj.op === 'lte' || obj.op === 'eq' ? obj.op : null;
    const count = typeof obj.count === 'number' && Number.isInteger(obj.count) ? obj.count : null;
    if (event === null || window === null || op === null || count === null) {
        return null;
    }
    let filters: EventFilterDraft[] = [];
    if ('filters' in obj) {
        if (!Array.isArray(obj.filters) || obj.filters.length === 0 || obj.filters.length > RULE_LIMITS.maxEventFilters) {
            return null;
        }
        const parsed: EventFilterDraft[] = [];
        for (const raw of obj.filters) {
            const filter = parseEventFilter(raw);
            if (!filter) {
                return null;
            }
            parsed.push(newEventFilter(filter));
        }
        filters = parsed;
    }
    const split = splitWindow(window);
    return newEvent({
        event,
        op,
        count: String(count),
        windowAmount: split.amount,
        windowUnit: split.unit,
        filters,
    });
}

function parseConsentNode(obj: Record<string, unknown>): ConsentDraft | null {
    if (
        typeof obj.channel === 'string' &&
        ['email', 'sms', 'webhook', 'push', 'in_app'].includes(obj.channel) &&
        typeof obj.purpose === 'string' &&
        PURPOSE_RE.test(obj.purpose) &&
        typeof obj.status === 'string' &&
        ['granted', 'denied', 'revoked'].includes(obj.status)
    ) {
        return newConsent({
            channel: obj.channel as ConsentChannel,
            purpose: obj.purpose,
            status: obj.status as ConsentStatus,
        });
    }
    return null;
}

/** Recognises an AND group that is exactly paired gte/lte bounds for one event count. */
function parseExactBounds(obj: Record<string, unknown>): EventDraft | null {
    if (!Array.isArray(obj.children) || obj.children.length !== 2) {
        return null;
    }
    const a = obj.children[0];
    const b = obj.children[1];
    if (
        a === null ||
        b === null ||
        typeof a !== 'object' ||
        typeof b !== 'object' ||
        Array.isArray(a) ||
        Array.isArray(b)
    ) {
        return null;
    }
    const left = a as Record<string, unknown>;
    const right = b as Record<string, unknown>;
    if (left.type !== 'event' || right.type !== 'event') {
        return null;
    }
    const ops = [left.op, right.op];
    if (!ops.includes('gte') || !ops.includes('lte')) {
        return null;
    }
    if (
        'filters' in left ||
        'filters' in right ||
        !parseEventNode(right) ||
        left.event !== right.event ||
        left.window !== right.window ||
        left.count !== right.count ||
        typeof left.event !== 'string' ||
        typeof left.window !== 'string' ||
        typeof left.count !== 'number' ||
        !Number.isInteger(left.count) ||
        left.count < 1
    ) {
        return null;
    }
    const parsed = parseEventNode({ ...left, op: 'gte' });
    if (!parsed) {
        return null;
    }
    return { ...parsed, op: 'eq' };
}

function parseNode(raw: unknown): DraftNode | null {
    if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
        return null;
    }
    const obj = raw as Record<string, unknown>;
    switch (obj.type) {
        case 'attribute': {
            return parseAttributeNode(obj);
        }
        case 'event': {
            return parseEventNode(obj);
        }
        case 'consent': {
            return parseConsentNode(obj);
        }
        case 'and':
        case 'or': {
            if (!Array.isArray(obj.children)) {
                return null;
            }
            if (obj.type === 'and') {
                const exact = parseExactBounds(obj);
                if (exact) {
                    return exact;
                }
            }
            const children: DraftNode[] = [];
            for (const child of obj.children) {
                const parsed = parseNode(child);
                if (!parsed) {
                    return null;
                }
                children.push(parsed);
            }
            return newGroup({ combinator: obj.type === 'and' ? 'and' : 'or', children });
        }
        case 'not': {
            const child = parseNode(obj.child);
            if (!child) {
                return null;
            }
            child.negated = !child.negated;
            return child;
        }
        default:
            return null;
    }
}

/** Converts a Rule IR v1 document into the builder draft, or null if unsupported. */
export function parseRule(rule: unknown): GroupDraft | null {
    const node = parseNode(rule);
    if (!node) {
        return null;
    }
    return node.kind === 'group' ? node : newGroup({ children: [node] });
}

// ---------------------------------------------------------------------------
// Validation (mirrors spec 01 §7.1 / engine limits)
// ---------------------------------------------------------------------------

function splitList(raw: string): string[] {
    return raw
        .split(',')
        .map((item) => item.trim())
        .filter((item) => item.length > 0);
}

function isFiniteNumber(raw: string): boolean {
    return raw.trim() !== '' && Number.isFinite(Number(raw.trim()));
}

function isWholeNumber(raw: string): boolean {
    return /^\d+$/.test(raw.trim());
}

function validateAttributeValue(node: AttributeDraft, issues: RuleIssue[]): void {
    const push = (message: string) => issues.push({ nodeId: node.id, field: 'value', message });
    const operator = ATTRIBUTE_OPERATORS.find((entry) => entry.value === node.op);
    const raw = node.value;
    const trimmed = raw.trim();
    switch (operator?.valueKind) {
        case 'typed':
            if (node.valueType === 'null') {
                return;
            }
            if (trimmed === '') {
                push(ATTRIBUTE_MSG.valueRequired);
                return;
            }
            if (node.valueType === 'number') {
                if (!isFiniteNumber(raw)) push(ATTRIBUTE_MSG.valueNumber);
            } else if (node.valueType === 'boolean') {
                if (trimmed !== 'true' && trimmed !== 'false') push(ATTRIBUTE_MSG.valueBoolean);
            } else if (raw.length > RULE_LIMITS.maxStringLength) {
                push(ATTRIBUTE_MSG.valueTooLong);
            }
            return;
        case 'list': {
            if (node.valueType === 'null') {
                push('Choose text, number, or boolean.');
                return;
            }
            const items = splitList(raw);
            if (items.length === 0) {
                push(ATTRIBUTE_MSG.listEmpty);
                return;
            }
            if (items.length > RULE_LIMITS.maxInValues) {
                push(ATTRIBUTE_MSG.listMax);
                return;
            }
            if (node.valueType === 'number' && items.some((item) => !isFiniteNumber(item))) {
                push(ATTRIBUTE_MSG.valueNumber);
            } else if (node.valueType === 'boolean' && items.some((item) => item !== 'true' && item !== 'false')) {
                push(ATTRIBUTE_MSG.listBoolean);
            } else if (node.valueType === 'string' && items.some((item) => item.length > RULE_LIMITS.maxStringLength)) {
                push(ATTRIBUTE_MSG.valueTooLong);
            }
            return;
        }
        case 'number':
            if (trimmed === '') {
                push(ATTRIBUTE_MSG.valueRequired);
            } else if (!isFiniteNumber(raw)) {
                push(ATTRIBUTE_MSG.valueNumber);
            }
            return;
        case 'boolean':
            if (trimmed !== 'true' && trimmed !== 'false') {
                push(ATTRIBUTE_MSG.exists);
            }
            return;
        case 'text':
            if (trimmed === '') {
                push(ATTRIBUTE_MSG.valueRequired);
            } else if (raw.length > RULE_LIMITS.maxStringLength) {
                push(ATTRIBUTE_MSG.valueTooLong);
            }
            return;
        default:
            push('Choose an operator.');
    }
}

function validateAttribute(node: AttributeDraft, issues: RuleIssue[]): void {
    const attribute = node.attribute.trim();
    if (attribute === '') {
        issues.push({ nodeId: node.id, field: 'attribute', message: ATTRIBUTE_MSG.required });
    } else if (attribute.length > 128 || !ATTRIBUTE_RE.test(attribute)) {
        issues.push({ nodeId: node.id, field: 'attribute', message: ATTRIBUTE_MSG.invalid });
    }
    if (!ATTRIBUTE_OPERATORS.some((entry) => entry.value === node.op)) {
        issues.push({ nodeId: node.id, field: 'op', message: 'Choose an operator.' });
        return;
    }
    validateAttributeValue(node, issues);
}

function windowSeconds(node: EventDraft): number | null {
    const raw = node.windowAmount.trim();
    if (!isWholeNumber(raw)) {
        return null;
    }
    const unit = WINDOW_UNITS.find((entry) => entry.value === node.windowUnit);
    if (!unit) {
        return null;
    }
    return Number(raw) * UNIT_SECONDS[unit.value];
}

function validateEventFilter(filter: EventFilterDraft, index: number, nodeId: string, issues: RuleIssue[]): void {
    const prefix = `Filter ${index + 1}: `;
    const push = (message: string) => issues.push({ nodeId, field: 'filters', message: prefix + message });
    const property = filter.property.trim();
    if (property === '') {
        push('property is required.');
    } else if (property.length > 128 || !ATTRIBUTE_RE.test(property)) {
        push(ATTRIBUTE_MSG.invalid);
    }
    const operator = EVENT_FILTER_OPERATORS.find((entry) => entry.value === filter.op);
    if (!operator) {
        push('choose an operator.');
        return;
    }
    const raw = filter.value;
    const trimmed = raw.trim();
    if (operator.valueKind === 'number') {
        if (filter.valueType !== 'number') {
            push('use a number for this operator.');
        } else if (trimmed === '') {
            push(ATTRIBUTE_MSG.valueRequired);
        } else if (!isFiniteNumber(raw)) {
            push(ATTRIBUTE_MSG.valueNumber);
        }
        return;
    }
    if (operator.valueKind === 'boolean') {
        if (filter.valueType !== 'boolean' || (trimmed !== 'true' && trimmed !== 'false')) {
            push(ATTRIBUTE_MSG.valueBoolean);
        }
        return;
    }
    if (trimmed === '') {
        push(ATTRIBUTE_MSG.valueRequired);
        return;
    }
    if (filter.valueType === 'number' && !isFiniteNumber(raw)) {
        push(ATTRIBUTE_MSG.valueNumber);
    } else if (filter.valueType === 'boolean' && trimmed !== 'true' && trimmed !== 'false') {
        push(ATTRIBUTE_MSG.valueBoolean);
    } else if (filter.valueType === 'string' && utf8ByteLength(raw) > RULE_LIMITS.maxStringLength) {
        push(ATTRIBUTE_MSG.valueTooLong);
    }
}

function validateEvent(node: EventDraft, issues: RuleIssue[], maxWindowSeconds: number): void {
    const name = node.event.trim();
    if (name === '') {
        issues.push({ nodeId: node.id, field: 'event', message: EVENT_MSG.required });
    } else if (!EVENT_RE.test(name)) {
        issues.push({ nodeId: node.id, field: 'event', message: EVENT_MSG.invalid });
    }
    const count = node.count.trim();
    const numeric = isWholeNumber(count) ? Number(count) : Number.NaN;
    if (!isWholeNumber(count) || numeric > RULE_LIMITS.maxCount) {
        issues.push({ nodeId: node.id, field: 'count', message: EVENT_MSG.count });
    }
    const seconds = windowSeconds(node);
    if (seconds === null || seconds < 1 || seconds > maxWindowSeconds) {
        issues.push({
            nodeId: node.id,
            field: 'window',
            message:
                maxWindowSeconds < RULE_LIMITS.maxWindowSeconds
                    ? `Window must be between 1 second and ${Math.round(maxWindowSeconds / 86_400)} days (event retention).`
                    : EVENT_MSG.window,
        });
    }
    if (node.filters.length > RULE_LIMITS.maxEventFilters) {
        issues.push({
            nodeId: node.id,
            field: 'filters',
            message: `At most ${RULE_LIMITS.maxEventFilters} property filters per event.`,
        });
    }
    node.filters.forEach((filter, index) => validateEventFilter(filter, index, node.id, issues));
}

function validateConsent(node: ConsentDraft, issues: RuleIssue[]): void {
    if (!CONSENT_CHANNELS.some((entry) => entry.value === node.channel)) {
        issues.push({ nodeId: node.id, field: 'channel', message: 'Choose a consent channel.' });
    }
    if (!PURPOSE_RE.test(node.purpose.trim())) {
        issues.push({ nodeId: node.id, field: 'purpose', message: EVENT_MSG.purpose });
    }
    if (!CONSENT_STATUSES.some((entry) => entry.value === node.status)) {
        issues.push({ nodeId: node.id, field: 'status', message: 'Choose a consent state.' });
    }
}

interface WalkStats {
    nodes: number;
    attributes: number;
    events: number;
}

function walkNode(
    node: DraftNode,
    depth: number,
    issues: RuleIssue[],
    stats: WalkStats,
    maxWindowSeconds: number,
): void {
    stats.nodes += 1;
    if (depth > RULE_LIMITS.maxDepth) {
        issues.push({ nodeId: node.id, field: 'depth', message: 'Maximum nesting depth is 8.' });
        return;
    }
    if (node.kind === 'attribute') {
        stats.attributes += 1;
        validateAttribute(node, issues);
        return;
    }
    if (node.kind === 'event') {
        stats.events += 1;
        validateEvent(node, issues, maxWindowSeconds);
        return;
    }
    if (node.kind === 'consent') {
        validateConsent(node, issues);
        return;
    }
    if (node.children.length === 0) {
        issues.push({ nodeId: node.id, field: 'children', message: 'Add at least one condition.' });
    } else if (node.children.length > RULE_LIMITS.maxChildren) {
        issues.push({
            nodeId: node.id,
            field: 'children',
            message: 'A group can hold at most 20 conditions.',
        });
    }
    for (const child of node.children) {
        walkNode(child, depth + 1, issues, stats, maxWindowSeconds);
    }
}

export function validateDraft(root: GroupDraft, retentionDays?: number): RuleIssue[] {
    const issues: RuleIssue[] = [];
    const stats: WalkStats = { nodes: 0, attributes: 0, events: 0 };
    walkNode(root, 1, issues, stats, retentionWindowSeconds(retentionDays));
    if (stats.nodes > RULE_LIMITS.maxNodes) {
        issues.unshift({
            nodeId: root.id,
            field: 'rule',
            message: 'Rule exceeds the maximum of 100 nodes.',
        });
    }
    if (stats.attributes > RULE_LIMITS.maxAttributePredicates) {
        issues.unshift({
            nodeId: root.id,
            field: 'rule',
            message: 'Rule exceeds the maximum of 50 attribute predicates.',
        });
    }
    if (stats.events > RULE_LIMITS.maxEventPredicates) {
        issues.unshift({
            nodeId: root.id,
            field: 'rule',
            message: 'Rule exceeds the maximum of 20 event predicates.',
        });
    }
    return issues;
}

// ---------------------------------------------------------------------------
// Serialising draft -> Rule IR
// ---------------------------------------------------------------------------

function windowToIso(amount: number, unit: WindowUnit): string {
    switch (unit) {
        case 'days':
            return `P${amount}D`;
        case 'hours':
            return `PT${amount}H`;
        case 'minutes':
            return `PT${amount}M`;
        case 'seconds':
            return `PT${amount}S`;
    }
}

function attributeValue(node: AttributeDraft): unknown {
    switch (node.op) {
        case 'gt':
        case 'gte':
        case 'lt':
        case 'lte':
            return Number(node.value.trim());
        case 'exists':
            return node.value.trim() === 'true';
        case 'contains':
            return node.value;
        case 'in': {
            const items = splitList(node.value);
            if (node.valueType === 'number') {
                return items.map((item) => Number(item));
            }
            if (node.valueType === 'boolean') {
                return items.map((item) => item === 'true');
            }
            return items;
        }
        default:
            if (node.valueType === 'null') {
                return null;
            }
            if (node.valueType === 'number') {
                return Number(node.value.trim());
            }
            if (node.valueType === 'boolean') {
                return node.value.trim() === 'true';
            }
            return node.value;
    }
}

function filterValue(filter: EventFilterDraft): unknown {
    const operator = EVENT_FILTER_OPERATORS.find((entry) => entry.value === filter.op);
    if (operator?.valueKind === 'number' || filter.valueType === 'number') {
        return Number(filter.value.trim());
    }
    if (operator?.valueKind === 'boolean' || filter.valueType === 'boolean') {
        return filter.value.trim() === 'true';
    }
    return filter.value;
}

function serializeCore(node: DraftNode): RuleJson {
    if (node.kind === 'attribute') {
        return {
            type: 'attribute',
            attribute: node.attribute.trim(),
            op: node.op,
            value: attributeValue(node),
        };
    }
    if (node.kind === 'event') {
        const event = node.event.trim();
        const window = windowToIso(Number(node.windowAmount.trim()), node.windowUnit);
        const count = Number(node.count.trim());
        const leaf: RuleJson = { type: 'event', event, window, op: node.op, count };
        if (node.filters.length > 0) {
            leaf.filters = node.filters.map((filter) => ({
                property: filter.property.trim(),
                op: filter.op,
                value: filterValue(filter),
            }));
        }
        return leaf;
    }
    if (node.kind === 'consent') {
        return {
            type: 'consent',
            channel: node.channel,
            purpose: node.purpose.trim(),
            status: node.status,
        };
    }
    return {
        type: node.combinator,
        children: node.children.map(serializeNode),
    };
}

function serializeNode(node: DraftNode): RuleJson {
    const core = serializeCore(node);
    return node.negated ? { type: 'not', child: core } : core;
}

/** Best-effort serialisation used for the raw JSON view (may be invalid). */
export function serializeDraft(root: GroupDraft): RuleJson {
    return serializeCore(root);
}

/** Validates the draft and converts it to a Rule IR v1 document. */
export function buildRule(root: GroupDraft, retentionDays?: number): BuildResult {
    const issues = validateDraft(root, retentionDays);
    if (issues.length > 0) {
        return { ok: false, issues };
    }
    return { ok: true, rule: serializeCore(root) };
}

// ---------------------------------------------------------------------------
// Immutable tree operations used by the builder UI
// ---------------------------------------------------------------------------

export function mapDraftNode(root: GroupDraft, nodeId: string, update: (node: DraftNode) => DraftNode): GroupDraft {
    function walk(node: DraftNode): DraftNode {
        if (node.id === nodeId) {
            return update(node);
        }
        if (node.kind !== 'group') {
            return node;
        }
        return { ...node, children: node.children.map(walk) };
    }
    return walk(root) as GroupDraft;
}

export function addChild(root: GroupDraft, groupId: string, child: DraftNode): GroupDraft {
    return mapDraftNode(root, groupId, (node) =>
        node.kind === 'group' ? { ...node, children: [...node.children, child] } : node,
    );
}

export function removeNode(root: GroupDraft, nodeId: string): GroupDraft {
    if (root.id === nodeId) {
        return root;
    }
    function walk(node: DraftNode): DraftNode {
        if (node.kind !== 'group') {
            return node;
        }
        return {
            ...node,
            children: node.children.filter((child) => child.id !== nodeId).map(walk),
        };
    }
    return walk(root) as GroupDraft;
}

export function draftStats(root: GroupDraft): {
    nodes: number;
    attributes: number;
    events: number;
} {
    const stats = { nodes: 0, attributes: 0, events: 0 };
    function walk(node: DraftNode): void {
        stats.nodes += 1;
        if (node.kind === 'attribute') {
            stats.attributes += 1;
        } else if (node.kind === 'event') {
            stats.events += 1;
        } else if (node.kind === 'group') {
            node.children.forEach(walk);
        }
    }
    walk(root);
    return stats;
}

// ---------------------------------------------------------------------------
// Human-readable summaries (detail page + live builder preview)
// ---------------------------------------------------------------------------

function literal(valueType: AttributeValueType, value: string): string {
    const trimmed = value.trim();
    if (trimmed === '') {
        return '…';
    }
    if (valueType === 'string') {
        return `"${value}"`;
    }
    return trimmed;
}

function summarizeAttribute(node: AttributeDraft): string {
    const attribute = node.attribute.trim() || '(attribute)';
    const raw = node.value;
    const trimmed = raw.trim();
    switch (node.op) {
        case 'eq':
            if (node.valueType === 'null') {
                return `${attribute} is null`;
            }
            return `${attribute} is ${literal(node.valueType, raw)}`;
        case 'neq':
            if (node.valueType === 'null') {
                return `${attribute} is not null`;
            }
            return `${attribute} is not ${literal(node.valueType, raw)}`;
        case 'in': {
            const items = splitList(raw);
            return items.length === 0
                ? `${attribute} is one of …`
                : `${attribute} is one of ${items.map((item) => literal(node.valueType, item)).join(', ')}`;
        }
        case 'gt':
            return `${attribute} > ${trimmed || '…'}`;
        case 'gte':
            return `${attribute} ≥ ${trimmed || '…'}`;
        case 'lt':
            return `${attribute} < ${trimmed || '…'}`;
        case 'lte':
            return `${attribute} ≤ ${trimmed || '…'}`;
        case 'exists':
            return trimmed === 'false' ? `${attribute} does not exist` : `${attribute} exists`;
        case 'contains':
            return `${attribute} contains ${trimmed === '' ? '…' : `"${raw}"`}`;
    }
}

function windowText(amount: string, unit: WindowUnit): string {
    const trimmed = amount.trim();
    if (trimmed === '' || !isWholeNumber(trimmed) || Number(trimmed) === 0) {
        return '…';
    }
    const entry = WINDOW_UNITS.find((candidate) => candidate.value === unit);
    const label = Number(trimmed) === 1 ? (entry?.label ?? unit) : (entry?.plural ?? unit);
    return `${trimmed} ${label}`;
}

function summarizeEventFilter(filter: EventFilterDraft): string {
    const property = filter.property.trim() || '(property)';
    const raw = filter.value;
    const trimmed = raw.trim();
    switch (filter.op) {
        case 'eq':
            return `${property} is ${literal(filter.valueType, raw)}`;
        case 'neq':
            return `${property} is not ${literal(filter.valueType, raw)}`;
        case 'gt':
            return `${property} > ${trimmed || '…'}`;
        case 'gte':
            return `${property} ≥ ${trimmed || '…'}`;
        case 'lt':
            return `${property} < ${trimmed || '…'}`;
        case 'lte':
            return `${property} ≤ ${trimmed || '…'}`;
        case 'exists':
            return trimmed === 'false' ? `${property} does not exist` : `${property} exists`;
    }
}

function summarizeEvent(node: EventDraft): string {
    const event = node.event.trim() || '(event)';
    const count = node.count.trim() || '…';
    const opLabel = node.op === 'gte' ? 'at least' : node.op === 'lte' ? 'at most' : 'exactly';
    const times = count === '1' ? 'time' : 'times';
    const core = `${event} ${opLabel} ${count} ${times} in the last ${windowText(node.windowAmount, node.windowUnit)}`;
    if (node.filters.length === 0) {
        return core;
    }
    return `${core} where ${node.filters.map(summarizeEventFilter).join(' and ')}`;
}

function summarizeConsent(node: ConsentDraft): string {
    const purpose = node.purpose.trim() || '(purpose)';
    return `${node.channel} consent for "${purpose}" is ${node.status}`;
}

function summarizeGroupChildren(group: GroupDraft): string {
    const joiner = group.combinator === 'and' ? ' AND ' : ' OR ';
    return group.children.map(summarizeNode).join(joiner);
}

function summarizeNode(node: DraftNode): string {
    if (node.kind === 'attribute') {
        const core = summarizeAttribute(node);
        return node.negated ? `NOT (${core})` : core;
    }
    if (node.kind === 'event') {
        const core = summarizeEvent(node);
        return node.negated ? `NOT (${core})` : core;
    }
    if (node.kind === 'consent') {
        const core = summarizeConsent(node);
        return node.negated ? `NOT (${core})` : core;
    }
    const inner = summarizeGroupChildren(node);
    if (inner === '') {
        return node.negated ? 'NOT (empty group)' : '(empty group)';
    }
    if (node.negated) {
        return `NOT (${inner})`;
    }
    return node.children.length > 1 ? `(${inner})` : inner;
}

/** One-line human summary of the draft, used for the live builder preview. */
export function summarizeDraft(root: GroupDraft): string {
    const inner = summarizeGroupChildren(root);
    if (inner === '') {
        return 'No conditions yet.';
    }
    return root.negated ? `NOT (${inner})` : inner;
}

/** Human summary of a Rule IR v1 JSON document (falls back to compact JSON). */
export function describeRule(rule: unknown): string {
    const draft = parseRule(rule);
    if (draft) {
        return summarizeDraft(draft);
    }
    try {
        return JSON.stringify(rule) ?? String(rule);
    } catch {
        return String(rule);
    }
}
