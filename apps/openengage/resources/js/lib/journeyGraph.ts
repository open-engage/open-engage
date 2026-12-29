/**
 * Pure layout helpers for the journey definition canvas. Nodes flow
 * top-to-bottom in levels derived from the directed edges (trigger → wait →
 * branch → parallel actions → merged exit); siblings within a level share a
 * centered row. The result is plain data so the canvas can render SVG
 * connectors and positioned cards without measuring the DOM.
 */

export const NODE_WIDTH = 288;
export const NODE_HEIGHT = 104;
export const COLUMN_GAP = 32;
export const ROW_GAP = 56;
export const CANVAS_PADDING = 32;

export interface JourneyGraphNode {
    id: string;
    type: string;
    name?: string;
    raw: Record<string, unknown>;
    level: number;
    row: number;
    x: number;
    y: number;
}

export interface JourneyGraphEdge {
    from: string;
    to: string;
    label: string;
    x1: number;
    y1: number;
    x2: number;
    y2: number;
    path: string;
}

export interface JourneyGraph {
    nodes: JourneyGraphNode[];
    edges: JourneyGraphEdge[];
    width: number;
    height: number;
    levels: number;
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function str(value: unknown): string | undefined {
    return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function asInputNodes(nodes: unknown): Array<Record<string, unknown>> {
    return Array.isArray(nodes) ? nodes.filter(isRecord) : [];
}

function asInputEdges(edges: unknown): Array<Record<string, unknown>> {
    return Array.isArray(edges) ? edges.filter(isRecord) : [];
}

export function buildJourneyGraph(rawNodes: unknown, rawEdges: unknown, entryNodeId?: string | null): JourneyGraph {
    const sourceNodes = asInputNodes(rawNodes);
    const seen = new Set<string>();
    const nodes: Pick<JourneyGraphNode, 'id' | 'type' | 'name' | 'raw'>[] = [];
    for (const raw of sourceNodes) {
        const id = str(raw.id);
        if (!id || seen.has(id)) {
            continue;
        }
        seen.add(id);
        nodes.push({
            id,
            type: str(raw.type) ?? 'unknown',
            name: str(raw.name),
            raw,
        });
    }

    if (nodes.length === 0) {
        return {
            nodes: [],
            edges: [],
            width: NODE_WIDTH + CANVAS_PADDING * 2,
            height: NODE_HEIGHT + CANVAS_PADDING * 2,
            levels: 0,
        };
    }

    const ids = new Set(nodes.map((node) => node.id));
    const rawEdgesClean = asInputEdges(rawEdges)
        .map((edge) => ({
            from: str(edge.from) ?? '',
            to: str(edge.to) ?? '',
            label: str(edge.label) ?? 'next',
        }))
        .filter((edge) => ids.has(edge.from) && ids.has(edge.to));

    const adjacency = new Map<string, string[]>();
    for (const edge of rawEdgesClean) {
        const list = adjacency.get(edge.from) ?? [];
        list.push(edge.to);
        adjacency.set(edge.from, list);
    }

    const levelById = new Map<string, number>();
    const startId = entryNodeId && ids.has(entryNodeId) ? entryNodeId : nodes[0].id;

    // Longest-path layering from the entry node, bounded by node count so a
    // malformed cyclic definition still terminates.
    const walkOrder: string[] = [startId];
    const visited = new Set<string>([startId]);
    while (walkOrder.length > 0) {
        const current = walkOrder.shift()!;
        for (const next of adjacency.get(current) ?? []) {
            if (!visited.has(next)) {
                visited.add(next);
                walkOrder.push(next);
            }
        }
    }
    const reachable = new Set(visited);

    levelById.set(startId, 0);
    for (const node of nodes) {
        if (!levelById.has(node.id)) {
            levelById.set(node.id, 0);
        }
    }
    for (let pass = 0; pass < nodes.length; pass += 1) {
        let changed = false;
        for (const edge of rawEdgesClean) {
            if (edge.from === edge.to || !reachable.has(edge.from)) {
                continue;
            }
            const next = (levelById.get(edge.from) ?? 0) + 1;
            if (next > (levelById.get(edge.to) ?? 0) && next < nodes.length) {
                levelById.set(edge.to, next);
                changed = true;
            }
        }
        if (!changed) {
            break;
        }
    }

    // Unreachable nodes keep their own internal layering below the reachable
    // flow instead of colliding with the entry row.
    let maxReachableLevel = 0;
    for (const id of reachable) {
        maxReachableLevel = Math.max(maxReachableLevel, levelById.get(id) ?? 0);
    }
    const unreachableBase = maxReachableLevel + 1;
    for (const node of nodes) {
        if (!reachable.has(node.id)) {
            levelById.set(node.id, unreachableBase);
        }
    }
    for (let pass = 0; pass < nodes.length; pass += 1) {
        let changed = false;
        for (const edge of rawEdgesClean) {
            if (edge.from === edge.to || reachable.has(edge.from) || reachable.has(edge.to)) {
                continue;
            }
            const next = (levelById.get(edge.from) ?? unreachableBase) + 1;
            if (next > (levelById.get(edge.to) ?? unreachableBase)) {
                levelById.set(edge.to, next);
                changed = true;
            }
        }
        if (!changed) {
            break;
        }
    }

    // Branch siblings read left-to-right in decision order (true/control/
    // matched before false/variants/timeout), regardless of source order.
    const incomingLabel = new Map<string, string>();
    for (const edge of rawEdgesClean) {
        if (!incomingLabel.has(edge.to)) {
            incomingLabel.set(edge.to, edge.label);
        }
    }
    const labelRank = (label: string | undefined): number => {
        switch (label) {
            case 'true':
            case 'control':
            case 'matched':
                return 0;
            case 'next':
                return 1;
            case 'false':
                return 3;
            case 'timeout':
                return 4;
            default:
                return label && label.startsWith('variant') ? 2 : 2;
        }
    };

    // Group by level; siblings order by incoming branch label, then source order.
    const grouped = new Map<number, Array<(typeof nodes)[number]>>();
    for (const node of nodes) {
        const level = levelById.get(node.id) ?? 0;
        const bucket = grouped.get(level) ?? [];
        bucket.push(node);
        grouped.set(level, bucket);
    }
    for (const bucket of grouped.values()) {
        bucket.sort(
            (a, b) =>
                labelRank(incomingLabel.get(a.id)) - labelRank(incomingLabel.get(b.id)) ||
                nodes.indexOf(a) - nodes.indexOf(b),
        );
    }
    const orderedLevels = [...grouped.keys()].sort((a, b) => a - b);
    const levelIndex = new Map<number, number>();
    orderedLevels.forEach((level, index) => levelIndex.set(level, index));

    // Vertical flow: level index becomes the row (y); siblings within a level
    // share a horizontally centered row (x).
    let maxSiblings = 1;
    for (const level of orderedLevels) {
        maxSiblings = Math.max(maxSiblings, (grouped.get(level) ?? []).length);
    }
    const contentWidth = maxSiblings * NODE_WIDTH + (maxSiblings - 1) * COLUMN_GAP;
    const layoutNodes: JourneyGraphNode[] = [];
    for (const level of orderedLevels) {
        const bucket = grouped.get(level) ?? [];
        const rowIndex = levelIndex.get(level) ?? 0;
        const rowWidth = bucket.length * NODE_WIDTH + (bucket.length - 1) * COLUMN_GAP;
        const startX = CANVAS_PADDING + Math.max(0, (contentWidth - rowWidth) / 2);
        const y = CANVAS_PADDING + rowIndex * (NODE_HEIGHT + ROW_GAP);
        bucket.forEach((node, row) => {
            layoutNodes.push({
                ...node,
                level: rowIndex,
                row,
                x: startX + row * (NODE_WIDTH + COLUMN_GAP),
                y,
            });
        });
    }

    const byId = new Map(layoutNodes.map((node) => [node.id, node]));
    const layoutEdges: JourneyGraphEdge[] = [];
    for (const edge of rawEdgesClean) {
        const from = byId.get(edge.from);
        const to = byId.get(edge.to);
        if (!from || !to) {
            continue;
        }
        const x1 = from.x + NODE_WIDTH / 2;
        const y1 = from.y + NODE_HEIGHT;
        const x2 = to.x + NODE_WIDTH / 2;
        const y2 = to.y;
        const forward = to.level > from.level;
        const bend = Math.max(28, Math.abs(y2 - y1) / 2);
        const path = forward
            ? `M ${x1} ${y1} C ${x1} ${y1 + bend}, ${x2} ${y2 - bend}, ${x2} ${y2}`
            : `M ${x1} ${y1} C ${x1 + 72} ${y1 + 48}, ${x2 + 72} ${y2 - 48}, ${x2} ${y2}`;
        layoutEdges.push({ from: edge.from, to: edge.to, label: edge.label, x1, y1, x2, y2, path });
    }

    const levels = orderedLevels.length;
    return {
        nodes: layoutNodes,
        edges: layoutEdges,
        width: contentWidth + CANVAS_PADDING * 2,
        height: Math.max(1, levels) * (NODE_HEIGHT + ROW_GAP) - ROW_GAP + CANVAS_PADDING * 2,
        levels,
    };
}

/** Required outgoing edge labels per node type (mirrors server validation). */
export function requiredEdgeLabels(node: Record<string, unknown>): string[] {
    switch (str(node.type)) {
        case 'condition':
            return ['true', 'false'];
        case 'wait_until_event':
            return ['matched', 'timeout'];
        case 'ab_split': {
            const variants = Array.isArray(node.variants) ? node.variants.filter(isRecord) : [];
            const keys = variants.map((v) => (typeof v.key === 'string' ? v.key : '')).filter((key) => key.length > 0);
            return keys.length > 0 ? keys : ['control', 'variant_b'];
        }
        case 'end':
            return [];
        case 'partner_sync':
            return ['next'];
        default:
            return ['next'];
    }
}

export interface InsertNodeEdgesResult {
    edges: Array<Record<string, unknown>>;
    /** Source node id actually wired from, or null when nothing was wired. */
    sourceId: string | null;
    /** Output label chosen on the source node, or null when nothing was wired. */
    chosenLabel: string | null;
    /** Existing target displaced from the chosen output (now behind the new node), if any. */
    replacedTarget: string | null;
}

/**
 * Inserts `newNode` after exactly one chosen output of the source node.
 *
 * Existing targets are never clobbered: when the chosen output already
 * points at a node, the new node takes that edge and every required output
 * of the new node is pointed back at the displaced target, so downstream
 * nodes stay reachable and sibling branch/variant paths keep their targets.
 * Unwired outputs are preferred when no label is chosen. Trigger-typed and
 * end sources are never wired (no synthetic trigger edges).
 */
export function insertNodeEdges(
    rawEdges: unknown,
    sourceNode: Record<string, unknown> | null,
    newNode: Record<string, unknown>,
    chosenLabel?: string | null,
): InsertNodeEdgesResult {
    const edges = asInputEdges(rawEdges);
    const sourceId = sourceNode ? str(sourceNode.id) : undefined;
    const sourceType = sourceNode ? str(sourceNode.type) : undefined;
    const newId = str(newNode.id);
    if (!sourceId || !newId || sourceType === 'trigger' || sourceType === 'end') {
        return { edges, sourceId: null, chosenLabel: null, replacedTarget: null };
    }
    const labels = requiredEdgeLabels(sourceNode as Record<string, unknown>);
    if (labels.length === 0) {
        return { edges, sourceId: null, chosenLabel: null, replacedTarget: null };
    }
    const explicit = chosenLabel && labels.includes(chosenLabel) ? chosenLabel : null;
    const chosen =
        explicit ??
        labels.find((label) => !edges.some((edge) => str(edge.from) === sourceId && str(edge.label) === label)) ??
        labels[0];
    const existingIndex = edges.findIndex((edge) => str(edge.from) === sourceId && str(edge.label) === chosen);
    const replacedTarget = existingIndex >= 0 ? (str(edges[existingIndex].to) ?? null) : null;
    const nextEdges = edges.filter((_, index) => index !== existingIndex);
    nextEdges.push({ from: sourceId, to: newId, label: chosen });
    if (replacedTarget) {
        for (const label of requiredEdgeLabels(newNode)) {
            nextEdges.push({ from: newId, to: replacedTarget, label });
        }
    }
    return { edges: nextEdges, sourceId, chosenLabel: chosen, replacedTarget };
}

export function nodeSummary(raw: Record<string, unknown>): string {
    const type = str(raw.type) ?? 'unknown';
    switch (type) {
        case 'wait_duration': {
            const base = `Delay ${str(raw.duration) ?? '—'}`;
            const quiet = isRecord(raw.quiet_hours) ? raw.quiet_hours : null;
            return quiet && str(quiet.start) && str(quiet.end)
                ? `${base} · quiet ${str(quiet.start)}–${str(quiet.end)}`
                : base;
        }
        case 'wait_until_event':
            return `${str(raw.event) ?? 'event'} · timeout ${str(raw.timeout) ?? '—'}`;
        case 'condition': {
            const rule = raw.rule;
            if (!isRecord(rule)) return 'Condition rule';
            const describeLeaf = (leaf: unknown): string | null => {
                if (!isRecord(leaf) || leaf.type !== 'attribute') return null;
                const attr = str(leaf.attribute);
                if (!attr) return null;
                const op = str(leaf.op) ?? 'eq';
                const value = Array.isArray(leaf.value)
                    ? leaf.value
                          .map((v) => (typeof v === 'string' || typeof v === 'number' ? String(v) : JSON.stringify(v)))
                          .join(', ')
                    : typeof leaf.value === 'string' ||
                        typeof leaf.value === 'number' ||
                        typeof leaf.value === 'boolean'
                      ? String(leaf.value)
                      : '';
                const opText =
                    op === 'eq'
                        ? '=='
                        : op === 'neq'
                          ? '!='
                          : op === 'gte'
                            ? '>='
                            : op === 'lte'
                              ? '<='
                              : op === 'gt'
                                ? '>'
                                : op === 'lt'
                                  ? '<'
                                  : op;
                return value ? `${attr} ${opText} ${value}` : `${attr} ${opText}`;
            };
            const direct = describeLeaf(rule);
            if (direct) return direct;
            const children = Array.isArray(rule.children) ? rule.children : [];
            if (children.length === 1) {
                const only = describeLeaf(children[0]);
                if (only) return only;
            }
            return 'Condition rule';
        }
        case 'ab_split': {
            const variants = Array.isArray(raw.variants) ? raw.variants.filter(isRecord) : [];
            return variants.length > 0
                ? variants
                      .map(
                          (variant) =>
                              `${str(variant.key) ?? '?'} ${typeof variant.weight === 'number' ? variant.weight : '?'}%`,
                      )
                      .join(' / ')
                : 'A/B split';
        }
        case 'trigger': {
            // The canvas title already carries the event name; keep the
            // subtitle about the trigger kind/policy so it never repeats it.
            const kind = str(raw.trigger_type) ?? str(raw.triggerType);
            const capRaw = isRecord(raw.frequency_cap) ? raw.frequency_cap : null;
            const capWindow = capRaw ? str(capRaw.window) : undefined;
            const capMax = capRaw && typeof capRaw.max === 'number' ? String(capRaw.max) : '1';
            const parts = [kind, capWindow ? `max ${capMax} per ${capWindow}` : undefined].filter(
                (part): part is string => Boolean(part),
            );
            return parts.length > 0 ? parts.join(' · ') : (str(raw.event) ?? 'Trigger');
        }
        case 'send_email':
        case 'send_sms':
        case 'send_push':
        case 'send_in_app':
            return str(raw.template_id) ? `Template ${str(raw.template_id)}` : 'No template assigned';
        case 'webhook':
            return `Destination ${str(raw.destination_id) ?? '—'}`;
        case 'partner_sync':
            return `${str(raw.op) === 'remove' ? 'Remove from' : 'Add to'} audience ${str(raw.flow_id) ?? '—'}`;
        case 'update_attribute': {
            const attrs = isRecord(raw.attributes) ? Object.keys(raw.attributes) : [];
            return attrs.length > 0 ? `Set ${attrs.join(', ')}` : 'Update attributes';
        }
        case 'goal':
            return `Goal ${str(raw.goal) ?? '—'}`;
        case 'end':
            return `Outcome ${str(raw.outcome) ?? 'completed'}`;
        default:
            return type;
    }
}

export function nodeTypeLabel(type: string): string {
    const labels: Record<string, string> = {
        trigger: 'Trigger',
        wait_duration: 'Wait',
        wait_until_event: 'Wait for event',
        condition: 'Branch',
        ab_split: 'A/B split',
        send_email: 'Action · Email',
        send_sms: 'Action · SMS',
        send_push: 'Action · Push',
        send_in_app: 'Action · In-App',
        webhook: 'Webhook',
        partner_sync: 'Audience sync',
        update_attribute: 'Update attribute',
        goal: 'Goal',
        end: 'Exit',
    };
    return labels[type] ?? type;
}
