import { describe, expect, it } from 'vitest';

import { buildRule, newAttribute, newConsent, newEvent, newGroup, parseRule, removeNode } from './model';
import type { GroupDraft } from './model';
import {
    appendToSection,
    canAddChildAtDepth,
    detectSections,
    materializeSections,
    nodeDepth,
    normalizeSections,
    partitionChildren,
    setSectionCombinator,
    setTopCombinator,
    subtreeMaxDepth,
} from './sections';

function flatAnd(): GroupDraft {
    return newGroup({
        combinator: 'and',
        children: [
            newAttribute({ attribute: 'plan', op: 'eq', value: 'pro' }),
            newAttribute({ attribute: 'country', op: 'eq', value: 'TR' }),
            newEvent({ event: 'order_completed', op: 'gte', count: '2', windowAmount: '7', windowUnit: 'days' }),
            newEvent({ event: 'page_viewed', op: 'gte', count: '1', windowAmount: '7', windowUnit: 'days' }),
        ],
    });
}

function ruleOf(root: GroupDraft): Record<string, unknown> {
    const result = buildRule(root);
    if (!result.ok) {
        throw new Error(`expected valid rule, got ${JSON.stringify(result.issues)}`);
    }
    return result.rule;
}

/** Minimal Rule IR evaluator over a fixed synthetic profile/event context. */
function evalRule(rule: unknown, ctx: { attrs: Record<string, unknown>; events: Record<string, number> }): boolean {
    const node = rule as Record<string, unknown>;
    switch (node.type) {
        case 'and':
            return (node.children as unknown[]).every((child) => evalRule(child, ctx));
        case 'or':
            return (node.children as unknown[]).some((child) => evalRule(child, ctx));
        case 'not':
            return !evalRule(node.child, ctx);
        case 'attribute': {
            const actual = ctx.attrs[node.attribute as string];
            switch (node.op) {
                case 'eq':
                    return actual === node.value;
                case 'neq':
                    return actual !== node.value;
                case 'in':
                    return (node.value as unknown[]).includes(actual);
                case 'exists':
                    return (actual !== undefined) === node.value;
                case 'gte':
                    return typeof actual === 'number' && actual >= (node.value as number);
                case 'lte':
                    return typeof actual === 'number' && actual <= (node.value as number);
                case 'gt':
                    return typeof actual === 'number' && actual > (node.value as number);
                case 'lt':
                    return typeof actual === 'number' && actual < (node.value as number);
                case 'contains':
                    return typeof actual === 'string' && actual.includes(node.value as string);
                default:
                    throw new Error(`unsupported op ${String(node.op)}`);
            }
        }
        case 'event': {
            const count = ctx.events[node.event as string] ?? 0;
            return node.op === 'gte' ? count >= (node.count as number) : count <= (node.count as number);
        }
        case 'consent':
            return ctx.attrs[`consent:${String(node.channel)}:${String(node.purpose)}`] === node.status;
        default:
            throw new Error(`unsupported rule type ${String(node.type)}`);
    }
}

function contexts(): Array<{ attrs: Record<string, unknown>; events: Record<string, number> }> {
    const out: Array<{ attrs: Record<string, unknown>; events: Record<string, number> }> = [];
    for (const plan of ['pro', 'enterprise']) {
        for (const country of ['TR', 'US']) {
            for (const orders of [0, 2, 3]) {
                for (const views of [0, 1]) {
                    out.push({
                        attrs: { plan, country },
                        events: { order_completed: orders, page_viewed: views },
                    });
                }
            }
        }
    }
    return out;
}

describe('detectSections', () => {
    it('sees flat roots as sections sharing the root combinator', () => {
        const detected = detectSections(flatAnd());
        expect(detected?.top).toBe('and');
        expect(detected?.profileCombinator).toBe('and');
        expect(detected?.eventCombinator).toBe('and');
        expect(detected?.profileGroup).toBeNull();
        expect(detected?.eventGroup).toBeNull();
        expect(detected?.profileChildren).toHaveLength(2);
        expect(detected?.eventChildren).toHaveLength(2);
    });

    it('rejects negated, empty and mixed-group roots so they render unified', () => {
        expect(
            detectSections(newGroup({ negated: true, children: [newAttribute({ attribute: 'plan', value: 'pro' })] })),
        ).toBeNull();
        expect(detectSections(newGroup({ children: [] }))).toBeNull();
        const mixed = newGroup({
            children: [
                newGroup({
                    children: [newAttribute({ attribute: 'plan', value: 'pro' }), newEvent({ event: 'page_viewed' })],
                }),
            ],
        });
        expect(detectSections(mixed)).toBeNull();
    });

    it('reads independent combinators from a saved nested two-group root', () => {
        const root = newGroup({
            combinator: 'and',
            children: [
                newGroup({
                    combinator: 'or',
                    children: [newAttribute({ attribute: 'plan', value: 'pro' })],
                }),
                newGroup({
                    combinator: 'and',
                    children: [newEvent({ event: 'page_viewed' })],
                }),
            ],
        });
        const detected = detectSections(root);
        expect(detected?.profileCombinator).toBe('or');
        expect(detected?.eventCombinator).toBe('and');
        expect(detected?.top).toBe('and');
    });
});

describe('materializeSections round-trip', () => {
    it.each(['and', 'or'] as const)('preserves flat %s semantics when all combinators agree', (top) => {
        const root = { ...flatAnd(), combinator: top };
        const materialized = materializeSections(root, { top, profile: top, events: top });
        for (const ctx of contexts()) {
            expect(evalRule(ruleOf(materialized), ctx)).toBe(evalRule(ruleOf(root), ctx));
        }
        expect(ruleOf(materialized)).toEqual(ruleOf(root));
    });

    it('wraps only the diverging profile side in a nested OR group', () => {
        const root = flatAnd();
        const next = setSectionCombinator(root, 'profile', 'or');
        const rule = ruleOf(next) as { type: string; children: Array<Record<string, unknown>> };
        expect(rule.type).toBe('and');
        expect(rule.children).toHaveLength(3);
        expect(rule.children[0]).toMatchObject({ type: 'or' });
        for (const ctx of contexts()) {
            const expected =
                (ctx.attrs.plan === 'pro' || ctx.attrs.country === 'TR') &&
                ctx.events.order_completed >= 2 &&
                ctx.events.page_viewed >= 1;
            expect(evalRule(rule, ctx)).toBe(expected);
        }
        // Reopening the saved nested rule does not change its meaning.
        const reparsed = parseRule(rule);
        expect(reparsed).not.toBeNull();
        expect(ruleOf(reparsed as GroupDraft)).toEqual(rule);
    });

    it('wraps only the diverging event side and toggles the top independently', () => {
        const root = setSectionCombinator(flatAnd(), 'events', 'or');
        for (const ctx of contexts()) {
            const expected =
                ctx.attrs.plan === 'pro' &&
                ctx.attrs.country === 'TR' &&
                (ctx.events.order_completed >= 2 || ctx.events.page_viewed >= 1);
            expect(evalRule(ruleOf(root), ctx)).toBe(expected);
        }
        const topOr = setTopCombinator(root, 'or');
        const rule = topOr;
        expect(rule.combinator).toBe('or');
        const detected = detectSections(rule);
        // The profile side keeps its effective AND; only the connector flips.
        expect(detected?.profileCombinator).toBe('and');
        expect(detected?.eventCombinator).toBe('or');
        expect(rule.children[0]?.kind).toBe('group');
        for (const ctx of contexts()) {
            const expected =
                (ctx.attrs.plan === 'pro' && ctx.attrs.country === 'TR') ||
                ctx.events.order_completed >= 2 ||
                ctx.events.page_viewed >= 1;
            expect(evalRule(ruleOf(rule), ctx)).toBe(expected);
        }
    });

    it('leaves negated and complex roots untouched', () => {
        const negated = newGroup({
            negated: true,
            children: [newAttribute({ attribute: 'plan', value: 'pro' })],
        });
        expect(setSectionCombinator(negated, 'profile', 'or')).toBe(negated);
        const complex = newGroup({
            children: [
                newGroup({
                    children: [newAttribute({ attribute: 'plan', value: 'pro' }), newEvent({ event: 'page_viewed' })],
                }),
            ],
        });
        expect(setSectionCombinator(complex, 'events', 'or')).toBe(complex);
    });
});

describe('appendToSection and normalizeSections', () => {
    it('inserts profile additions before the event side of a flat root', () => {
        const root = flatAnd();
        const added = newConsent({ channel: 'email', purpose: 'marketing', status: 'granted' });
        const next = appendToSection(root, 'profile', added);
        expect(next.children.map((child) => child.kind)).toEqual([
            'attribute',
            'attribute',
            'consent',
            'event',
            'event',
        ]);
        expect(next.children[2]?.id).toBe(added.id);
    });

    it('appends inside the wrapped subgroup when the side is grouped', () => {
        const root = setSectionCombinator(flatAnd(), 'profile', 'or');
        const added = newAttribute({ attribute: 'city', op: 'eq', value: 'Berlin' });
        const next = appendToSection(root, 'profile', added);
        const detected = detectSections(next);
        expect(detected?.profileChildren).toHaveLength(3);
        expect(detected?.profileChildren[2]?.id).toBe(added.id);
        expect(detected?.profileCombinator).toBe('or');
        expect(ruleOf(next)).toBeDefined();
    });

    it('prunes a section group emptied by deletion instead of stranding an invalid group', () => {
        const root = setSectionCombinator(flatAnd(), 'events', 'or');
        const detected = detectSections(root);
        expect(detected?.eventGroup).not.toBeNull();
        let next = root;
        for (const child of detected?.eventChildren ?? []) {
            next = normalizeSections(removeNode(next, child.id));
        }
        const after = detectSections(next);
        expect(after?.eventChildren).toHaveLength(0);
        expect(after?.eventGroup).toBeNull();
        expect(after?.profileChildren).toHaveLength(2);
        expect(buildRule(next).ok).toBe(true);
    });

    it('renders roots with negated child groups unified and never drops the NOT', () => {
        const negatedGroup = newGroup({
            combinator: 'or',
            negated: true,
            children: [
                newAttribute({ attribute: 'plan', op: 'eq', value: 'pro' }),
                newAttribute({ attribute: 'country', op: 'eq', value: 'TR' }),
            ],
        });
        const root = newGroup({
            combinator: 'and',
            children: [negatedGroup, newEvent({ event: 'page_viewed', op: 'gte', count: '1' })],
        });
        expect(detectSections(root)).toBeNull();
        // Combinator edits leave the whole root untouched...
        expect(setSectionCombinator(root, 'profile', 'and')).toBe(root);
        expect(setTopCombinator(root, 'or')).toBe(root);
        expect(normalizeSections(root)).toBe(root);
        // ...and the serialized IR still carries the NOT wrapper.
        const rule = ruleOf(root) as { type: string; children: Array<Record<string, unknown>> };
        expect(rule.type).toBe('and');
        expect(rule.children[0]).toMatchObject({ type: 'not' });
        expect(rule.children[0]?.child).toMatchObject({ type: 'or' });
    });

    it('partitions leaves without reordering within each side', () => {
        const a = newAttribute({ attribute: 'plan', value: 'pro' });
        const e1 = newEvent({ event: 'page_viewed' });
        const b = newConsent({ channel: 'sms', purpose: 'marketing', status: 'granted' });
        const e2 = newEvent({ event: 'login' });
        const partitioned = partitionChildren([a, e1, b, e2]);
        expect(partitioned.profile.map((node) => node.id)).toEqual([a.id, b.id]);
        expect(partitioned.events.map((node) => node.id)).toEqual([e1.id, e2.id]);
    });
});

describe('depth accounting', () => {
    it('measures real recursive depth with the root at depth 1', () => {
        const leaf = newAttribute({ attribute: 'country', value: 'TR' });
        const inner = newGroup({ children: [leaf] });
        const middle = newGroup({ children: [inner] });
        const root = newGroup({ children: [middle] });
        expect(nodeDepth(root, root.id)).toBe(1);
        expect(nodeDepth(root, middle.id)).toBe(2);
        expect(nodeDepth(root, inner.id)).toBe(3);
        expect(nodeDepth(root, leaf.id)).toBe(4);
        expect(nodeDepth(root, 'missing')).toBeNull();
        expect(subtreeMaxDepth(root)).toBe(4);
        expect(subtreeMaxDepth(leaf, 5)).toBe(5);
    });

    it('guards adding leaves and groups at the maximum depth', () => {
        // Leaf under a depth-7 group lands at depth 8: allowed. Under depth 8: not.
        expect(canAddChildAtDepth(7, 'leaf')).toBe(true);
        expect(canAddChildAtDepth(8, 'leaf')).toBe(false);
        // A new group needs one level for itself plus one for its conditions
        // (and any implicit section wrapper counts against the same budget).
        expect(canAddChildAtDepth(6, 'group')).toBe(true);
        expect(canAddChildAtDepth(7, 'group')).toBe(false);
        expect(canAddChildAtDepth(1, 'group')).toBe(true);
    });
});
