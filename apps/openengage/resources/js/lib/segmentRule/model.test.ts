import { describe, expect, it } from 'vitest';

import {
    addChild,
    buildRule,
    newConsent,
    defaultRuleDraft,
    describeRule,
    draftStats,
    mapDraftNode,
    newAttribute,
    newEvent,
    newEventFilter,
    newGroup,
    parseRule,
    removeNode,
    serializeDraft,
    summarizeDraft,
    validateDraft,
} from './model';
import type { GroupDraft, DraftNode } from './model';

const GOLDEN_RULE = {
    type: 'and',
    children: [
        { type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' },
        { type: 'event', event: 'cart_item_added', window: 'P7D', op: 'gte', count: 2 },
        {
            type: 'not',
            child: { type: 'event', event: 'order_completed', window: 'P30D', op: 'gte', count: 1 },
        },
    ],
};

function ruleOf(root: GroupDraft): unknown {
    const result = buildRule(root);
    if (!result.ok) {
        throw new Error(`expected a valid rule, got issues: ${JSON.stringify(result.issues)}`);
    }
    return result.rule;
}

function issuesOf(root: GroupDraft): string[] {
    return validateDraft(root).map((issue) => `${issue.field}:${issue.message}`);
}

describe('parseRule', () => {
    it('parses the golden-path rule and rebuilds the exact JSON', () => {
        const draft = parseRule(GOLDEN_RULE);
        expect(draft).not.toBeNull();
        expect(ruleOf(draft as GroupDraft)).toEqual(GOLDEN_RULE);
    });

    it('wraps a single root predicate into an AND group', () => {
        const draft = parseRule({ type: 'attribute', attribute: 'plan', op: 'eq', value: 'pro' });
        expect(draft?.combinator).toBe('and');
        expect(draft?.children).toHaveLength(1);
        expect(ruleOf(draft as GroupDraft)).toEqual({
            type: 'and',
            children: [{ type: 'attribute', attribute: 'plan', op: 'eq', value: 'pro' }],
        });
    });

    it('normalises nested double negation away', () => {
        const draft = parseRule({
            type: 'not',
            child: {
                type: 'not',
                child: { type: 'attribute', attribute: 'email_verified', op: 'exists', value: true },
            },
        });
        const child = draft?.children[0];
        expect(child?.kind).toBe('attribute');
        expect(child?.negated).toBe(false);
        expect(ruleOf(draft as GroupDraft)).toEqual({
            type: 'and',
            children: [{ type: 'attribute', attribute: 'email_verified', op: 'exists', value: true }],
        });
    });

    it('keeps typed value kinds for eq, in, comparisons and null', () => {
        const draft = parseRule({
            type: 'and',
            children: [
                { type: 'attribute', attribute: 'age', op: 'gte', value: 18 },
                { type: 'attribute', attribute: 'plan', op: 'in', value: ['pro', 'enterprise'] },
                { type: 'attribute', attribute: 'tier', op: 'in', value: [1, 2] },
                { type: 'attribute', attribute: 'active', op: 'eq', value: false },
                { type: 'attribute', attribute: 'deleted_at', op: 'eq', value: null },
            ],
        });
        expect(draft).not.toBeNull();
        const children = (draft as GroupDraft).children;
        expect(children.map((node) => (node.kind === 'attribute' ? node.valueType : null))).toEqual([
            'number',
            'string',
            'number',
            'boolean',
            'null',
        ]);
        expect(ruleOf(draft as GroupDraft)).toEqual({
            type: 'and',
            children: [
                { type: 'attribute', attribute: 'age', op: 'gte', value: 18 },
                { type: 'attribute', attribute: 'plan', op: 'in', value: ['pro', 'enterprise'] },
                { type: 'attribute', attribute: 'tier', op: 'in', value: [1, 2] },
                { type: 'attribute', attribute: 'active', op: 'eq', value: false },
                { type: 'attribute', attribute: 'deleted_at', op: 'eq', value: null },
            ],
        });
    });

    it('normalises windows to the largest exact unit and back', () => {
        const expected: Array<[string, string, string, string]> = [
            ['P7D', '7', 'days', 'P7D'],
            ['PT2H', '2', 'hours', 'PT2H'],
            ['PT30M', '30', 'minutes', 'PT30M'],
            ['PT90S', '90', 'seconds', 'PT90S'],
            ['P1DT2H', '26', 'hours', 'PT26H'],
            ['P1DT30M', '1470', 'minutes', 'PT1470M'],
        ];
        for (const [window, amount, unit, canonical] of expected) {
            const draft = parseRule({
                type: 'event',
                event: 'page_viewed',
                window,
                op: 'gte',
                count: 1,
            });
            const node = draft?.children[0];
            expect(node?.kind).toBe('event');
            if (node?.kind === 'event') {
                expect([node.windowAmount, node.windowUnit]).toEqual([amount, unit]);
            }
            expect(ruleOf(draft as GroupDraft)).toEqual({
                type: 'and',
                children: [{ type: 'event', event: 'page_viewed', window: canonical, op: 'gte', count: 1 }],
            });
        }
    });

    it('returns null for unsupported or malformed shapes', () => {
        expect(parseRule(null)).toBeNull();
        expect(parseRule('rule')).toBeNull();
        expect(parseRule({ type: 'mystery' })).toBeNull();
        expect(parseRule({ type: 'attribute', attribute: 'country', op: 'bogus', value: 'TR' })).toBeNull();
        expect(parseRule({ type: 'attribute', attribute: 'country', op: 'eq', value: ['TR'] })).toBeNull();
        expect(parseRule({ type: 'attribute', attribute: 'plan', op: 'in', value: [1, 'pro'] })).toBeNull();
        expect(parseRule({ type: 'event', event: 'page_viewed', window: 'bogus', op: 'gte', count: 1 })).toBeNull();
        expect(parseRule({ type: 'and', children: [] })).not.toBeNull();
    });
});

describe('validateDraft', () => {
    it('flags the empty starter draft', () => {
        const issues = issuesOf(defaultRuleDraft());
        expect(issues).toContain('attribute:Attribute is required.');
        expect(issues).toContain('value:A value is required.');
    });

    it('accepts a well-formed attribute predicate', () => {
        expect(
            validateDraft(
                newGroup({
                    children: [newAttribute({ attribute: 'country', op: 'eq', value: 'TR' })],
                }),
            ),
        ).toEqual([]);
    });

    it('validates attribute names against the Rule IR path grammar', () => {
        expect(issuesOf(newGroup({ children: [newAttribute({ attribute: '1bad', value: 'x' })] }))).toContain(
            'attribute:Use letters, digits, and underscores; up to 4 dot-separated segments.',
        );
        expect(issuesOf(newGroup({ children: [newAttribute({ attribute: 'a.b.c.d.e', value: 'x' })] }))).toContain(
            'attribute:Use letters, digits, and underscores; up to 4 dot-separated segments.',
        );
        expect(
            validateDraft(newGroup({ children: [newAttribute({ attribute: 'address.city', value: 'x' })] })),
        ).toEqual([]);
    });

    it('validates typed values per operator', () => {
        const issues = (node: DraftNode) => issuesOf(newGroup({ children: [node] }));
        expect(issues(newAttribute({ op: 'eq', valueType: 'number', value: 'abc' }))).toContain(
            'value:Enter a number.',
        );
        expect(issues(newAttribute({ op: 'in', valueType: 'string', value: ' , ' }))).toContain(
            'value:Enter at least one value.',
        );
        expect(issues(newAttribute({ op: 'in', valueType: 'boolean', value: 'true, maybe' }))).toContain(
            'value:Each value must be true or false.',
        );
        expect(issues(newAttribute({ op: 'gt', valueType: 'number', value: '' }))).toContain(
            'value:A value is required.',
        );
        expect(
            issues(newAttribute({ attribute: 'loyalty_tier', op: 'exists', valueType: 'boolean', value: 'true' })),
        ).toEqual([]);
        expect(issues(newAttribute({ attribute: 'deleted_at', op: 'eq', valueType: 'null', value: '' }))).toEqual([]);
        expect(
            issues(newAttribute({ op: 'eq', valueType: 'string', value: 'x'.repeat(1025), attribute: 'bio' })),
        ).toContain('value:Keep values to 1024 characters or fewer.');
    });

    it('validates event fields and the allowed limits', () => {
        const issues = (node: DraftNode) => issuesOf(newGroup({ children: [node] }));
        expect(issues(newEvent({ event: '' }))).toContain('event:Event name is required.');
        expect(issues(newEvent({ event: 'Bad-Name' }))).toContain(
            'event:Use lowercase letters, digits, and underscores; start with a letter.',
        );
        expect(issues(newEvent({ event: 'page_viewed', count: '-1' }))).toContain(
            'count:Enter a whole number from 0 to 1,000,000.',
        );
        expect(issues(newEvent({ event: 'page_viewed', count: '1.5' }))).toContain(
            'count:Enter a whole number from 0 to 1,000,000.',
        );
        expect(issues(newEvent({ event: 'page_viewed', windowAmount: '0' }))).toContain(
            'window:Window must be between 1 second and 90 days.',
        );
        expect(issues(newEvent({ event: 'page_viewed', windowAmount: '91', windowUnit: 'days' }))).toContain(
            'window:Window must be between 1 second and 90 days.',
        );
        expect(issues(newEvent({ event: 'page_viewed', windowAmount: '2161', windowUnit: 'hours' }))).toContain(
            'window:Window must be between 1 second and 90 days.',
        );
        expect(issues(newEvent({ event: 'page_viewed', windowAmount: '90', windowUnit: 'days' }))).toEqual([]);
        for (const op of ['gte', 'lte'] as const) {
            expect(issues(newEvent({ event: 'page_viewed', op, count: '0', windowAmount: '1', windowUnit: 'seconds' }))).toEqual([]);
        }
        // Native exact zero ("has not done") is valid and distinct from a missing property.
        expect(
            issues(
                newEvent({ event: 'page_viewed', op: 'eq', count: '0', windowAmount: '1', windowUnit: 'seconds' }),
            ),
        ).toEqual([]);
    });

    it('requires groups to have children', () => {
        expect(issuesOf(newGroup({ children: [] }))).toContain('children:Add at least one condition.');
    });

    it('enforces nesting depth, children count and node budgets', () => {
        let deep: GroupDraft = newGroup({ children: [newAttribute({ attribute: 'country', value: 'TR' })] });
        for (let i = 0; i < 8; i += 1) {
            deep = newGroup({ children: [deep] });
        }
        // root + 8 nested groups => the innermost attribute sits at depth 10
        expect(issuesOf(deep).some((issue) => issue.includes('Maximum nesting depth is 8.'))).toBe(true);

        const tooWide = newGroup({
            children: Array.from({ length: 21 }, (_, i) => newAttribute({ attribute: 'country', value: `v${i}` })),
        });
        expect(issuesOf(tooWide)).toContain('children:A group can hold at most 20 conditions.');

        const branches = Array.from({ length: 5 }, (_, g) =>
            newGroup({
                children: Array.from({ length: 20 }, (_, i) =>
                    newAttribute({ attribute: `attr_${g}_${i}`, value: 'x' }),
                ),
            }),
        );
        const tooMany = issuesOf(newGroup({ children: branches }));
        expect(tooMany.some((issue) => issue.includes('maximum of 100 nodes'))).toBe(true);
        expect(tooMany.some((issue) => issue.includes('maximum of 50 attribute predicates'))).toBe(true);
    });

    it('caps event predicates at 20', () => {
        const groupA = Array.from({ length: 20 }, (_, i) =>
            newEvent({ event: `event_${i}`, windowAmount: '7', windowUnit: 'days' }),
        );
        const root = newGroup({
            children: [...groupA, newGroup({ children: [newEvent({ event: 'one_more' })] })],
        });
        expect(issuesOf(root).some((issue) => issue.includes('maximum of 20 event predicates'))).toBe(true);
    });
});

describe('buildRule', () => {
    it('reports issues instead of a rule when invalid', () => {
        const result = buildRule(newGroup({ children: [] }));
        expect(result.ok).toBe(false);
        if (!result.ok) {
            expect(result.issues[0]?.message).toBe('Add at least one condition.');
        }
    });

    it('serialises NOT wrappers and groups', () => {
        const rule = ruleOf(
            newGroup({
                combinator: 'or',
                children: [
                    newAttribute({ attribute: 'plan', op: 'eq', value: 'pro', negated: true }),
                    newGroup({
                        combinator: 'and',
                        negated: true,
                        children: [
                            newAttribute({ attribute: 'country', op: 'in', value: 'TR, US' }),
                            newEvent({ event: 'page_viewed', count: '2', windowAmount: '7', windowUnit: 'days' }),
                        ],
                    }),
                ],
            }),
        );
        expect(rule).toEqual({
            type: 'or',
            children: [
                {
                    type: 'not',
                    child: { type: 'attribute', attribute: 'plan', op: 'eq', value: 'pro' },
                },
                {
                    type: 'not',
                    child: {
                        type: 'and',
                        children: [
                            { type: 'attribute', attribute: 'country', op: 'in', value: ['TR', 'US'] },
                            {
                                type: 'event',
                                event: 'page_viewed',
                                window: 'P7D',
                                op: 'gte',
                                count: 2,
                            },
                        ],
                    },
                },
            ],
        });
    });

    it('serialises boolean, number, null and event-at-most values', () => {
        const rule = ruleOf(
            newGroup({
                children: [
                    newAttribute({ attribute: 'score', op: 'gt', valueType: 'number', value: '10' }),
                    newAttribute({ attribute: 'active', op: 'eq', valueType: 'boolean', value: 'false' }),
                    newAttribute({ attribute: 'deleted_at', op: 'eq', valueType: 'null', value: '' }),
                    newAttribute({ attribute: 'email', op: 'contains', valueType: 'string', value: '@' }),
                    newEvent({
                        event: 'login',
                        op: 'lte',
                        count: '3',
                        windowAmount: '30',
                        windowUnit: 'minutes',
                    }),
                ],
            }),
        );
        expect(rule).toEqual({
            type: 'and',
            children: [
                { type: 'attribute', attribute: 'score', op: 'gt', value: 10 },
                { type: 'attribute', attribute: 'active', op: 'eq', value: false },
                { type: 'attribute', attribute: 'deleted_at', op: 'eq', value: null },
                { type: 'attribute', attribute: 'email', op: 'contains', value: '@' },
                { type: 'event', event: 'login', window: 'PT30M', op: 'lte', count: 3 },
            ],
        });
    });
});

describe('describeRule', () => {
    it('renders the golden-path rule as a readable sentence', () => {
        expect(describeRule(GOLDEN_RULE)).toBe(
            'country is "TR" AND cart_item_added at least 2 times in the last 7 days AND NOT (order_completed at least 1 time in the last 30 days)',
        );
    });

    it('uses plain operators and human window units', () => {
        const rule = {
            type: 'or',
            children: [
                { type: 'attribute', attribute: 'plan', op: 'in', value: ['pro', 'enterprise'] },
                { type: 'attribute', attribute: 'utm_source', op: 'contains', value: 'newsletter' },
                { type: 'attribute', attribute: 'loyalty_tier', op: 'exists', value: true },
                { type: 'attribute', attribute: 'deleted_at', op: 'exists', value: false },
                { type: 'attribute', attribute: 'age', op: 'gt', value: 30 },
                { type: 'attribute', attribute: 'active', op: 'neq', value: true },
                {
                    type: 'event',
                    event: 'signup',
                    window: 'PT2H',
                    op: 'lte',
                    count: 1,
                },
            ],
        };
        expect(describeRule(rule)).toBe(
            'plan is one of "pro", "enterprise" OR utm_source contains "newsletter" OR loyalty_tier exists OR deleted_at does not exist OR age > 30 OR active is not true OR signup at most 1 time in the last 2 hours',
        );
    });

    it('parenthesises nested groups', () => {
        const rule = {
            type: 'and',
            children: [
                { type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' },
                {
                    type: 'or',
                    children: [
                        { type: 'attribute', attribute: 'plan', op: 'eq', value: 'pro' },
                        { type: 'attribute', attribute: 'plan', op: 'eq', value: 'enterprise' },
                    ],
                },
            ],
        };
        expect(describeRule(rule)).toBe('country is "TR" AND (plan is "pro" OR plan is "enterprise")');
    });

    it('falls back gracefully for draft values and unknown rules', () => {
        expect(summarizeDraft(defaultRuleDraft())).toBe('(attribute) is …');
        expect(describeRule({ type: 'mystery' })).toBe('{"type":"mystery"}');
    });
});

describe('draft tree helpers', () => {
    it('adds a child to a nested group without mutating the original', () => {
        const nested = newGroup({ combinator: 'or', children: [] });
        const root = newGroup({ children: [newAttribute({ attribute: 'country', value: 'TR' }), nested] });
        const added = addChild(root, nested.id, newEvent({ event: 'page_viewed' }));
        expect(root.children).toHaveLength(2);
        const target = added.children.find((node) => node.id === nested.id);
        expect(target?.kind).toBe('group');
        if (target?.kind === 'group') {
            expect(target.children).toHaveLength(1);
            expect(target.children[0]?.kind).toBe('event');
        }
    });

    it('removes nested nodes and ignores unknown or root ids', () => {
        const child = newAttribute({ attribute: 'plan', value: 'pro' });
        const root = newGroup({ children: [newGroup({ children: [child] })] });
        const removed = removeNode(root, child.id);
        expect(removed.children).toHaveLength(1);
        const nested = removed.children[0];
        expect(nested?.kind === 'group' && nested.children.length).toBe(0);
        expect(removeNode(root, 'missing')).toEqual(root);
        expect(removeNode(root, root.id)).toEqual(root);
    });

    it('maps a node by id', () => {
        const first = newAttribute({ attribute: 'country', value: 'TR' });
        const second = newAttribute({ attribute: 'plan', value: 'pro' });
        const root = newGroup({ children: [first, second] });
        const next = mapDraftNode(root, second.id, (node) =>
            node.kind === 'attribute' ? { ...node, value: 'enterprise' } : node,
        );
        const updated = next.children[1];
        expect(updated?.kind === 'attribute' && updated.value).toBe('enterprise');
        expect(first.value).toBe('TR');
    });

    it('counts nodes, attribute predicates and event predicates', () => {
        const root = newGroup({
            children: [
                newAttribute({ attribute: 'country', value: 'TR' }),
                newEvent({ event: 'page_viewed' }),
                newGroup({ children: [newEvent({ event: 'login' })] }),
            ],
        });
        expect(draftStats(root)).toEqual({ nodes: 5, attributes: 1, events: 2 });
    });

    it('serialises even an incomplete draft for the JSON editor view', () => {
        const draft = newGroup({
            combinator: 'or',
            children: [newAttribute({ attribute: 'country', op: 'in', value: 'TR, US' })],
        });
        expect(serializeDraft(draft)).toEqual({
            type: 'or',
            children: [{ type: 'attribute', attribute: 'country', op: 'in', value: ['TR', 'US'] }],
        });
    });
});

describe('exact event counts and consent predicates', () => {
    it('serialises a positive exact count as a native eq leaf', () => {
        const rule = ruleOf(
            newGroup({
                children: [
                    newAttribute({ attribute: 'country', op: 'eq', value: 'TR' }),
                    newEvent({ event: 'order_completed', op: 'eq', count: '3', windowAmount: '7', windowUnit: 'days' }),
                ],
            }),
        );
        expect(rule).toEqual({
            type: 'and',
            children: [
                { type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' },
                { type: 'event', event: 'order_completed', window: 'P7D', op: 'eq', count: 3 },
            ],
        });
    });

    it('keeps exact counts as native leaves inside OR groups and parses them back', () => {
        const root = newGroup({
            combinator: 'or',
            children: [
                newEvent({ event: 'page_viewed', op: 'eq', count: '2', windowAmount: '1', windowUnit: 'days' }),
                newAttribute({ attribute: 'plan', op: 'eq', value: 'pro' }),
            ],
        });
        const rule = ruleOf(root) as { type: string; children: unknown[] };
        expect(rule.type).toBe('or');
        expect(rule.children[0]).toEqual({
            type: 'event',
            event: 'page_viewed',
            window: 'P1D',
            op: 'eq',
            count: 2,
        });
        const parsed = parseRule(rule);
        const first = parsed?.children[0];
        expect(first?.kind).toBe('event');
        if (first?.kind === 'event') {
            expect([first.op, first.count, first.windowAmount, first.windowUnit]).toEqual(['eq', '2', '1', 'days']);
        }
        expect(ruleOf(parsed as GroupDraft)).toEqual(rule);
    });

    it('parses a legacy paired gte/lte exact group into a native eq leaf', () => {
        const legacy = {
            type: 'and',
            children: [
                { type: 'event', event: 'order_completed', window: 'P7D', op: 'gte', count: 3 },
                { type: 'event', event: 'order_completed', window: 'P7D', op: 'lte', count: 3 },
            ],
        };
        const draft = parseRule(legacy);
        const first = draft?.children[0];
        expect(first?.kind).toBe('event');
        if (first?.kind === 'event') {
            expect([first.op, first.count]).toEqual(['eq', '3']);
        }
        expect(ruleOf(draft as GroupDraft)).toEqual({
            type: 'and',
            children: [{ type: 'event', event: 'order_completed', window: 'P7D', op: 'eq', count: 3 }],
        });
    });

    it('keeps native exact zero valid and rejects negative or over-budget counts', () => {
        const zero = newGroup({ children: [newEvent({ event: 'page_viewed', op: 'eq', count: '0' })] });
        expect(validateDraft(zero)).toEqual([]);
        expect(ruleOf(zero)).toEqual({
            type: 'and',
            children: [{ type: 'event', event: 'page_viewed', window: 'P7D', op: 'eq', count: 0 }],
        });
        const reparsed = parseRule(ruleOf(zero));
        expect(ruleOf(reparsed as GroupDraft)).toEqual(ruleOf(zero));
        expect(issuesOf(newGroup({ children: [newEvent({ event: 'page_viewed', op: 'eq', count: '1000001' })] }))).toContain(
            'count:Enter a whole number from 0 to 1,000,000.',
        );
        const events = Array.from({ length: 21 }, (_, i) =>
            newEvent({ event: `event_${i}`, op: 'eq', count: '0', windowAmount: '7', windowUnit: 'days' }),
        );
        expect(issuesOf(newGroup({ children: events })).some((issue) => issue.includes('maximum of 20 event predicates'))).toBe(
            true,
        );
    });

    it('serialises and validates typed consent predicates without reading attributes', () => {
        const rule = ruleOf(
            newGroup({
                children: [
                    newConsent({ channel: 'email', purpose: 'marketing', status: 'granted' }),
                    newConsent({ channel: 'sms', purpose: 'marketing', status: 'revoked', negated: true }),
                ],
            }),
        );
        expect(rule).toEqual({
            type: 'and',
            children: [
                { type: 'consent', channel: 'email', purpose: 'marketing', status: 'granted' },
                {
                    type: 'not',
                    child: { type: 'consent', channel: 'sms', purpose: 'marketing', status: 'revoked' },
                },
            ],
        });
        const parsed = parseRule(rule);
        expect(ruleOf(parsed as GroupDraft)).toEqual(rule);
        expect(issuesOf(newGroup({ children: [newConsent({ purpose: 'Bad Purpose' })] }))).toContain(
            'purpose:Use lowercase letters, digits and underscores; start with a letter.',
        );
        expect(describeRule(rule)).toBe(
            'email consent for "marketing" is granted AND NOT (sms consent for "marketing" is revoked)',
        );
    });
});

describe('event property filters', () => {
    const FILTERED = {
        type: 'event',
        event: 'order_completed',
        window: 'P14D',
        op: 'gte',
        count: 2,
        filters: [
            { property: 'currency', op: 'eq', value: 'USD' },
            { property: 'total', op: 'gte', value: 100 },
        ],
    };

    it('round-trips the plan example with typed filter values', () => {
        const draft = parseRule(FILTERED);
        const event = draft?.children[0];
        expect(event?.kind).toBe('event');
        if (event?.kind === 'event') {
            expect(event.filters.map((filter) => [filter.property, filter.op, filter.valueType, filter.value])).toEqual([
                ['currency', 'eq', 'string', 'USD'],
                ['total', 'gte', 'number', '100'],
            ]);
        }
        expect(ruleOf(draft as GroupDraft)).toEqual({ type: 'and', children: [FILTERED] });
        expect(describeRule(FILTERED)).toBe(
            'order_completed at least 2 times in the last 14 days where currency is "USD" and total ≥ 100',
        );
    });

    it('preserves typed eq/neq filter values (number and boolean)', () => {
        const draft = parseRule({
            type: 'event',
            event: 'page_viewed',
            window: 'P7D',
            op: 'eq',
            count: 0,
            filters: [
                { property: 'items', op: 'neq', value: 0 },
                { property: 'paid', op: 'eq', value: true },
                { property: 'coupon', op: 'exists', value: false },
            ],
        });
        expect(ruleOf(draft as GroupDraft)).toEqual({
            type: 'and',
            children: [
                {
                    type: 'event',
                    event: 'page_viewed',
                    window: 'P7D',
                    op: 'eq',
                    count: 0,
                    filters: [
                        { property: 'items', op: 'neq', value: 0 },
                        { property: 'paid', op: 'eq', value: true },
                        { property: 'coupon', op: 'exists', value: false },
                    ],
                },
            ],
        });
    });

    it('returns null (raw mode) for malformed filters instead of dropping them', () => {
        const base = { type: 'event', event: 'order_completed', window: 'P7D', op: 'gte', count: 1 };
        expect(parseRule({ ...base, filters: [] })).toBeNull();
        expect(
            parseRule({
                ...base,
                filters: Array.from({ length: 6 }, (_, i) => ({ property: `p${i}`, op: 'eq', value: 'x' })),
            }),
        ).toBeNull();
        expect(parseRule({ ...base, filters: [{ property: 'currency', op: 'eq', value: null }] })).toBeNull();
        expect(parseRule({ ...base, filters: [{ property: 'total', op: 'gte', value: '100' }] })).toBeNull();
        expect(parseRule({ ...base, filters: [{ property: 'coupon', op: 'exists', value: 'true' }] })).toBeNull();
        expect(
            parseRule({ ...base, filters: [{ property: 'currency', op: 'eq', value: 'USD', extra: 1 }] }),
        ).toBeNull();
        expect(parseRule({ ...base, filters: [{ property: 'a.b.c.d.e', op: 'eq', value: 'x' }] })).toBeNull();
    });

    it('validates draft filters per operator, including the 1024-byte string cap', () => {
        const issues = (filters: ReturnType<typeof newEventFilter>[]) =>
            issuesOf(newGroup({ children: [newEvent({ event: 'order_completed', filters })] }));
        expect(issues([newEventFilter({ property: '', op: 'eq', value: 'USD' })])).toContain(
            'filters:Filter 1: property is required.',
        );
        expect(issues([newEventFilter({ property: 'total', op: 'gte', valueType: 'string', value: '100' })])).toContain(
            'filters:Filter 1: use a number for this operator.',
        );
        expect(issues([newEventFilter({ property: 'total', op: 'gte', valueType: 'number', value: 'abc' })])).toContain(
            'filters:Filter 1: Enter a number.',
        );
        expect(issues([newEventFilter({ property: 'coupon', op: 'exists', valueType: 'boolean', value: 'yes' })])).toContain(
            'filters:Filter 1: Choose true or false.',
        );
        // 513 two-byte characters = 1026 UTF-8 bytes, over the cap despite fitting in chars.
        expect(
            issues([newEventFilter({ property: 'note', op: 'eq', valueType: 'string', value: 'é'.repeat(513) })]),
        ).toContain('filters:Filter 1: Keep values to 1024 characters or fewer.');
        expect(
            issues(
                Array.from({ length: 6 }, (_, i) => newEventFilter({ property: `p${i}`, op: 'eq', value: 'x' })),
            ),
        ).toContain('filters:At most 5 property filters per event.');
    });

    it('rejects windows beyond the supplied retention', () => {
        const root = newGroup({
            children: [newEvent({ event: 'order_completed', windowAmount: '14', windowUnit: 'days' })],
        });
        expect(validateDraft(root)).toEqual([]);
        expect(validateDraft(root, 7).map((issue) => `${issue.field}:${issue.message}`)).toContain(
            'window:Window must be between 1 second and 7 days (event retention).',
        );
    });

    it('omits the filters key when no filters are present', () => {
        const rule = ruleOf(newGroup({ children: [newEvent({ event: 'login' })] })) as {
            children: Array<Record<string, unknown>>;
        };
        expect(rule.children[0]).not.toHaveProperty('filters');
    });
});
