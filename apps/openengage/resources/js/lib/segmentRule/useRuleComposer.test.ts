import { describe, expect, it } from 'vitest';

import { parseJsonRule } from './useRuleComposer';

describe('parseJsonRule', () => {
    it('reports JSON syntax errors', () => {
        const result = parseJsonRule('{ bad');
        expect(result.ok).toBe(false);
        if (!result.ok) {
            expect(result.error.startsWith('Invalid JSON:')).toBe(true);
        }
    });

    it('requires a JSON object', () => {
        for (const text of ['null', '[]', '"rule"', '42']) {
            const result = parseJsonRule(text);
            expect(result.ok).toBe(false);
            if (!result.ok) {
                expect(result.error).toBe('Rule must be a JSON object.');
            }
        }
    });

    it('returns the draft for builder-supported rules', () => {
        const result = parseJsonRule(
            JSON.stringify({ type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' }),
        );
        expect(result.ok).toBe(true);
        if (result.ok) {
            expect(result.draft?.children).toHaveLength(1);
            expect(result.raw).toEqual({ type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' });
        }
    });

    it('keeps valid JSON that the visual builder does not model', () => {
        const exotic = { type: 'attribute', attribute: 'tags', op: 'eq', value: ['a', 'b'] };
        const result = parseJsonRule(JSON.stringify(exotic));
        expect(result.ok).toBe(true);
        if (result.ok) {
            expect(result.draft).toBeNull();
            expect(result.raw).toEqual(exotic);
        }
    });
});
