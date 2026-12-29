import { describe, expect, it } from 'vitest';

import {
    buildJourneyGraph,
    insertNodeEdges,
    nodeSummary,
    nodeTypeLabel,
    requiredEdgeLabels,
} from './journeyGraph';

describe('buildJourneyGraph', () => {
    it('returns an empty graph for missing or invalid nodes', () => {
        const graph = buildJourneyGraph(null, undefined, null);
        expect(graph.nodes).toEqual([]);
        expect(graph.edges).toEqual([]);
        expect(graph.width).toBeGreaterThan(0);
    });

    it('places a linear chain in increasing levels', () => {
        const graph = buildJourneyGraph(
            [
                { id: 'trigger', type: 'wait_duration', duration: 'PT1H' },
                { id: 'send', type: 'send_email', template_id: 'tpl_1' },
                { id: 'end', type: 'end', outcome: 'completed' },
            ],
            [
                { from: 'trigger', to: 'send', label: 'next' },
                { from: 'send', to: 'end', label: 'next' },
            ],
            'trigger',
        );
        const byId = Object.fromEntries(graph.nodes.map((node) => [node.id, node]));
        expect(byId.trigger.level).toBe(0);
        expect(byId.send.level).toBe(1);
        expect(byId.end.level).toBe(2);
        expect(byId.send.y).toBeGreaterThan(byId.trigger.y);
        expect(graph.edges).toHaveLength(2);
        expect(graph.edges[0].path).toMatch(/^M /);
    });

    it('groups branch targets at the same level side by side', () => {
        const graph = buildJourneyGraph(
            [
                { id: 'split', type: 'ab_split' },
                { id: 'control', type: 'send_email' },
                { id: 'variant', type: 'send_sms' },
            ],
            [
                { from: 'split', to: 'control', label: 'control' },
                { from: 'split', to: 'variant', label: 'variant_a' },
            ],
            'split',
        );
        const control = graph.nodes.find((node) => node.id === 'control')!;
        const variant = graph.nodes.find((node) => node.id === 'variant')!;
        expect(control.level).toBe(1);
        expect(variant.level).toBe(1);
        expect(control.y).toBe(variant.y);
        expect(control.x).not.toBe(variant.x);
    });

    it('orders true-branch children left of false-branch children regardless of source order', () => {
        const graph = buildJourneyGraph(
            [
                { id: 'branch', type: 'condition' },
                { id: 'false_child', type: 'send_email' },
                { id: 'true_child', type: 'send_email' },
                { id: 'exit', type: 'end' },
            ],
            [
                { from: 'branch', to: 'false_child', label: 'false' },
                { from: 'branch', to: 'true_child', label: 'true' },
                { from: 'false_child', to: 'exit', label: 'next' },
                { from: 'true_child', to: 'exit', label: 'next' },
            ],
            'branch',
        );
        const trueNode = graph.nodes.find((node) => node.id === 'true_child')!;
        const falseNode = graph.nodes.find((node) => node.id === 'false_child')!;
        const exit = graph.nodes.find((node) => node.id === 'exit')!;
        expect(trueNode.x).toBeLessThan(falseNode.x);
        expect(trueNode.level).toBe(falseNode.level);
        expect(exit.level).toBe(trueNode.level + 1);
        expect(exit.x).toBe(Math.round((trueNode.x + falseNode.x) / 2));
        // Merge edges land on the exit top-center and leave each branch bottom-center.
        const mergeEdges = graph.edges.filter((edge) => edge.to === 'exit');
        expect(mergeEdges).toHaveLength(2);
        for (const edge of mergeEdges) {
            expect(edge.x2).toBe(exit.x + 144);
            expect(edge.y2).toBe(exit.y);
        }
    });

    it('places unreachable nodes below the reachable flow instead of in the entry row', () => {
        const graph = buildJourneyGraph(
            [
                { id: 'start', type: 'wait_duration' },
                { id: 'done', type: 'end' },
                { id: 'orphan', type: 'send_email' },
                { id: 'orphan_end', type: 'end' },
            ],
            [
                { from: 'start', to: 'done', label: 'next' },
                { from: 'orphan', to: 'orphan_end', label: 'next' },
            ],
            'start',
        );
        const byId = Object.fromEntries(graph.nodes.map((node) => [node.id, node]));
        expect(byId.done.level).toBe(1);
        expect(byId.orphan.level).toBeGreaterThan(1);
        expect(byId.orphan_end.level).toBe(byId.orphan.level + 1);
        expect(byId.start.level).toBe(0);
    });

    it('does not hang or drop nodes when edges contain a cycle or unknown ids', () => {
        const graph = buildJourneyGraph(
            [
                { id: 'a', type: 'condition' },
                { id: 'b', type: 'condition' },
                { id: 'orphan', type: 'end' },
            ],
            [
                { from: 'a', to: 'b', label: 'true' },
                { from: 'b', to: 'a', label: 'false' },
                { from: 'a', to: 'missing', label: 'next' },
            ],
            'a',
        );
        expect(graph.nodes.map((node) => node.id).sort()).toEqual(['a', 'b', 'orphan']);
        expect(graph.edges).toHaveLength(2);
    });
});

describe('insertNodeEdges', () => {
    const edge = (from: string, to: string, label: string) => ({ from, to, label });

    it('inserts a linear node between source and its existing target', () => {
        const result = insertNodeEdges(
            [edge('a', 'b', 'next')],
            { id: 'a', type: 'wait_duration' },
            { id: 'c', type: 'send_email' },
            'next',
        );
        expect(result.chosenLabel).toBe('next');
        expect(result.replacedTarget).toBe('b');
        expect(result.edges).toEqual([edge('a', 'c', 'next'), edge('c', 'b', 'next')]);
    });

    it('never clobbers the sibling path when inserting on one branch output', () => {
        const result = insertNodeEdges(
            [edge('branch', 't1', 'true'), edge('branch', 'f1', 'false'), edge('t1', 'exit', 'next')],
            { id: 'branch', type: 'condition' },
            { id: 'new_send', type: 'send_email' },
            'true',
        );
        expect(result.chosenLabel).toBe('true');
        expect(result.replacedTarget).toBe('t1');
        expect(result.edges).toContainEqual(edge('branch', 'new_send', 'true'));
        expect(result.edges).toContainEqual(edge('new_send', 't1', 'next'));
        // Sibling false path and downstream of the true target are preserved.
        expect(result.edges).toContainEqual(edge('branch', 'f1', 'false'));
        expect(result.edges).toContainEqual(edge('t1', 'exit', 'next'));
        expect(result.edges).toHaveLength(4);
    });

    it('prefers an unwired output when no label is chosen', () => {
        const result = insertNodeEdges(
            [edge('branch', 't1', 'true')],
            { id: 'branch', type: 'condition' },
            { id: 'new_send', type: 'send_email' },
        );
        expect(result.chosenLabel).toBe('false');
        expect(result.replacedTarget).toBeNull();
        expect(result.edges).toEqual([edge('branch', 't1', 'true'), edge('branch', 'new_send', 'false')]);
    });

    it('points every output of a branch-shaped new node at the displaced target', () => {
        const result = insertNodeEdges(
            [edge('a', 'b', 'next')],
            { id: 'a', type: 'wait_duration' },
            { id: 'split', type: 'condition' },
            'next',
        );
        expect(result.edges).toContainEqual(edge('split', 'b', 'true'));
        expect(result.edges).toContainEqual(edge('split', 'b', 'false'));
    });

    it('does not wire from trigger-typed or end sources', () => {
        const fromTrigger = insertNodeEdges(
            [edge('a', 'b', 'next')],
            { id: '__trigger', type: 'trigger' },
            { id: 'c', type: 'wait_duration' },
            'next',
        );
        expect(fromTrigger.sourceId).toBeNull();
        expect(fromTrigger.edges).toEqual([edge('a', 'b', 'next')]);
        const fromEnd = insertNodeEdges([], { id: 'exit', type: 'end' }, { id: 'c', type: 'wait_duration' });
        expect(fromEnd.sourceId).toBeNull();
        expect(fromEnd.edges).toEqual([]);
    });

    it('treats partner_sync as a single-next immediate action node', () => {
        expect(requiredEdgeLabels({ type: 'partner_sync', flow_id: 'flow_1', op: 'add' })).toEqual(['next']);
        const result = insertNodeEdges(
            [edge('a', 'b', 'next')],
            { id: 'a', type: 'wait_duration' },
            { id: 'sync', type: 'partner_sync', flow_id: 'flow_1', op: 'add', on_error: 'continue' },
            'next',
        );
        expect(result.edges).toEqual([edge('a', 'sync', 'next'), edge('sync', 'b', 'next')]);
    });

    it('reports required labels including ab_split variants', () => {
        expect(requiredEdgeLabels({ type: 'ab_split', variants: [{ key: 'control' }, { key: 'zeta' }] })).toEqual([
            'control',
            'zeta',
        ]);
        const result = insertNodeEdges(
            [edge('split', 'c1', 'control')],
            { id: 'split', type: 'ab_split', variants: [{ key: 'control' }, { key: 'zeta' }] },
            { id: 'n', type: 'send_email' },
        );
        expect(result.chosenLabel).toBe('zeta');
        expect(result.edges).toContainEqual(edge('split', 'n', 'zeta'));
    });
});

describe('nodeSummary', () => {
    it('formats known node types with their key field', () => {
        expect(nodeSummary({ id: 'w', type: 'wait_duration', duration: 'PT2H' })).toContain('PT2H');
        expect(nodeSummary({ id: 'e', type: 'wait_until_event', event: 'order_completed', timeout: 'P1D' })).toContain(
            'order_completed',
        );
        expect(nodeSummary({ id: 'm', type: 'send_email', template_id: 'tpl_123' })).toContain('tpl_123');
        expect(nodeSummary({ id: 's', type: 'ab_split', variants: [{ key: 'control', weight: 50 }] })).toContain(
            'control',
        );
        expect(nodeSummary({ id: 'g', type: 'goal', goal: 'purchase' })).toContain('purchase');
        expect(nodeSummary({ id: 'p', type: 'partner_sync', flow_id: 'flow_9', op: 'add' })).toContain('flow_9');
        expect(nodeSummary({ id: 'p', type: 'partner_sync', flow_id: 'flow_9', op: 'remove' })).toContain('Remove');
        expect(nodeTypeLabel('partner_sync')).toBe('Audience sync');
        expect(nodeSummary({ id: 'x', type: 'unknown' })).toBe('unknown');
    });

    it('summarises the trigger by kind and cap without repeating the event title', () => {
        const summary = nodeSummary({
            id: 't',
            type: 'trigger',
            event: 'checkout_started',
            trigger_type: 'event',
            frequency_cap: { window: '24h', max: 1 },
        });
        expect(summary).toBe('event · max 1 per 24h');
        expect(summary).not.toContain('checkout_started');
    });
});
