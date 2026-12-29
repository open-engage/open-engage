import { describe, expect, it } from 'vitest';
import { setupSteps } from './setup';

const empty = {
    profile: false,
    event: false,
    segment: false,
    audience_ready: false,
    journey: false,
    journey_published: false,
    activation: false,
};
const owner = { canManage: true, canImport: true, role: 'owner' };

describe('workspace setup', () => {
    it('uses current evidence, including out-of-order and completed steps', () => {
        expect(setupSteps(null, owner)).toBeNull();
        expect(setupSteps(empty, owner)).toMatchObject({ next: 'profile', completed: 0 });
        expect(setupSteps({ ...empty, profile: true, segment: true }, owner)).toMatchObject({
            next: 'event',
            completed: 2,
        });
        expect(
            setupSteps(
                {
                    ...empty,
                    profile: true,
                    event: true,
                    segment: true,
                    audience_ready: true,
                    journey: true,
                    journey_published: true,
                    activation: true,
                },
                owner,
            ),
        ).toMatchObject({ next: undefined, completed: 6 });
    });

    it('does not mark a draft journey or a pending audience as ready', () => {
        const draft = setupSteps(
            {
                ...empty,
                profile: true,
                event: true,
                segment: true,
                audience_ready: true,
                journey: true,
                journey_published: false,
            },
            owner,
        );
        expect(draft?.steps.find((step) => step.id === 'journey')?.done).toBe(false);
        expect(draft?.next).toBe('journey');

        const pendingAudience = setupSteps(
            { ...empty, profile: true, event: true, segment: true, audience_ready: false },
            owner,
        );
        expect(pendingAudience?.steps.find((step) => step.id === 'audience_ready')?.done).toBe(false);
        expect(pendingAudience?.next).toBe('audience_ready');
    });

    it('separates data and activation paths and respects the effective role', () => {
        expect(setupSteps(empty, owner)?.steps.map((step) => [step.id, step.track])).toEqual([
            ['profile', 'data'],
            ['event', 'data'],
            ['segment', 'data'],
            ['audience_ready', 'data'],
            ['journey', 'activation'],
            ['activation', 'activation'],
        ]);
        expect(setupSteps(empty, owner)?.steps.map((step) => step.href)).toEqual([
            '/imports?create=1',
            '/usage?tab=keys',
            '/segments/new',
            '/segments',
            '/journeys?create=1',
            '/integrations',
        ]);
        const reader = setupSteps(empty, { role: 'analyst', canManage: false, canImport: false });
        expect(reader?.steps.map((step) => step.href)).toEqual([
            '/integrations',
            '/integrations',
            '/segments',
            '/segments',
            '/journeys',
            '/integrations',
        ]);
        expect(reader?.steps.find((step) => step.id === 'activation')?.description).toContain('administrator');
        expect(setupSteps(empty, owner)?.steps.find((step) => step.id === 'activation')?.description).toContain(
            'Configured credentials are not proof',
        );
    });

    it('handles legacy setup props without the new evidence fields', () => {
        const legacy = { profile: true, event: true, segment: true, journey: true };
        // @ts-expect-error exercising legacy server payload
        const guide = setupSteps(legacy, owner);
        expect(guide?.steps).toHaveLength(6);
        expect(guide?.steps.find((step) => step.id === 'segment')?.done).toBe(true);
        expect(guide?.steps.find((step) => step.id === 'audience_ready')?.done).toBe(true);
        expect(guide?.steps.find((step) => step.id === 'activation')?.done).toBe(false);
        expect(guide?.next).toBe('activation');
    });
});
