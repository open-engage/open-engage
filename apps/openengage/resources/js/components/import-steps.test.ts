import { describe, expect, it } from 'vitest';

import { dryRunBlocker, IMPORT_STEP_LABELS, wizardStepReachable } from './imports/steps';

describe('import stepper', () => {
    it('keeps the four reference steps in order', () => {
        expect(IMPORT_STEP_LABELS).toEqual(['Source', 'Map Fields', 'Dry-Run Diff', 'Run & Reconcile']);
    });

    it('only allows navigating backwards in the wizard so validation cannot be skipped', () => {
        expect(wizardStepReachable(2, 0)).toBe(true);
        expect(wizardStepReachable(2, 1)).toBe(true);
        expect(wizardStepReachable(1, 2)).toBe(false);
        expect(wizardStepReachable(0, 1)).toBe(false);
        expect(wizardStepReachable(2, 2)).toBe(false);
    });
});

describe('import approval', () => {
    const job = { import_id: 'qa', state: 'completed', rows_read: 4, dry_run_passed: true };
    it('requires a completed full run even with an error override', () => {
        for (const state of ['pending', 'processing', 'failed', 'cancelled'])
            expect(dryRunBlocker({ ...job, state }, 0, true)).toBeTruthy();
        expect(dryRunBlocker(job, 4, true)).toBeTruthy();
        expect(dryRunBlocker(job, 5, false)).toBeNull();
        expect(dryRunBlocker(job, 0, false)).toBeNull();
    });
    it('requires explicit approval of invalid rows', () => {
        expect(dryRunBlocker({ ...job, dry_run_passed: null }, 0, false)).toBeTruthy();
        expect(dryRunBlocker({ ...job, dry_run_passed: false }, 0, false)).toBeTruthy();
        expect(dryRunBlocker({ ...job, dry_run_passed: false }, 0, true)).toBeNull();
    });
});
