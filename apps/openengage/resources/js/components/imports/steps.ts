import type { ImportJob } from '../../lib/types';
export const IMPORT_STEP_LABELS = ['Source', 'Map Fields', 'Dry-Run Diff', 'Run & Reconcile'] as const;

/** Wizard steps are only reachable backwards; forward progress goes through validation. */
export function wizardStepReachable(current: number, target: number): boolean {
    return target < current;
}

// A positive ceiling only truncates a run when it was reached (prepare.rs).
export function dryRunBlocker(job: ImportJob, sampleRows: number, allowErrors: boolean): string | null {
    if (job.state === 'failed' || job.state === 'cancelled')
        return 'Dry run ' + job.state + '. Check the inputs and start over.';
    if (job.state !== 'completed') return 'Waiting for the dry run to finish.';
    if (sampleRows > 0 && (job.rows_read == null || job.rows_read >= sampleRows))
        return 'The sample limit was reached. Set sample_rows to 0 in Run policy and repeat the dry run.';
    if (job.dry_run_passed !== true && !allowErrors)
        return 'Dry run did not pass. Fix the source rows or enable allow_errors in Run policy and repeat the dry run.';
    return null;
}
