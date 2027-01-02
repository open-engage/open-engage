export type PurgeJobReport = {
    job_id: string;
    data_class: string;
    window_start: string;
    window_end: string;
    state: 'dry_run' | 'completed' | 'blocked' | 'deferred' | 'failed';
    rows?: number;
    bytes?: number;
    deleted_rows?: number;
    bytes_reclaimed?: number;
    reason?: string;
    code?: string;
    duration_ms?: number;
};

export type PurgeReport = {
    run_id?: string | null;
    dry_run?: boolean;
    preview_complete?: boolean;
    retention_days?: string;
    jobs?: PurgeJobReport[];
    summary?: {
        jobs?: number;
        completed?: number;
        dry_run?: number;
        blocked?: number;
        failed?: number;
        deferred?: number;
    };
    [key: string]: unknown;
};

export function isCompletePurgePreview(value: unknown): value is PurgeReport {
    if (value === null || typeof value !== 'object') return false;
    const report = value as PurgeReport;
    const jobs = report.jobs;
    const summary = report.summary;
    return (
        report.dry_run === true &&
        report.preview_complete === true &&
        typeof report.run_id === 'string' &&
        /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(report.run_id) &&
        Array.isArray(jobs) &&
        jobs.length > 0 &&
        summary !== undefined &&
        Number.isInteger(summary.jobs) &&
        summary.jobs === jobs.length &&
        Number.isInteger(summary.failed) &&
        summary.failed === 0 &&
        (summary.deferred ?? 0) === 0 &&
        (summary.dry_run ?? 0) + (summary.blocked ?? 0) === jobs.length &&
        jobs.every(
            (job) =>
                job !== null &&
                typeof job === 'object' &&
                typeof job.job_id === 'string' &&
                typeof job.data_class === 'string' &&
                typeof job.window_start === 'string' &&
                Number.isFinite(Date.parse(job.window_start)) &&
                typeof job.window_end === 'string' &&
                Number.isFinite(Date.parse(job.window_end)) &&
                (job.state === 'dry_run' || job.state === 'blocked'),
        )
    );
}
