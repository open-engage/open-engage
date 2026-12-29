import { describe, expect, it, vi } from 'vitest';

import {
    createExportController,
    parseSuppressExpires,
    resetExportStateForProfile,
    validateMergeTarget,
    validateUnmergeId,
} from './actions';
import type { ExportInfo, ExportResult, ExportState } from './actions';

const USER_A = 'usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5';
const USER_B = 'usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6';

function accepted(id = 'exp_1'): ExportInfo {
    return { export_id: id, status: 'pending' };
}

function completed(id = 'exp_1'): ExportInfo {
    return { export_id: id, status: 'completed', download_url: `/v1/exports/${id}` };
}

describe('profile action validation', () => {
    it('validates merge targets, unmerge ids and suppress expiry dates', () => {
        expect(validateMergeTarget('bad')?.code).toBe('invalid_payload');
        expect(validateMergeTarget(` ${USER_A} `)).toBeNull();
        expect(validateUnmergeId('nope')?.code).toBe('invalid_payload');
        expect(validateUnmergeId('0194b2c3-d4e5-f6a7-b8c9-d0e1f2a3b4c5')).toBeNull();
        expect(parseSuppressExpires('')).toEqual({});
        expect(parseSuppressExpires('not-a-date').error?.code).toBe('invalid_payload');
        expect(parseSuppressExpires('2030-01-02T03:04:05Z').value).toBe('2030-01-02T03:04:05.000Z');
    });

    it('clears prior export state when switching profiles', () => {
        const state: ExportState = {
            userId: USER_A,
            format: 'json',
            exportId: 'exp_1',
            job: accepted(),
            error: null,
            busy: true,
            polling: true,
        };
        expect(resetExportStateForProfile(state, USER_A)).toBe(state);
        const switched = resetExportStateForProfile(state, USER_B);
        expect(switched.userId).toBe(USER_B);
        expect(switched.exportId).toBeNull();
        expect(switched.busy).toBe(false);
    });
});

describe('DSAR export controller', () => {
    const immediateSleep = async (_ms: number, signal: AbortSignal) => {
        if (signal.aborted) {
            throw new DOMException('Aborted', 'AbortError');
        }
    };

    it('closes while polling, ignores stale responses and resumes without a second create', async () => {
        const pending: { resolve?: (value: ExportResult) => void } = {};
        const create = vi.fn(async () => ({ ok: true, data: accepted() }));
        const get = vi.fn(() => {
            if (get.mock.calls.length === 1) {
                return new Promise<ExportResult>((resolve) => {
                    pending.resolve = resolve;
                });
            }
            return Promise.resolve({ ok: true, data: completed() });
        });
        const states: ExportState[] = [];
        const controller = createExportController(USER_A, {
            api: { create, get },
            onState: (state) => states.push(state),
            sleep: immediateSleep,
            pollMs: 0,
            maxPolls: 3,
        });
        const firstRun = controller.create('json');
        await new Promise((resolve) => setTimeout(resolve, 0));
        expect(get).toHaveBeenCalledTimes(1);
        expect(controller.snapshot().exportId).toBe('exp_1');
        expect(controller.snapshot().busy).toBe(true);

        controller.close();
        pending.resolve?.({ ok: true, data: completed() });
        await firstRun;

        expect(controller.snapshot().busy).toBe(false);
        expect(controller.snapshot().job?.status).toBe('pending');
        expect(
            states.some(
                (state) => state.job?.status === 'completed' && !state.polling && !state.busy && state.error === null,
            ),
        ).toBe(false);

        await controller.resume();
        expect(create).toHaveBeenCalledTimes(1);
        expect(get).toHaveBeenCalledTimes(2);
        expect(controller.snapshot().job?.status).toBe('completed');
        expect(controller.snapshot().error).toBeNull();
    });

    it('drops a stale response after switching profiles', async () => {
        const creation: { resolve?: (value: ExportResult) => void } = {};
        const create = vi.fn(
            () =>
                new Promise<ExportResult>((resolve) => {
                    creation.resolve = resolve;
                }),
        );
        const get = vi.fn();
        const controller = createExportController(USER_A, {
            api: { create, get },
            onState: () => {},
            sleep: immediateSleep,
        });
        const run = controller.create('csv');
        controller.setProfile(USER_B);
        expect(controller.snapshot()).toMatchObject({
            userId: USER_B,
            exportId: null,
            job: null,
            busy: false,
        });
        creation.resolve?.({ ok: true, data: accepted('exp_old') });
        await run;
        expect(controller.snapshot().userId).toBe(USER_B);
        expect(controller.snapshot().exportId).toBeNull();
        expect(get).not.toHaveBeenCalled();
    });

    it('reports failed and unfinished polls without leaving the dialog busy', async () => {
        const failed = createExportController(USER_A, {
            api: {
                create: async () => ({ ok: true, data: accepted() }),
                get: async () => ({ ok: true, data: { export_id: 'exp_1', status: 'failed', error: 'boom' } }),
            },
            onState: () => {},
            sleep: immediateSleep,
            pollMs: 0,
        });
        await failed.create('json');
        expect(failed.snapshot().busy).toBe(false);
        expect(failed.snapshot().error?.code).toBe('export_failed');

        const pendingController = createExportController(USER_A, {
            api: {
                create: async () => ({ ok: true, data: accepted() }),
                get: async () => ({ ok: true, data: accepted() }),
            },
            onState: () => {},
            sleep: immediateSleep,
            pollMs: 0,
            maxPolls: 2,
        });
        await pendingController.create('json');
        expect(pendingController.snapshot().error?.code).toBe('export_not_ready');
        expect(pendingController.snapshot().busy).toBe(false);
    });
});
