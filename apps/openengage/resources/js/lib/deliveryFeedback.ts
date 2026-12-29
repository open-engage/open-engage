export interface DestinationTestFeedback {
    tone: 'success' | 'error';
    message: string;
}

/** Destination tests return delivered=false for non-2xx endpoints; never use a success toast for that. */
export function destinationTestFeedback(delivered: unknown, httpStatus?: unknown): DestinationTestFeedback {
    if (delivered === true) {
        return { tone: 'success', message: 'Test delivery succeeded.' };
    }
    const status =
        typeof httpStatus === 'number' || (typeof httpStatus === 'string' && httpStatus.trim().length > 0)
            ? String(httpStatus)
            : null;
    return {
        tone: 'error',
        message: status ? `Test delivery failed (HTTP ${status}).` : 'Test delivery failed.',
    };
}
