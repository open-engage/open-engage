import { describe, expect, it } from 'vitest';

import { destinationTestFeedback } from './deliveryFeedback';

describe('destinationTestFeedback', () => {
    it('only reports success when the destination test delivered', () => {
        expect(destinationTestFeedback(true, 204)).toEqual({
            tone: 'success',
            message: 'Test delivery succeeded.',
        });
    });

    it('reports an error with the HTTP status when the test did not deliver', () => {
        expect(destinationTestFeedback(false, 500)).toEqual({
            tone: 'error',
            message: 'Test delivery failed (HTTP 500).',
        });
        expect(destinationTestFeedback(false, undefined)).toEqual({
            tone: 'error',
            message: 'Test delivery failed.',
        });
    });
});
