import * as React from 'react';

import { apiGet, apiPost } from '../../lib/api';
import { createExportController, initialExportState } from './actions';
import type { ExportController, ExportFormat, ExportInfo, ExportState } from './actions';

export function useDsarExport(userId: string, csrf: string | null | undefined) {
    const [state, setState] = React.useState<ExportState>(() => initialExportState(userId));
    const csrfRef = React.useRef(csrf);
    csrfRef.current = csrf;
    const controllerRef = React.useRef<ExportController | null>(null);
    if (!controllerRef.current) {
        controllerRef.current = createExportController(userId, {
            onState: setState,
            api: {
                create: (uid, format) =>
                    apiPost<ExportInfo>(
                        `/v1/profiles/${uid}/export`,
                        { format },
                        { csrf: csrfRef.current, quiet: true },
                    ),
                get: (uid, exportId) => apiGet<ExportInfo>(`/v1/profiles/${uid}/export/${exportId}`, { quiet: true }),
            },
        });
    }
    const controller = controllerRef.current;
    React.useEffect(() => {
        controller.setProfile(userId);
    }, [controller, userId]);
    React.useEffect(() => () => controller.dispose(), [controller]);
    return {
        state,
        setFormat: React.useCallback((format: ExportFormat) => controller.setFormat(format), [controller]),
        create: React.useCallback((format: ExportFormat) => controller.create(format), [controller]),
        resume: React.useCallback(() => controller.resume(), [controller]),
        close: React.useCallback(() => controller.close(), [controller]),
    };
}
