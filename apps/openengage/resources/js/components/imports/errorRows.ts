import type { ImportErrorRow } from '../../lib/types';

export interface FormattedImportError {
    line: string;
    fileName: string | null;
    externalId: string;
    field: string;
    rawValue: string;
    reason: string;
    code: string | null;
}

/** Map a DLQ row to the compact reference columns without inventing values. */
export function formatImportErrorRow(row: ImportErrorRow): FormattedImportError {
    const reason = row.message?.trim() ? row.message : (row.error_code ?? 'Invalid row');
    return {
        line: row.row_number != null ? row.row_number.toLocaleString() : '—',
        fileName: row.file_name ?? null,
        externalId: row.external_id ?? '—',
        field: row.field ?? '—',
        rawValue: row.raw_row ?? '—',
        reason,
        code: row.error_code && row.error_code !== reason ? row.error_code : null,
    };
}
