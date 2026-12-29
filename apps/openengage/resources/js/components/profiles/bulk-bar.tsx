import { DownloadSimpleIcon, ShieldSlashIcon, TagIcon } from '@phosphor-icons/react';

import { Button } from '../ui/button';

interface Props {
    count: number;
    canManage: boolean;
    onExport: () => void;
    onAddTag: () => void;
    onSuppress: () => void;
    onClear: () => void;
}

export function BulkBar({ count, canManage, onExport, onAddTag, onSuppress, onClear }: Props) {
    return (
        <div
            role="region"
            aria-label="Selected profiles"
            className="sticky bottom-4 z-30 mx-auto mt-4 flex min-h-11 w-fit max-w-full flex-wrap items-center justify-center gap-x-3 gap-y-1 rounded-md border border-border bg-card px-3 py-1.5 shadow-lg sm:bottom-6"
        >
            <span className="text-[12px] font-medium text-foreground tabular-nums">{count} selected</span>
            <span className="h-4 w-px bg-border" aria-hidden="true" />
            <Button
                size="xs"
                variant="ghost"
                type="button"
                onClick={onExport}
                className="px-2 text-[12px] font-medium text-foreground hover:bg-muted"
            >
                <DownloadSimpleIcon className="size-3.5" aria-hidden="true" /> Export CSV
            </Button>
            {canManage ? (
                <>
                    <Button
                        size="xs"
                        variant="ghost"
                        type="button"
                        onClick={onAddTag}
                        className="px-2 text-[12px] font-medium text-foreground hover:bg-muted"
                    >
                        <TagIcon className="size-3.5" aria-hidden="true" /> Add Tag
                    </Button>
                    <Button
                        size="xs"
                        variant="ghost"
                        type="button"
                        onClick={onSuppress}
                        className="bg-destructive-tint px-2 text-[12px] font-medium text-on-destructive-tint hover:opacity-90"
                    >
                        <ShieldSlashIcon className="size-3.5" aria-hidden="true" /> Suppress
                    </Button>
                </>
            ) : null}
            <Button
                size="xs"
                variant="ghost"
                type="button"
                onClick={onClear}
                className="text-[11px] text-muted-foreground hover:text-foreground"
            >
                Clear
            </Button>
        </div>
    );
}
