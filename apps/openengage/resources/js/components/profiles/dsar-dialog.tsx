import * as React from 'react';

import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Field, ProblemAlert } from '../forms';
import { StatusBadge } from '../shared';
import { useDsarExport } from './use-dsar-export';

interface Props {
    userId: string;
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
}

export function DsarDialog({ userId, csrf, open, onOpenChange }: Props) {
    const { state, setFormat, create, resume, close } = useDsarExport(userId, csrf);
    const current = state.userId === userId ? state : null;
    const format = current?.format ?? 'json';
    const job = current?.job ?? null;
    const busy = current?.busy ?? false;
    const error = current?.error ?? null;

    React.useEffect(() => {
        if (open) {
            void resume();
        } else {
            close();
        }
    }, [open, resume, close]);

    const submit = (event: React.FormEvent) => {
        event.preventDefault();
        void create(format);
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent>
                <DialogHeader>
                    <DialogTitle>Export profile data (DSAR)</DialogTitle>
                    <DialogDescription>
                        Generates a JSON or CSV bundle of this profile&apos;s data. The download link expires after 7
                        days.
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={submit} className="space-y-4">
                    <Field label="Format" htmlFor="dsar-format">
                        <Select id="dsar-format" value={format} onValueChange={(value) => setFormat(value === 'csv' ? 'csv' : 'json')}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="json">json</SelectItem>
                                <SelectItem value="csv">csv</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    {job ? (
                        <div className="rounded-md border bg-muted/40 p-3 text-sm">
                            <p>
                                export_id: <code className="font-mono text-xs">{job.export_id}</code>
                            </p>
                            <p className="mt-1">
                                status: <StatusBadge value={job.status} />
                            </p>
                            {job.download_url ? (
                                <p className="mt-2">
                                    <a
                                        className="text-primary underline-offset-4 hover:underline"
                                        href={job.download_url}
                                    >
                                        Download {job.format ?? format}
                                    </a>
                                </p>
                            ) : null}
                        </div>
                    ) : null}
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Close
                        </Button>
                        <Button type="submit" disabled={busy}>
                            {busy ? 'Generating…' : job ? 'Create another export' : 'Create export'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
