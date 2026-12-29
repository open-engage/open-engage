import * as React from 'react';

import { router } from '@inertiajs/react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { toast } from '../../lib/toast';
import type { Consent } from '../../lib/types';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Field, ProblemAlert, fieldMessage } from '../forms';

interface Props {
    userId: string;
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
}

export function ConsentDialog({ userId, csrf, open, onOpenChange }: Props) {
    const [channel, setChannel] = React.useState('email');
    const [purpose, setPurpose] = React.useState('marketing');
    const [status, setStatus] = React.useState('granted');
    const [source, setSource] = React.useState('api');
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setChannel('email');
            setPurpose('marketing');
            setStatus('granted');
            setSource('api');
            setError(null);
        }
    }, [open]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        setBusy(true);
        const result = await apiPost<Consent>(
            `/v1/profiles/${userId}/consents`,
            { channel, purpose: purpose.trim(), status, source },
            { csrf, quiet: true },
        );
        setBusy(false);
        if (result.ok) {
            toast.success('Consent recorded.');
            onOpenChange(false);
            router.reload();
        } else {
            setError(result.error);
        }
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent>
                <DialogHeader>
                    <DialogTitle>Record consent</DialogTitle>
                    <DialogDescription>
                        Appends a consent record. The latest record per channel and purpose is the effective consent.
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={(event) => void submit(event)} className="space-y-4">
                    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                        <Field label="Channel" htmlFor="consent-channel" error={fieldMessage(error, 'channel')}>
                            <Select id="consent-channel" value={channel} onValueChange={(value) => setChannel(value ?? '')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="email">email</SelectItem>
                                    <SelectItem value="push">push</SelectItem>
                                    <SelectItem value="in_app">in_app</SelectItem>
                                    <SelectItem value="sms">sms</SelectItem>
                                    <SelectItem value="webhook">webhook</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field label="Status" htmlFor="consent-status" error={fieldMessage(error, 'status')}>
                            <Select id="consent-status" value={status} onValueChange={(value) => setStatus(value ?? '')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="granted">granted</SelectItem>
                                    <SelectItem value="denied">denied</SelectItem>
                                    <SelectItem value="revoked">revoked</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                    </div>
                    <Field
                        label="Purpose"
                        htmlFor="consent-purpose"
                        hint="snake_case, e.g. marketing, transactional."
                        error={fieldMessage(error, 'purpose')}
                    >
                        <Input
                            id="consent-purpose"
                            value={purpose}
                            onChange={(event) => setPurpose(event.target.value)}
                            maxLength={100}
                            required
                        />
                    </Field>
                    <Field label="Source" htmlFor="consent-source" error={fieldMessage(error, 'source')}>
                        <Select id="consent-source" value={source} onValueChange={(value) => setSource(value ?? '')}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="api">api</SelectItem>
                                <SelectItem value="webhook">webhook</SelectItem>
                                <SelectItem value="import">import</SelectItem>
                                <SelectItem value="system">system</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button type="submit" disabled={busy || !purpose.trim()}>
                            {busy ? 'Recording…' : 'Record consent'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
