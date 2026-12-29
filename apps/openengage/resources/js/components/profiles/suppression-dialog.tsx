import * as React from 'react';

import { router } from '@inertiajs/react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { toast } from '../../lib/toast';
import type { JsonObject } from '../../lib/types';
import { Button } from '../ui/button';
import { Checkbox } from '../ui/checkbox';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Field as FieldRoot, FieldLabel } from '../ui/field';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Field, ProblemAlert, fieldMessage } from '../forms';
import { parseSuppressExpires } from './actions';

interface Props {
    userId: string;
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
}

export function SuppressionDialog({ userId, csrf, open, onOpenChange }: Props) {
    const [channel, setChannel] = React.useState('all');
    const [reason, setReason] = React.useState('manual');
    const [expires, setExpires] = React.useState('');
    const [cancelRuns, setCancelRuns] = React.useState(true);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setChannel('all');
            setReason('manual');
            setExpires('');
            setCancelRuns(true);
            setError(null);
        }
    }, [open]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        const parsed = parseSuppressExpires(expires);
        if (parsed.error) {
            setError(parsed.error);
            return;
        }
        const body: Record<string, unknown> = {
            channel: channel === 'all' ? undefined : channel,
            reason,
            cancel_open_runs: cancelRuns,
        };
        if (parsed.value) {
            body.expires_at = parsed.value;
        }
        setBusy(true);
        const result = await apiPost<JsonObject>(`/v1/profiles/${userId}/suppress`, body, {
            csrf,
            quiet: true,
        });
        setBusy(false);
        if (result.ok) {
            toast.success('Profile suppressed.');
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
                    <DialogTitle>Suppress profile</DialogTitle>
                    <DialogDescription>
                        Blocks future sends on the selected channel(s) for this profile&apos;s email/phone hashes.
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={(event) => void submit(event)} className="space-y-4">
                    <Field label="Channel" htmlFor="suppress-channel" error={fieldMessage(error, 'channel')}>
                        <Select id="suppress-channel" value={channel} onValueChange={(value) => setChannel(value ?? '')}
                            items={{
                                "all": "all channels",
                                "email": "email",
                                "sms": "sms",
                                "webhook": "webhook",
                            }}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="all">all channels</SelectItem>
                                <SelectItem value="email">email</SelectItem>
                                <SelectItem value="sms">sms</SelectItem>
                                <SelectItem value="webhook">webhook</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    <Field label="Reason" htmlFor="suppress-reason" error={fieldMessage(error, 'reason')}>
                        <Select id="suppress-reason" value={reason} onValueChange={(value) => setReason(value ?? '')}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="manual">manual</SelectItem>
                                <SelectItem value="bounce">bounce</SelectItem>
                                <SelectItem value="complaint">complaint</SelectItem>
                                <SelectItem value="unsubscribe">unsubscribe</SelectItem>
                                <SelectItem value="invalid">invalid</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    <Field
                        label="Expires at (optional)"
                        htmlFor="suppress-expires"
                        hint="Empty = indefinite. Local time converted to ISO 8601."
                        error={fieldMessage(error, 'expires_at')}
                    >
                        <Input
                            id="suppress-expires"
                            type="datetime-local"
                            value={expires}
                            onChange={(event) => setExpires(event.target.value)}
                        />
                    </Field>
                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                        <Checkbox
                            id="suppress-cancel-runs"
                            checked={cancelRuns}
                            onCheckedChange={(checked) => setCancelRuns(checked === true)}
                        />
                        <FieldLabel htmlFor="suppress-cancel-runs">
                            Cancel open journey runs for this profile
                        </FieldLabel>
                    </FieldRoot>
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button type="submit" disabled={busy}>
                            {busy ? 'Suppressing…' : 'Suppress profile'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
