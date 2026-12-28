import * as React from 'react';

import { Button } from './ui/button';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from './ui/dialog';
import { Input } from './ui/input';
import { Label } from './ui/label';

interface ConfirmDialogProps {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    title: string;
    description: React.ReactNode;
    confirmLabel: string;
    /** When set, the confirm button enables only on an exact match. */
    expectedText?: string;
    expectedHint?: string;
    busy?: boolean;
    error?: string | null;
    onConfirm: () => void;
}

export function ConfirmDialog({
    open,
    onOpenChange,
    title,
    description,
    confirmLabel,
    expectedText,
    expectedHint,
    busy = false,
    error = null,
    onConfirm,
}: ConfirmDialogProps) {
    const [typed, setTyped] = React.useState('');
    const cancelRef = React.useRef<HTMLButtonElement>(null);

    React.useEffect(() => {
        if (open) {
            setTyped('');
        }
    }, [open]);

    const armed = !expectedText || typed === expectedText;

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent
                role="alertdialog"
                aria-modal="true"
                onOpenAutoFocus={(event) => {
                    event.preventDefault();
                    cancelRef.current?.focus();
                }}
            >
                <DialogHeader>
                    <DialogTitle>{title}</DialogTitle>
                    <DialogDescription asChild>
                        <div>{description}</div>
                    </DialogDescription>
                </DialogHeader>

                {expectedText ? (
                    <div className="space-y-2">
                        <Label htmlFor="confirm-type-input">
                            {expectedHint ?? `Type ${expectedText} to confirm`}
                        </Label>
                        <Input
                            id="confirm-type-input"
                            value={typed}
                            onChange={(event) => setTyped(event.target.value)}
                            autoComplete="off"
                            autoCorrect="off"
                            aria-describedby="confirm-type-hint"
                            placeholder={expectedText}
                        />
                        <p id="confirm-type-hint" className="text-xs text-muted-foreground">
                            Type <code className="font-mono">{expectedText}</code> exactly (case-sensitive) to
                            enable the button.
                        </p>
                    </div>
                ) : null}

                {error ? (
                    <p role="alert" className="rounded-md border border-destructive/50 px-3 py-2 text-sm text-destructive">
                        {error}
                    </p>
                ) : null}

                <DialogFooter>
                    <Button
                        ref={cancelRef}
                        variant="outline"
                        onClick={() => onOpenChange(false)}
                        disabled={busy}
                    >
                        Cancel
                    </Button>
                    <Button variant="destructive" onClick={onConfirm} disabled={!armed || busy}>
                        {busy ? 'Working…' : confirmLabel}
                    </Button>
                </DialogFooter>
            </DialogContent>
        </Dialog>
    );
}
