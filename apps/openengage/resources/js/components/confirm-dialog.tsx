import * as React from 'react';

import {
    AlertDialog,
    AlertDialogCancel,
    AlertDialogContent,
    AlertDialogDescription,
    AlertDialogFooter,
    AlertDialogHeader,
    AlertDialogTitle,
} from './ui/alert-dialog';
import { Alert, AlertDescription } from './ui/alert';
import { Button } from './ui/button';
import { Input } from './ui/input';
import { Field } from './forms';

interface ConfirmDialogProps {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    title: string;
    description: React.ReactNode;
    confirmLabel: string;
    cancelLabel?: string;
    /** Visual treatment of the confirm action; defaults to destructive. */
    confirmVariant?: 'destructive' | 'default' | 'outline';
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
    cancelLabel = 'Cancel',
    confirmVariant = 'destructive',
    expectedText,
    expectedHint,
    busy = false,
    error = null,
    onConfirm,
}: ConfirmDialogProps) {
    const [typed, setTyped] = React.useState('');

    React.useEffect(() => {
        if (open) {
            setTyped('');
        }
    }, [open]);

    const armed = !expectedText || typed.trim() === expectedText;

    return (
        <AlertDialog open={open} onOpenChange={onOpenChange}>
            <AlertDialogContent>
                <AlertDialogHeader>
                    <AlertDialogTitle>{title}</AlertDialogTitle>
                    <AlertDialogDescription>{description}</AlertDialogDescription>
                </AlertDialogHeader>

                {expectedText ? (
                    <Field
                        label={expectedHint ?? `Type ${expectedText} to confirm`}
                        htmlFor="confirm-type-input"
                        hint={
                            <>
                                Type <code className="font-mono">{expectedText}</code> exactly (case-sensitive) to
                                enable the button.
                            </>
                        }
                    >
                        <Input
                            id="confirm-type-input"
                            value={typed}
                            onChange={(event) => setTyped(event.target.value)}
                            autoComplete="off"
                            autoCorrect="off"
                            placeholder={expectedText}
                        />
                    </Field>
                ) : null}

                {error ? (
                    <Alert variant="destructive">
                        <AlertDescription>{error}</AlertDescription>
                    </Alert>
                ) : null}

                <AlertDialogFooter>
                    <AlertDialogCancel disabled={busy}>{cancelLabel}</AlertDialogCancel>
                    <Button variant={confirmVariant} onClick={onConfirm} disabled={!armed || busy}>
                        {busy ? 'Working…' : confirmLabel}
                    </Button>
                </AlertDialogFooter>
            </AlertDialogContent>
        </AlertDialog>
    );
}
