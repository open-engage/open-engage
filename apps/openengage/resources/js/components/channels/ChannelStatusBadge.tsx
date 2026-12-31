import * as React from 'react';

import { CheckCircleIcon, InfoIcon, MinusCircleIcon, WarningCircleIcon, XCircleIcon } from '@phosphor-icons/react';

import type { StatusCopy, StatusTone } from '../../lib/channels';
import { statusToneClass } from '../../lib/channels';
import { cn } from '../../lib/utils';

export function StatusIcon({ icon, className }: { icon: StatusCopy['icon']; className?: string }) {
    const Icon =
        icon === 'check'
            ? CheckCircleIcon
            : icon === 'warning'
              ? WarningCircleIcon
              : icon === 'error'
                ? XCircleIcon
                : icon === 'info'
                  ? InfoIcon
                  : MinusCircleIcon;
    return <Icon className={cn('size-3.5 shrink-0', className)} aria-hidden="true" />;
}

export function ChannelStatusBadge({
    copy,
    className,
    label,
}: {
    copy: Pick<StatusCopy, 'label' | 'tone' | 'icon'>;
    className?: string;
    label?: string;
}) {
    return (
        <span
            className={cn(
                'inline-flex w-fit items-center gap-1 px-1.5 py-0.5 text-[11px] font-medium whitespace-nowrap',
                statusToneClass(copy.tone as StatusTone),
                className,
            )}
        >
            <StatusIcon icon={copy.icon} />
            {label ?? copy.label}
        </span>
    );
}
