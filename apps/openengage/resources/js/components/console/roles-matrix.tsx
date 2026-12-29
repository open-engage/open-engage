import { CheckIcon, MinusIcon } from '@phosphor-icons/react';

import {
    isCapabilityAllowedForRole,
    isEditableRoleRow,
    MATRIX_COLUMNS,
    roleReadRemoval,
} from '../../lib/consoleAdmin';
import type { RoleMatrixRow } from '../../lib/consoleAdmin';
import type { TeamMember } from '../../lib/types';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Checkbox } from '../ui/checkbox';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { EmptyState } from '../shared';

const CAPABILITY_COLUMNS: Array<{ key: string; label: string; ownerOnly?: boolean }> = [
    { key: 'read', label: 'Read' },
    { key: 'ingest_write', label: 'Ingest' },
    { key: 'edit', label: 'Edit (admin)' },
    { key: 'import_manage', label: 'Import' },
    { key: 'privacy_erase', label: 'Privacy erase' },
    { key: 'dlq_retry', label: 'DLQ retry' },
    { key: 'manage_team', label: 'Team', ownerOnly: true },
    { key: 'manage_api_keys', label: 'API keys', ownerOnly: true },
    { key: 'verify_audit_chain', label: 'Verify audit', ownerOnly: true },
    { key: 'update_limits', label: 'Update limits', ownerOnly: true },
];

function StaticCapabilityCell({ granted, label }: { granted: boolean; label: string }) {
    return (
        <TableCell className="text-center">
            {granted ? (
                <CheckIcon className="mx-auto size-4" aria-hidden="true" />
            ) : (
                <MinusIcon className="mx-auto size-4 text-muted-foreground" aria-hidden="true" />
            )}
            <span className="sr-only">{`${label}: ${granted ? 'granted' : 'not granted'}`}</span>
        </TableCell>
    );
}

interface RolesMatrixProps {
    roles: RoleMatrixRow[];
    team: TeamMember[];
    draft: Record<string, Record<string, boolean>>;
    isOwner: boolean;
    onToggle: (role: string, column: string, checked: boolean) => void;
}

export function RolesMatrix({ roles, team, draft, isOwner, onToggle }: RolesMatrixProps) {
    const roleLabel = (row: RoleMatrixRow) => {
        const count = team.filter((member) => member.role === row.role && member.status === 'active').length;
        return (
            <div className="flex flex-col gap-1">
                <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                    <span className="text-sm font-semibold">{row.label}</span>
                    {isOwner && <span className="text-xs font-normal text-muted-foreground">{count} active</span>}
                    {MATRIX_COLUMNS.some(({ key }) => draft[row.role]?.[key] !== row.capabilities[key]) && (
                        <span className="bg-warning-tint px-2 text-xs text-on-warning-tint">Unsaved</span>
                    )}
                </div>
                {isOwner && roleReadRemoval(row, draft[row.role]) ? (
                    <p role="status" className="max-w-56 text-xs font-normal text-on-warning-tint">
                        Saving removes console access for {count} active member{count === 1 ? '' : 's'} in this role
                        until Read is restored.
                    </p>
                ) : null}
            </div>
        );
    };

    const canEditCell = (row: RoleMatrixRow, key: string): boolean => {
        if (!isOwner || !isEditableRoleRow(row) || !isCapabilityAllowedForRole(row.role, key)) {
            return false;
        }
        // DLQ retry is a valid refinement only while Edit is enabled.
        return key !== 'dlq_retry' || Boolean(draft[row.role]?.edit);
    };

    const unavailableReason = (row: RoleMatrixRow, key: string): string | undefined => {
        if (!isOwner || !isEditableRoleRow(row) || isCapabilityAllowedForRole(row.role, key)) {
            return undefined;
        }
        return 'Not included in this role’s base access';
    };

    return (
        <Card>
            <CardHeader>
                <CardTitle>Role permissions</CardTitle>
                <CardDescription>
                    {isOwner
                        ? 'Adjust Admin, Growth, Analyst and Member permissions, then save to apply them to everyone in that role. Edit is the single admin-operations capability (segments, journeys and campaigns); DLQ retry refines delivery replay/discard and requires Edit. Capabilities outside a role’s base access stay off.'
                        : 'Only owners can change permissions. Your access follows the saved settings.'}
                </CardDescription>
            </CardHeader>
            <CardContent>
                {roles.length === 0 ? (
                    <EmptyState title="No role matrix" message="The server did not return role capabilities." />
                ) : (
                    <>
                        <div className="divide-y lg:hidden">
                            {roles.map((row) => (
                                <fieldset key={row.role} className="py-3">
                                    <legend className="pt-3">{roleLabel(row)}</legend>
                                    <div className="grid grid-cols-2 gap-x-3 gap-y-2">
                                        {MATRIX_COLUMNS.map(({ key, label }) => {
                                            const granted = Boolean(draft[row.role]?.[key]);
                                            const editableCell = canEditCell(row, key);
                                            const unavailable = unavailableReason(row, key);
                                            return (
                                                <label
                                                    key={key}
                                                    className="flex min-h-8 items-center gap-2 text-xs"
                                                    title={unavailable}
                                                >
                                                    {editableCell ? (
                                                        <Checkbox
                                                            aria-label={row.label + ' ' + label}
                                                            checked={granted}
                                                            onCheckedChange={(checked) =>
                                                                onToggle(row.role, key, checked === true)
                                                            }
                                                        />
                                                    ) : granted ? (
                                                        <CheckIcon
                                                            className="size-4 text-success"
                                                            aria-label="Granted"
                                                        />
                                                    ) : (
                                                        <MinusIcon
                                                            className="size-4 text-muted-foreground"
                                                            aria-label={
                                                                unavailable ? 'Not available for this role' : 'Not granted'
                                                            }
                                                        />
                                                    )}
                                                    {label}
                                                </label>
                                            );
                                        })}
                                    </div>
                                </fieldset>
                            ))}
                        </div>
                        <div className="hidden overflow-x-auto lg:block">
                            <Table>
                                <caption className="sr-only">Role permission matrix</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Role</TableHead>
                                        {MATRIX_COLUMNS.map((column) => (
                                            <TableHead key={column.key} scope="col" className="text-center">
                                                {column.label}
                                            </TableHead>
                                        ))}
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {roles.map((row) => {
                                        const editable = isOwner && isEditableRoleRow(row);
                                        return (
                                            <TableRow key={row.role}>
                                                <TableCell className="min-w-40 whitespace-normal">
                                                    {roleLabel(row)}
                                                </TableCell>
                                                {MATRIX_COLUMNS.map((column) => {
                                                    const granted = Boolean(draft[row.role]?.[column.key]);
                                                    const label = `${row.label} ${column.label}`;
                                                    const editableCell = canEditCell(row, column.key);
                                                    const unavailable = unavailableReason(row, column.key);
                                                    if (!editable) {
                                                        return (
                                                            <StaticCapabilityCell
                                                                key={column.key}
                                                                granted={granted}
                                                                label={label}
                                                            />
                                                        );
                                                    }
                                                    if (!editableCell) {
                                                        return (
                                                            <TableCell
                                                                key={column.key}
                                                                className="text-center"
                                                                title={
                                                                    unavailable ??
                                                                    (column.key === 'dlq_retry' ? 'Requires Edit' : undefined)
                                                                }
                                                            >
                                                                <MinusIcon
                                                                    className="mx-auto size-4 text-muted-foreground"
                                                                    aria-hidden="true"
                                                                />
                                                                <span className="sr-only">
                                                                    {unavailable
                                                                        ? `${label}: not available for this role`
                                                                        : `${label}: requires Edit`}
                                                                </span>
                                                            </TableCell>
                                                        );
                                                    }
                                                    return (
                                                        <TableCell key={column.key} className="text-center">
                                                            <span className="flex justify-center">
                                                                <Checkbox
                                                                    aria-label={label}
                                                                    checked={granted}
                                                                    onCheckedChange={(checked) =>
                                                                        onToggle(row.role, column.key, checked === true)
                                                                    }
                                                                />
                                                            </span>
                                                        </TableCell>
                                                    );
                                                })}
                                            </TableRow>
                                        );
                                    })}
                                </TableBody>
                            </Table>
                        </div>
                        <details className="mt-4 text-[12px] text-muted-foreground">
                            <summary className="cursor-pointer select-none">
                                Effective capabilities and scopes
                            </summary>
                            <div className="mt-3 overflow-x-auto">
                                <Table>
                                    <caption className="sr-only">Full backend-derived capabilities and scopes</caption>
                                    <TableHeader>
                                        <TableRow>
                                            <TableHead scope="col">Role</TableHead>
                                            {CAPABILITY_COLUMNS.map((column) => (
                                                <TableHead key={column.key} scope="col" className="text-center">
                                                    {column.label}
                                                    {column.ownerOnly ? (
                                                        <span className="block text-[9px] normal-case">owner only</span>
                                                    ) : null}
                                                </TableHead>
                                            ))}
                                        </TableRow>
                                    </TableHeader>
                                    <TableBody>
                                        {roles.map((row) => (
                                            <TableRow key={row.role}>
                                                <TableCell className="whitespace-normal">
                                                    <p className="text-xs font-semibold">{row.label}</p>
                                                    <p className="font-mono text-[10px] break-all">
                                                        {row.scopes.join(', ') || 'no scopes'}
                                                    </p>
                                                </TableCell>
                                                {CAPABILITY_COLUMNS.map((column) => (
                                                    <StaticCapabilityCell
                                                        key={column.key}
                                                        granted={Boolean(row.capabilities?.[column.key])}
                                                        label={`${row.label} ${column.label}`}
                                                    />
                                                ))}
                                            </TableRow>
                                        ))}
                                    </TableBody>
                                </Table>
                            </div>
                        </details>
                    </>
                )}
            </CardContent>
        </Card>
    );
}
