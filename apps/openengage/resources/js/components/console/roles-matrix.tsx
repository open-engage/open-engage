import { CheckIcon, MinusIcon } from '@phosphor-icons/react';

import { isEditableRoleRow, MATRIX_COLUMNS } from '../../lib/consoleAdmin';
import type { RoleMatrixRow } from '../../lib/consoleAdmin';
import type { TeamMember } from '../../lib/types';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Checkbox } from '../ui/checkbox';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { EmptyState } from '../shared';

const CAPABILITY_COLUMNS: Array<{ key: string; label: string; ownerOnly?: boolean }> = [
    { key: 'read', label: 'Read' },
    { key: 'ingest_write', label: 'Ingest' },
    { key: 'import_manage', label: 'Import' },
    { key: 'privacy_erase', label: 'Privacy erase' },
    { key: 'admin', label: 'Admin ops' },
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

function roleNote(row: RoleMatrixRow): string {
    if (row.capabilities.update_limits && row.capabilities.manage_team) {
        return 'All scopes plus owner-only account, API key, audit and limit operations.';
    }
    if (row.role === 'growth') {
        return 'Read, author, import and campaign operations; no privacy erase or owner controls.';
    }
    if (row.role === 'analyst') {
        return 'Read-only visibility across dashboard screens.';
    }
    if (row.capabilities.admin) {
        return 'All operational scopes; cannot manage users, API keys, limits or verify the chain.';
    }
    return 'Read visibility and ingest writes only.';
}

interface RolesMatrixProps {
    roles: RoleMatrixRow[];
    team: TeamMember[];
    draft: Record<string, Record<string, boolean>>;
    isOwner: boolean;
    onToggle: (role: string, column: string, checked: boolean) => void;
}

export function RolesMatrix({ roles, team, draft, isOwner, onToggle }: RolesMatrixProps) {
    const matrixRows = roles.filter((row) => ['owner', 'admin', 'growth', 'analyst'].includes(row.role));

    return (
        <Card>
            <CardHeader>
                <CardTitle>Role permission matrix</CardTitle>
                <CardDescription>
                    Controls read-only visibility vs restricted operational mutations. Owner and Admin are fixed; Growth
                    / CRM and Analyst capabilities are editable by owners and versioned.
                </CardDescription>
            </CardHeader>
            <CardContent>
                {roles.length === 0 ? (
                    <EmptyState title="No role matrix" message="The server did not return role capabilities." />
                ) : (
                    <>
                        <div className="overflow-x-auto">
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
                                    {matrixRows.map((row) => {
                                        const members = team.filter(
                                            (member) => member.role === row.role && member.status === 'active',
                                        ).length;
                                        const editable = isOwner && isEditableRoleRow(row);
                                        return (
                                            <TableRow key={row.role}>
                                                <TableCell className="min-w-52 whitespace-normal">
                                                    <p className="text-[13px] font-medium text-foreground">
                                                        {row.label}{' '}
                                                        <span className="font-normal text-muted-foreground">
                                                            ({members} member{members === 1 ? '' : 's'})
                                                        </span>
                                                    </p>
                                                    <p className="text-[11px] text-muted-foreground">{roleNote(row)}</p>
                                                </TableCell>
                                                {MATRIX_COLUMNS.map((column) => {
                                                    const granted = Boolean(draft[row.role]?.[column.key]);
                                                    const label = `${row.label} ${column.label}`;
                                                    if (!editable) {
                                                        return (
                                                            <StaticCapabilityCell
                                                                key={column.key}
                                                                granted={granted}
                                                                label={label}
                                                            />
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
                                Full backend-derived capabilities &amp; scopes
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
