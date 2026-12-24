import { useMemo } from 'react'
import { createColumnHelper, flexRender, getCoreRowModel, useReactTable } from '@tanstack/react-table'
import { ArrowDown, ArrowUp, ArrowUpDown, Eye } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { StatusBadge } from '@/components/StatusBadge'
import { fmtDate } from '@/lib/format'
import type { AppRow } from '@/lib/types'
import { useAppDispatch, useAppSelector } from '@/store'
import { setSort, type SortField } from '@/store/filtersSlice'
import { cn } from '@/lib/utils'

const col = createColumnHelper<AppRow>()
const SORTABLE: Record<string, SortField> = {
  company: 'company', status: 'status', applicationDate: 'application_date', lastActivityAt: 'last_activity', nextActionAt: 'next_action',
}

export function ApplicationsTable({ rows, loading, onOpen }: { rows: AppRow[]; loading: boolean; onOpen: (id: string) => void }) {
  const sort = useAppSelector((s) => s.filters.sort)
  const dispatch = useAppDispatch()
  const columns = useMemo(() => [
    col.accessor('company', { header: 'Company', cell: (c) => <span className="font-medium">{c.getValue()}</span> }),
    col.accessor('role', { header: 'Role', cell: (c) => c.getValue() ?? <span className="text-muted-foreground">—</span> }),
    col.accessor('status', { header: 'Status', cell: (c) => <StatusBadge status={c.getValue()} round={c.row.original.interviewRound} type={c.row.original.interviewType} /> }),
    col.accessor('applicationDate', { header: 'Applied', cell: (c) => fmtDate(c.getValue()) }),
    col.accessor('lastActivityAt', { header: 'Last activity', cell: (c) => fmtDate(c.getValue()) }),
    col.accessor('nextActionAt', { header: 'Next action', cell: (c) => (
      <span className={cn(c.row.original.actionRequired && 'font-medium text-warning')}>
        {c.row.original.nextAction ?? (c.getValue() ? '' : '—')}{c.getValue() && <span className="block text-xs font-normal text-muted-foreground">{fmtDate(c.getValue())}</span>}
      </span>) }),
    col.display({ id: 'recruiter', header: 'Recruiter', cell: (c) => c.row.original.recruiterName ?? c.row.original.recruiterEmail ?? '—' }),
    col.accessor('sourceAccount', { header: 'Source', enableSorting: false, cell: (c) => <span className="text-xs text-muted-foreground">{c.getValue() ?? '—'}</span> }),
    col.display({ id: 'actions', header: '', cell: (c) => (
      <Button size="sm" variant="ghost" onClick={() => onOpen(c.row.original.id)} aria-label={`View ${c.row.original.company}`}><Eye className="h-4 w-4" />View</Button>) }),
  ], [onOpen])

  // Sorting, filtering and pagination all happen on the server (manual*): the table only renders a page.
  const table = useReactTable({ data: rows, columns, getCoreRowModel: getCoreRowModel(), manualSorting: true, manualPagination: true, manualFiltering: true })

  return (
    <div className={cn('overflow-x-auto rounded-xl border border-border bg-white', loading && 'opacity-70 transition-opacity')} aria-busy={loading}>
      <table className="w-full min-w-[900px] text-left text-[13px]">
        <thead className="border-b border-[#e0ebe8] bg-[#f6faf9] text-[11.5px] text-ink-soft">
          {table.getHeaderGroups().map((hg) => (
            <tr key={hg.id}>
              {hg.headers.map((h) => {
                const field = SORTABLE[h.column.id]
                const active = field && sort.field === field
                return (
                  <th key={h.id} className="px-2.5 py-2 text-[11.5px] font-semibold" aria-sort={active ? (sort.desc ? 'descending' : 'ascending') : undefined}>
                    {field ? (
                      <button className="inline-flex items-center gap-1 hover:text-foreground" onClick={() => dispatch(setSort(field))}>
                        {flexRender(h.column.columnDef.header, h.getContext())}
                        {active ? (sort.desc ? <ArrowDown className="h-3 w-3" /> : <ArrowUp className="h-3 w-3" />) : <ArrowUpDown className="h-3 w-3 opacity-40" />}
                      </button>
                    ) : flexRender(h.column.columnDef.header, h.getContext())}
                  </th>
                )
              })}
            </tr>
          ))}
        </thead>
        <tbody>
          {table.getRowModel().rows.map((r) => (
            <tr key={r.id} className="border-b border-[#e0ebe8] last:border-0 hover:bg-[#f6faf9]">
              {r.getVisibleCells().map((c) => <td key={c.id} className="max-w-[220px] truncate px-2.5 py-2 align-top">{flexRender(c.column.columnDef.cell, c.getContext())}</td>)}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
