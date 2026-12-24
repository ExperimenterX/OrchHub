import { ChevronLeft, ChevronRight } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/input'

export function Pagination({ page, pageSize, total, totalPages, onPage, onPageSize, disabled }: {
  page: number; pageSize: number; total: number; totalPages: number
  onPage: (p: number) => void; onPageSize: (n: number) => void; disabled?: boolean
}) {
  const from = total === 0 ? 0 : (page - 1) * pageSize + 1
  const to = Math.min(total, page * pageSize)
  return (
    <div className="flex flex-wrap items-center justify-between gap-3 text-sm">
      <span className="text-muted-foreground" aria-live="polite">{total === 0 ? 'No records' : `Showing ${from}–${to} of ${total}`}</span>
      <div className="flex items-center gap-3">
        <label className="flex items-center gap-2 text-muted-foreground">Rows
          <Select aria-label="Rows per page" className="h-8 w-[76px] py-0 pl-2.5" value={pageSize} onChange={(e) => onPageSize(Number(e.target.value))}>
            {[10, 25, 50, 100].map((n) => <option key={n} value={n}>{n}</option>)}
          </Select>
        </label>
        <span>Page {totalPages === 0 ? 0 : page} of {totalPages}</span>
        <Button variant="outline" size="sm" disabled={disabled || page <= 1} onClick={() => onPage(page - 1)} aria-label="Previous page"><ChevronLeft className="h-4 w-4" />Prev</Button>
        <Button variant="outline" size="sm" disabled={disabled || page >= totalPages} onClick={() => onPage(page + 1)} aria-label="Next page">Next<ChevronRight className="h-4 w-4" /></Button>
      </div>
    </div>
  )
}
