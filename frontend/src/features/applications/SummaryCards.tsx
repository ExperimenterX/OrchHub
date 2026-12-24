import { useQuery } from '@apollo/client'
import { Link } from 'react-router-dom'
import { APPLICATION_SUMMARY } from '@/lib/queries'
import type { Summary } from '@/lib/types'
import { STATUSES, STATUS_LABEL, STATUS_TONE } from '@/lib/status'
import { useAppDispatch } from '@/store'
import { clearFilters, setFilter, toggleStatus } from '@/store/filtersSlice'
import { Card } from '@/components/ui/card'
import { cn } from '@/lib/utils'

/** Aggregates are computed server-side; each card doubles as a quick filter. Rejected applications are always counted. */
export function SummaryCards({ orchestratorId }: { orchestratorId: string }) {
  const { data } = useQuery<{ applicationSummary: Summary }>(APPLICATION_SUMMARY, { variables: { orchestratorId } })
  const dispatch = useAppDispatch()
  const s = data?.applicationSummary
  const count = (st: string) => s?.byStatus.find((b) => b.status === st)?.count ?? 0
  const only = (status: string) => () => { dispatch(clearFilters()); dispatch(toggleStatus(status)) }
  const cards: { label: string; value?: number; onClick?: () => void; to?: string }[] = [
    { label: 'Total applications', value: s?.total, onClick: () => dispatch(clearFilters()) },
    { label: 'Action required', value: s?.actionRequired, onClick: () => { dispatch(clearFilters()); dispatch(setFilter({ key: 'actionRequired', value: true })) } },
    { label: 'Upcoming assessments', value: s?.upcomingAssessments, onClick: only('ASSESSMENT') },
    { label: 'Upcoming interviews', value: s?.upcomingInterviews, onClick: only('INTERVIEW') },
    { label: 'Needs review', value: s?.openReviews, to: `/o/${orchestratorId}/review` },
    { label: 'Updated this week', value: s?.recentlyUpdated, onClick: () => dispatch(clearFilters()) },
  ]
  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
        {cards.map((c) => (
          <Card key={c.label}>
            {c.to
              ? <Link to={c.to} className="block w-full rounded-xl p-3 text-left hover:bg-[#f6faf9]"><Metric label={c.label} value={c.value} /></Link>
              : <button onClick={c.onClick} className="w-full rounded-xl p-3 text-left hover:bg-[#f6faf9]"><Metric label={c.label} value={c.value} /></button>}
          </Card>
        ))}
      </div>
      <div className="flex flex-wrap gap-2" aria-label="Applications by status">
        {STATUSES.map((st) => (
          <button key={st} onClick={only(st)} className={cn('flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-semibold hover:brightness-95', STATUS_TONE[st])}>
            {STATUS_LABEL[st]} <span className="font-semibold tabular-nums">{s ? count(st) : '–'}</span>
          </button>
        ))}
      </div>
    </div>
  )
}

function Metric({ label, value }: { label: string; value?: number }) {
  return (<><div className="text-xl font-bold tabular-nums">{value ?? '–'}</div><div className="text-xs text-muted-foreground">{label}</div></>)
}
