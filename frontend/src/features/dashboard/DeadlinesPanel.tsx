import { useQuery } from '@apollo/client'
import { CalendarClock } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { TASKS } from '@/lib/queries'
import { fmtDateTime } from '@/lib/format'
import type { Task } from '@/lib/types'
import { useAppDispatch } from '@/store'
import { selectApplication } from '@/store/uiSlice'

const KINDS = new Set(['assessment_deadline', 'interview'])

/** Upcoming assessment and interview dates, taken from open tasks. "Suggested" dates are labelled as such. */
export function pickDeadlines(tasks: Task[], now = Date.now()): Task[] {
  return tasks
    .filter((t) => t.status === 'open' && t.dueAt && KINDS.has(t.kind) && new Date(t.dueAt).getTime() >= now - 86400000)
    .sort((a, b) => new Date(a.dueAt!).getTime() - new Date(b.dueAt!).getTime())
    .slice(0, 6)
}

export default function DeadlinesPanel({ orchestratorId }: { orchestratorId: string }) {
  const { data } = useQuery<{ tasks: Task[] }>(TASKS, { variables: { orchestratorId, status: 'open' } })
  const dispatch = useAppDispatch()
  const items = pickDeadlines(data?.tasks ?? [])
  return (
    <Card>
      <CardHeader><CardTitle className="flex items-center gap-2"><CalendarClock className="h-4 w-4" aria-hidden />Assessment &amp; interview deadlines</CardTitle></CardHeader>
      <CardContent>
        {items.length === 0 && <p className="text-sm text-muted-foreground">No upcoming assessment or interview dates.</p>}
        <ul className="divide-y divide-border">
          {items.map((t) => (
            <li key={t.id} className="flex flex-wrap items-center gap-2 py-2 text-sm">
              <button className="font-medium hover:underline" onClick={() => dispatch(selectApplication(t.applicationId))}>{t.company}</button>
              <span className="text-muted-foreground">{t.title}</span>
              <Badge className={t.dueKind === 'suggested' ? 'bg-brand-soft text-primary-dark' : 'bg-warning-soft text-warning'}>
                {t.dueKind === 'suggested' ? 'Suggested' : 'Due'} {fmtDateTime(t.dueAt)}</Badge>
            </li>
          ))}
        </ul>
      </CardContent>
    </Card>
  )
}
