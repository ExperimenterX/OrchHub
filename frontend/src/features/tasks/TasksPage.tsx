import { useState } from 'react'
import { useMutation, useQuery } from '@apollo/client'
import { TASKS, UPDATE_TASK } from '@/lib/queries'
import type { Task } from '@/lib/types'
import { fmtDate } from '@/lib/format'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { useOrchestrator } from '@/features/orchestrator/OrchestratorLayout'
import { useAppDispatch } from '@/store'
import { selectApplication, toast } from '@/store/uiSlice'
import { errorText } from '@/lib/errors'

/** Tasks and deadlines across all applications of this orchestrator: complete, dismiss or retitle. */
export default function TasksPage() {
  const o = useOrchestrator()
  const [status, setStatus] = useState('open')
  const dispatch = useAppDispatch()
  const { data, loading, error, refetch } = useQuery<{ tasks: Task[] }>(TASKS, { variables: { orchestratorId: o.id, status } })
  const [update] = useMutation(UPDATE_TASK, { refetchQueries: ['Tasks', 'Application', 'ApplicationSummary', 'Applications'] })
  const [editing, setEditing] = useState<{ id: string; title: string } | null>(null)
  const act = async (id: string, input: Record<string, unknown>) => {
    try { await update({ variables: { id, input } }) } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  const tasks = data?.tasks ?? []
  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between">
        <h1 className="text-xl font-bold">Tasks &amp; deadlines</h1>
        <select aria-label="Task status" className="h-9 w-40 rounded-md border border-border bg-white px-2 text-sm" value={status} onChange={(e) => setStatus(e.target.value)}>
          <option value="open">Open</option><option value="done">Completed</option><option value="dismissed">Dismissed</option>
        </select>
      </div>
      {error && !data && <ErrorNote message={error.message} onRetry={() => refetch()} />}
      {loading && !data && <Spinner />}
      {data && tasks.length === 0 && <p className="rounded-xl border border-dashed border-border bg-white p-8 text-center text-sm text-muted-foreground">No {status} tasks.</p>}
      <ul className="divide-y divide-border rounded-xl border border-border bg-white">
        {tasks.map((t) => (
          <li key={t.id} className="flex flex-wrap items-center gap-3 px-4 py-3 text-sm">
            <input type="checkbox" aria-label={`Complete ${t.title}`} checked={t.status === 'done'} onChange={(e) => act(t.id, { status: e.target.checked ? 'done' : 'open' })} />
            <div className="min-w-0 flex-1">
              {editing?.id === t.id ? (
                <form className="flex gap-2" onSubmit={(e) => { e.preventDefault(); void act(t.id, { title: editing.title }); setEditing(null) }}>
                  <Input aria-label="Task title" value={editing.title} onChange={(e) => setEditing({ id: t.id, title: e.target.value })} autoFocus />
                  <Button type="submit" size="sm">Save</Button>
                </form>
              ) : <div className="font-medium">{t.title}</div>}
              <div className="text-xs text-muted-foreground">
                <button className="hover:underline" onClick={() => dispatch(selectApplication(t.applicationId))}>{t.company}{t.role ? ` — ${t.role}` : ''}</button>
              </div>
            </div>
            {t.dueAt && <Badge className={t.dueKind === 'suggested' ? 'bg-brand-soft text-primary-dark' : 'bg-warning-soft text-warning'}>{t.dueKind === 'suggested' ? 'Suggested' : 'Due'} {fmtDate(t.dueAt)}</Badge>}
            {t.status === 'open' && (<>
              <Button size="sm" variant="ghost" onClick={() => setEditing({ id: t.id, title: t.title })}>Edit</Button>
              <Button size="sm" variant="ghost" onClick={() => act(t.id, { status: 'dismissed' })}>Dismiss</Button>
            </>)}
          </li>
        ))}
      </ul>
    </div>
  )
}
