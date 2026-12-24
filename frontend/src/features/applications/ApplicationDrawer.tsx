import { useEffect, useState } from 'react'
import { useMutation, useQuery } from '@apollo/client'
import { Sheet } from '@/components/ui/sheet'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Input, Label, Select, Textarea } from '@/components/ui/input'
import { StatusBadge } from '@/components/StatusBadge'
import { APPLICATION, DELETE_APPLICATION, UPDATE_APPLICATION, UPDATE_TASK } from '@/lib/queries'
import { STATUSES, STATUS_LABEL, stageDetail } from '@/lib/status'
import { fmtDate, fmtDateTime, toDateInput } from '@/lib/format'
import { errorText, isVersionConflict } from '@/lib/errors'
import type { AppDetail, AppEvent } from '@/lib/types'
import { useAppDispatch, useAppSelector } from '@/store'
import { selectApplication, toast } from '@/store/uiSlice'

export const CONFLICT_MESSAGE =
  'This application was changed by someone or something else (a sync or another tab) while you were editing. The latest version has been loaded — review it and save again.'

const REFETCH = ['Applications', 'ApplicationSummary', 'Application', 'Tasks']

/** Opened by selecting a row; details are fetched on demand so the table never loads histories. */
export function ApplicationDrawer() {
  const id = useAppSelector((s) => s.ui.selectedApplicationId)
  const dispatch = useAppDispatch()
  const { data, loading, error, refetch } = useQuery<{ application: AppDetail | null }>(APPLICATION, { variables: { id }, skip: !id })
  const a = data?.application
  const close = () => dispatch(selectApplication(null))
  const title = a ? `${a.summary.company}${a.summary.role ? ` — ${a.summary.role}` : ''}` : 'Application'
  return (
    <Sheet open={!!id} onOpenChange={(o) => !o && close()} title={title}>
      {loading && !a && <p className="text-sm text-muted-foreground">Loading…</p>}
      {error && !a && <p role="alert" className="text-sm text-critical">{error.message}</p>}
      {id && !loading && !a && !error && <p className="text-sm">Application not found.</p>}
      {a && <Body key={a.summary.id} a={a} onClose={close} reload={() => refetch()} />}
    </Sheet>
  )
}

const snake = (k: string) => k.replace(/[A-Z]/g, (m) => '_' + m.toLowerCase())

export function initForm(a: AppDetail) {
  const s = a.summary
  return {
    company: s.company, role: s.role ?? '', status: s.status as string, interviewRound: s.interviewRound ? String(s.interviewRound) : '',
    interviewType: s.interviewType ?? '', applicationDate: toDateInput(s.applicationDate), nextActionAt: toDateInput(s.nextActionAt),
    nextAction: s.nextAction ?? '', recruiterName: s.recruiterName ?? '', recruiterEmail: s.recruiterEmail ?? '',
    jobUrl: s.jobUrl ?? '', externalJobId: s.externalJobId ?? '', notes: a.notes ?? '',
  }
}
type Form = ReturnType<typeof initForm>

/** Only changed fields are sent, so untouched fields stay under automatic updates. */
export function buildInput(form: Form, base: Form): Record<string, unknown> {
  const input: Record<string, unknown> = {}
  ;(Object.keys(form) as (keyof Form)[]).forEach((k) => {
    if (form[k] === base[k]) return
    if (k === 'applicationDate' || k === 'nextActionAt') {
      if (form[k]) input[k] = `${form[k]}T00:00:00Z`
      else input[k === 'nextActionAt' ? 'clearNextActionAt' : 'clearApplicationDate'] = true
    } else if (k === 'interviewRound') {
      const n = Number(form[k])
      if (form[k] !== '' && Number.isInteger(n) && n > 0) input[k] = n
    } else input[k] = form[k]
  })
  return input
}

function Body({ a, onClose, reload }: { a: AppDetail; onClose: () => void; reload: () => void }) {
  const s = a.summary
  const dispatch = useAppDispatch()
  const [form, setForm] = useState(() => initForm(a))
  const [conflict, setConflict] = useState(false)
  useEffect(() => setForm(initForm(a)), [a])
  const [update, { loading: saving }] = useMutation(UPDATE_APPLICATION, { refetchQueries: REFETCH })
  const [del] = useMutation(DELETE_APPLICATION, { refetchQueries: ['Applications', 'ApplicationSummary'] })
  const [updTask] = useMutation(UPDATE_TASK, { refetchQueries: REFETCH })
  const set = (k: keyof Form) => (e: React.ChangeEvent<HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement>) => setForm({ ...form, [k]: e.target.value })
  const manual = (f: string) => a.manualFields.includes(f)

  const run = async (input: Record<string, unknown>, ok: string) => {
    try {
      await update({ variables: { id: s.id, expectedVersion: s.version, input } })
      setConflict(false)
      dispatch(toast('success', ok))
    } catch (e) {
      if (isVersionConflict(e)) { setConflict(true); dispatch(toast('error', 'Version conflict: reloaded the latest data.')); reload() } // optimistic concurrency
      else dispatch(toast('error', errorText(e)))
    }
  }
  const save = async () => {
    const input = buildInput(form, initForm(a))
    if (Object.keys(input).length) await run(input, 'Saved. Corrected fields are protected from automatic overwrites.')
  }
  const release = (f: string) => run({ releaseManual: [f] }, 'Field returned to automatic updates.')
  const remove = async () => {
    if (!window.confirm(`Permanently delete ${s.company}? Its history will be erased.`)) return
    await del({ variables: { id: s.id } })
    onClose()
  }

  const field = (k: keyof Form, label: string, type = 'text') => (
    <div>
      <Label htmlFor={`d-${k}`}>{label}{manual(snake(k)) && <button className="ml-2 text-primary-dark hover:underline" onClick={() => release(snake(k))} title="Let automatic processing manage this field again">edited · release</button>}</Label>
      <Input id={`d-${k}`} type={type} value={form[k]} onChange={set(k)} min={type === 'number' ? 1 : undefined} />
    </div>
  )
  const openTasks = a.tasks.filter((t) => t.status === 'open')

  return (
    <div className="space-y-6 text-sm">
      {conflict && <p role="alert" className="rounded border border-[#f0d5a8] bg-warning-soft p-3 text-warning">{CONFLICT_MESSAGE}</p>}
      <div className="flex flex-wrap items-center gap-3">
        <StatusBadge status={s.status} round={s.interviewRound} type={s.interviewType} />
        <span className="text-muted-foreground">Last activity {fmtDateTime(s.lastActivityAt)}</span>
        {s.sourceAccount && <span className="text-xs text-muted-foreground">via {s.sourceAccount}</span>}
        <span className="ml-auto text-xs text-muted-foreground">version {s.version}</span>
      </div>

      <section className="space-y-3" aria-labelledby="d-details">
        <h3 id="d-details" className="font-semibold">Details &amp; corrections</h3>
        <div className="grid gap-3 sm:grid-cols-2">
          {field('company', 'Company')}{field('role', 'Role')}
          <div>
            <Label htmlFor="d-status">Status{manual('status') && <button className="ml-2 text-primary-dark hover:underline" onClick={() => release('status')}>edited · release</button>}</Label>
            <Select id="d-status" value={form.status} onChange={set('status')}>{STATUSES.map((x) => <option key={x} value={x}>{STATUS_LABEL[x]}</option>)}</Select>
          </div>
          {field('interviewRound', 'Interview round', 'number')}{field('interviewType', 'Interview type')}
          {field('applicationDate', 'Application date', 'date')}{field('nextActionAt', 'Next action date', 'date')}
          {field('nextAction', 'Next action')}{field('recruiterName', 'Recruiter')}
          {field('recruiterEmail', 'Recruiter email', 'email')}{field('jobUrl', 'Job posting URL', 'url')}
          {field('externalJobId', 'Job / requisition ID')}
        </div>
        <div><Label htmlFor="d-notes">Notes</Label><Textarea id="d-notes" rows={3} value={form.notes} onChange={set('notes')} /></div>
        {s.jobUrl && /^https?:\/\//.test(s.jobUrl) && <a className="text-primary-dark hover:underline" href={s.jobUrl} target="_blank" rel="noopener noreferrer">Open original job posting ↗</a>}
        <div className="flex gap-2">
          <Button onClick={save} disabled={saving}>{saving ? 'Saving…' : 'Save changes'}</Button>
          <Button variant="destructive" onClick={remove}>Delete</Button>
        </div>
      </section>

      <section aria-labelledby="d-timeline">
        <h3 id="d-timeline" className="mb-2 font-semibold">Activity <span className="text-xs font-normal text-muted-foreground">(newest first)</span></h3>
        {a.events.length === 0 && <p className="text-muted-foreground">No activity recorded.</p>}
        <ol className="space-y-3 border-l border-border pl-4">{a.events.map((e) => <TimelineItem key={e.id} e={e} />)}</ol>
      </section>

      <section aria-labelledby="d-tasks">
        <h3 id="d-tasks" className="mb-2 font-semibold">Tasks &amp; deadlines</h3>
        {a.tasks.length === 0 && <p className="text-muted-foreground">No tasks.</p>}
        <ul className="space-y-1">
          {a.tasks.map((t) => (
            <li key={t.id} className="flex items-center gap-2">
              <input type="checkbox" checked={t.status === 'done'} aria-label={`Complete ${t.title}`}
                onChange={(e) => updTask({ variables: { id: t.id, input: { status: e.target.checked ? 'done' : 'open' } } })} />
              <span className={t.status !== 'open' ? 'text-muted-foreground line-through' : ''}>{t.title}</span>
              {t.dueAt && <span className="text-xs text-muted-foreground">{t.dueKind === 'suggested' ? 'suggested ' : 'due '}{fmtDate(t.dueAt)}</span>}
              {t.status === 'open' && <button className="ml-auto text-xs text-muted-foreground hover:underline" onClick={() => updTask({ variables: { id: t.id, input: { status: 'dismissed' } } })}>Dismiss</button>}
            </li>
          ))}
        </ul>
        {openTasks.some((t) => t.dueKind === 'suggested') && <p className="mt-1 text-xs text-muted-foreground">“Suggested” dates are OrchHub's suggestions, not deadlines stated in an email.</p>}
      </section>

      {a.contacts.length > 0 && (
        <section aria-labelledby="d-contacts"><h3 id="d-contacts" className="mb-2 font-semibold">Contacts</h3>
          <ul>{a.contacts.map((r) => <li key={r.id}>{r.name || '—'}{r.role && <span className="text-muted-foreground"> ({r.role})</span>} {r.email && <a className="text-primary-dark hover:underline" href={`mailto:${r.email}`}>{r.email}</a>}</li>)}</ul></section>
      )}
      <p className="text-xs text-muted-foreground">Only references to source emails are stored, never email bodies.</p>
    </div>
  )
}

export function TimelineItem({ e }: { e: AppEvent }) {
  const stage = stageDetail(e.interviewRound, e.interviewType)
  return (
    <li className="relative" data-testid="timeline-item">
      <span className="absolute -left-[21px] top-1.5 h-2 w-2 rounded-full bg-primary" />
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-medium">{e.summary || e.eventType.replace(/_/g, ' ')}</span>
        {e.statusTo && (
          <span className="text-xs text-muted-foreground">
            {e.statusFrom ? `${STATUS_LABEL[e.statusFrom]} → ` : ''}{STATUS_LABEL[e.statusTo]}{stage && ` (${stage})`}
          </span>
        )}
        <Badge className="bg-[#e8ecf1] text-ink-soft">{e.actor}</Badge>
        {!e.statusApplied && e.statusTo && (
          <Badge className="bg-warning-soft text-warning" title="An older email, or the field was edited manually, so the current status was not changed.">recorded only</Badge>
        )}
      </div>
      <div className="text-xs text-muted-foreground">
        {fmtDateTime(e.occurredAt)}
        {e.scheduledFor && <> · scheduled {fmtDateTime(e.scheduledFor)}</>}
        {e.deadline && <> · deadline {fmtDateTime(e.deadline)}</>}
        {e.actor === 'ai' && <> · confidence {Math.round(e.confidence * 100)}%</>}
      </div>
      {e.source && (e.source.subject || e.source.account) && (
        <div className="text-xs text-muted-foreground">source: {e.source.subject || '(no subject)'}{e.source.receivedAt && <> · {fmtDate(e.source.receivedAt)}</>}{e.source.account && <> · {e.source.account}</>}</div>
      )}
    </li>
  )
}
