import { AlertTriangle, CheckCircle2, Circle, Loader2 } from 'lucide-react'
import type { Execution } from '@/lib/types'
import { isRunning, syncPercent } from '@/lib/routing'
import { cn } from '@/lib/utils'

type Stage = 'done' | 'active' | 'pending'

/** Stage states derived from the counters the server already exposes (no new API needed). */
export function stagesOf(ex: Execution): { find: Stage; analyse: Stage; save: Stage } {
  const total = Math.max(0, ex.discovered - ex.duplicatesSkipped)
  const settled = ex.processed + ex.failed
  const done = ex.status === 'completed'
  return {
    find: done || settled > 0 || (total > 0 && ex.status === 'running') ? 'done' : 'active',
    analyse: done || (total > 0 && settled >= total) ? 'done' : settled > 0 || total > 0 ? 'active' : 'pending',
    save: done ? 'done' : ex.applicationsCreated + ex.applicationsUpdated > 0 ? 'active' : 'pending',
  }
}

function StageRow({ state, label, detail }: { state: Stage; label: string; detail: string }) {
  const Icon = state === 'done' ? CheckCircle2 : state === 'active' ? Loader2 : Circle
  return (
    <li className={cn('flex items-center gap-2', state === 'pending' && 'text-muted-foreground')} aria-current={state === 'active' ? 'step' : undefined}>
      <Icon aria-hidden className={cn('h-4 w-4 shrink-0', state === 'done' && 'text-good', state === 'active' && 'animate-spin text-primary-dark')} />
      <span className="font-semibold">{label}</span><span className="text-muted-foreground">{detail}</span>
    </li>
  )
}

function Stat({ label, value, tone }: { label: string; value: number; tone?: 'bad' | 'good' }) {
  return (
    <div className="rounded-lg bg-muted px-3 py-2">
      <div className={cn('text-lg font-bold tabular-nums', tone === 'bad' && value > 0 && 'text-critical', tone === 'good' && 'text-good')}>{value}</div>
      <div className="text-xs text-muted-foreground">{label}</div>
    </div>
  )
}

/**
 * Execution progress: overall bar, three stages, the counters that matter and — when something failed — a plain-language
 * explanation of what was saved and what can be retried. Used by the onboarding import and the dashboard sync card.
 */
export function ExecutionProgress({ ex, reviewHref }: { ex: Execution; reviewHref?: string }) {
  const pct = syncPercent(ex)
  const running = isRunning(ex)
  const st = stagesOf(ex)
  const total = Math.max(0, ex.discovered - ex.duplicatesSkipped)
  return (
    <div className="space-y-3" aria-live="polite">
      <div className="flex items-center gap-3">
        <div className="h-2 flex-1 overflow-hidden rounded-full bg-[#dcebe7]" role="progressbar" aria-label="Import progress" aria-valuemin={0} aria-valuemax={100} aria-valuenow={pct ?? undefined}>
          <div className={cn('h-full rounded-full bg-primary transition-all', pct === null && 'w-1/3 animate-pulse')} style={pct !== null ? { width: `${pct}%` } : undefined} />
        </div>
        <span className="w-10 text-right text-xs font-semibold tabular-nums">{pct === null ? '…' : `${pct}%`}</span>
      </div>
      <ol className="space-y-1.5 text-[13px]" aria-label="Stages">
        <StageRow state={st.find} label="Finding job-related email" detail={ex.discovered > 0 ? `${ex.discovered} found${ex.duplicatesSkipped ? `, ${ex.duplicatesSkipped} already known` : ''}` : running ? 'searching…' : ''} />
        <StageRow state={st.analyse} label="Reading and analysing" detail={total > 0 ? `${ex.processed + ex.failed} of ${total}` : ''} />
        <StageRow state={st.save} label="Saving applications" detail={`${ex.applicationsCreated} created, ${ex.applicationsUpdated} updated`} />
      </ol>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Stat label="Analysed" value={ex.processed} />
        <Stat label="Created" value={ex.applicationsCreated} tone="good" />
        <Stat label="Updated" value={ex.applicationsUpdated} tone="good" />
        <Stat label="Failed" value={ex.failed} tone="bad" />
      </div>
      {ex.failed > 0 && (
        <div role="status" className="flex gap-2 rounded-xl border border-[#f0d5a8] bg-warning-soft p-3 text-[13px] text-warning">
          <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" aria-hidden />
          <p><strong>{ex.failed} {ex.failed === 1 ? 'email' : 'emails'} could not be processed.</strong> Everything else was saved. {running ? 'They will be listed here when the import ends.' : 'Run Sync now to retry them.'}{reviewHref && <> Anything ambiguous is in the <a className="font-semibold underline" href={reviewHref}>review queue</a>.</>}</p>
        </div>
      )}
    </div>
  )
}

/** Plain-language cause + next step for a failed execution (the server error text is shown verbatim below it). */
export function failureHint(error: string | null | undefined): string {
  const e = (error ?? '').toLowerCase()
  if (/reauth|authori[sz]|revoked|invalid_grant|expired/.test(e)) return 'Gmail access expired or was revoked. Reconnect Gmail, then run the import again. Nothing was lost.'
  if (/stall|no progress/.test(e)) return 'The import stopped making progress. It is safe to try again; already imported emails are not duplicated.'
  if (/rate|quota|429/.test(e)) return 'Google asked OrchHub to slow down. Try again in a few minutes.'
  return 'Try again. Emails that were already processed are not duplicated.'
}
