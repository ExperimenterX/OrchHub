import { useMutation } from '@apollo/client'
import { Pause, Play, RefreshCw, ShieldAlert } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { ExecutionProgress, failureHint } from '@/components/ExecutionProgress'
import { Badge } from '@/components/ui/badge'
import { PAUSE, RESUME, TRIGGER_SYNC } from '@/lib/queries'
import type { Orchestrator } from '@/lib/types'
import { fmtRelative, fmtDateTime } from '@/lib/format'
import { ORCH_STATUS_LABEL, ORCH_STATUS_TONE, HEALTH_TONE, gmailConnectUrl } from '@/lib/orch'
import { isRunning } from '@/lib/routing'
import { errorText } from '@/lib/errors'
import { useAppDispatch } from '@/store'
import { toast } from '@/store/uiSlice'
import { cn } from '@/lib/utils'

/** Sync status is server state (Apollo), refreshed by WebSocket invalidation; controls are disabled while a call is pending. */
export default function SyncStatusCard({ o }: { o: Orchestrator }) {
  const dispatch = useAppDispatch()
  const refetch = { refetchQueries: ['Orchestrator', 'Orchestrators'] }
  const [pause, { loading: pausing }] = useMutation(PAUSE, refetch)
  const [resume, { loading: resuming }] = useMutation(RESUME, refetch)
  const [sync, { loading: syncing }] = useMutation(TRIGGER_SYNC, refetch)
  const ex = o.latestExecution
  const running = isRunning(ex)
  const run = async (fn: () => Promise<unknown>, ok?: string) => {
    try { await fn(); if (ok) dispatch(toast('success', ok)) } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  const needsReauth = o.status === 'NEEDS_REAUTH'
  const busy = pausing || resuming || syncing

  return (
    <section aria-label="Synchronization status" className={cn('rounded-xl border bg-white p-4 text-sm', needsReauth ? 'border-critical' : 'border-border')}>
      <div className="flex flex-wrap items-center gap-3">
        <span className="font-bold">{o.account?.email ?? 'No Gmail account'}</span>
        <Badge className={ORCH_STATUS_TONE[o.status]}>{ORCH_STATUS_LABEL[o.status]}</Badge>
        <Badge className={HEALTH_TONE[o.health] ?? HEALTH_TONE.unknown}>{o.health}</Badge>
        <span className="text-muted-foreground" title={o.lastSuccessAt ? fmtDateTime(o.lastSuccessAt) : undefined}>Last successful sync: {fmtRelative(o.lastSuccessAt)}</span>
        <div className="ml-auto flex flex-wrap gap-2">
          {needsReauth && <Button size="sm" asChild><a href={gmailConnectUrl(o.id)}><ShieldAlert className="h-4 w-4" />Reconnect Gmail</a></Button>}
          {o.status === 'ACTIVE' && <Button size="sm" variant="outline" disabled={busy} onClick={() => run(() => pause({ variables: { id: o.id } }), 'Tracking paused')}><Pause className="h-4 w-4" />Pause</Button>}
          {o.status === 'PAUSED' && <Button size="sm" variant="outline" disabled={busy} onClick={() => run(() => resume({ variables: { id: o.id } }), 'Tracking resumed')}><Play className="h-4 w-4" />Resume</Button>}
          {o.status === 'ACTIVE' && (
            <Button size="sm" disabled={busy || running} onClick={() => run(() => sync({ variables: { orchestratorId: o.id } }), 'Synchronization started')}>
              <RefreshCw className={cn('h-4 w-4', running && 'animate-spin')} />Sync now</Button>
          )}
        </div>
      </div>
      <div aria-live="polite">
        {needsReauth && <p role="alert" className="mt-2 text-critical">Gmail authorization expired or was revoked. Reconnect to resume — your existing data is kept.</p>}
        {ex && running && <div className="mt-3 border-t border-border pt-3"><ExecutionProgress ex={ex} reviewHref={`/o/${o.id}/review`} /></div>}
        {ex && !running && ex.status === 'completed' && (
          <p className="mt-2 text-xs text-ink-soft">
            Latest {ex.kind} sync finished {fmtRelative(ex.finishedAt)}: {ex.discovered} found, {ex.applicationsCreated} created, {ex.applicationsUpdated} updated
            {ex.duplicatesSkipped > 0 && `, ${ex.duplicatesSkipped} duplicates skipped`}.
            {ex.failed > 0 && <span className="font-semibold text-warning"> {ex.failed} {ex.failed === 1 ? 'email' : 'emails'} could not be processed — partial success; Sync now retries them.</span>}
          </p>
        )}
        {ex && !running && ex.status === 'failed' && (
          <div role="alert" className="mt-3 rounded-lg border border-[#f3c9c7] bg-critical-soft p-3 text-critical">
            <p className="font-semibold">{failureHint(ex.error)}</p>
            {ex.error && <p className="mt-0.5 text-xs">Details: {ex.error}</p>}
          </div>
        )}
        {o.status === 'PAUSED' && <p className="mt-2 text-xs text-ink-soft">Tracking is paused. Nothing new is imported until you resume.</p>}
        {o.lastError && o.health === 'failing' && !needsReauth && !(ex && ex.status === 'failed') && <p className="mt-2 text-xs text-critical">{o.lastError}</p>}
      </div>
    </section>
  )
}
