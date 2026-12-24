import { useEffect, useState } from 'react'
import { useMutation, useQuery } from '@apollo/client'
import { Link, Navigate, useSearchParams } from 'react-router-dom'
import { AlertTriangle, CheckCircle2, Loader2, ShieldCheck } from 'lucide-react'
import { ExecutionProgress, failureHint } from '@/components/ExecutionProgress'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Label, Select, Input } from '@/components/ui/input'
import { Spinner } from '@/components/Spinner'
import { CONFIGURE_IMPORT, INTEGRATIONS, ORCHESTRATOR_DETAIL, START_TRACKING, TRIGGER_SYNC } from '@/lib/queries'
import { DEFAULT_WINDOW, HISTORY_OPTIONS, onboardingStep, windowLabel } from '@/lib/routing'
import { gmailConnectUrl } from '@/lib/orch'
import { errorText } from '@/lib/errors'
import type { HistoryWindow, Integration, Orchestrator } from '@/lib/types'
import { useOrchestrator } from '@/features/orchestrator/OrchestratorLayout'
import { authErrorMessage } from '@/features/auth/LoginPage'
import { useAppDispatch } from '@/store'
import { toast } from '@/store/uiSlice'
import { cn } from '@/lib/utils'

export const ONBOARDING_POLL_MS = 2000

/**
 * Onboarding wizard, driven entirely by the orchestrator's server-side status so that refresh / return visits
 * resume at the right step. Nothing is imported until the user explicitly confirms, and no application records
 * are ever created here (they only come from processed email).
 */
export default function OnboardingPage() {
  const initial = useOrchestrator()
  const [started, setStarted] = useState(false)
  const [editing, setEditing] = useState(false)
  const base = onboardingStep(initial, { started })
  const needsPoll = base === 'initializing' || base === 'connect' || base === 'progress'
  const { data, refetch } = useQuery<{ orchestrator: Orchestrator | null }>(ORCHESTRATOR_DETAIL, {
    variables: { id: initial.id }, pollInterval: needsPoll ? ONBOARDING_POLL_MS : 0,
  })
  const o = data?.orchestrator ?? initial
  const step = onboardingStep(o, { started })
  const [params, setParams] = useSearchParams()
  const dispatch = useAppDispatch()

  // return from the Gmail consent screen: ?connected=1 or ?auth_error=...
  useEffect(() => {
    if (params.get('connected')) dispatch(toast('success', 'Gmail connected (read-only).'))
    const err = authErrorMessage(params.get('auth_error'))
    if (err) dispatch(toast('error', err))
    if (params.has('connected') || params.has('auth_error')) {
      const p = new URLSearchParams(params); p.delete('connected'); p.delete('auth_error'); setParams(p, { replace: true })
      void refetch()
    }
  }, [params, setParams, dispatch, refetch])

  if (step === 'done') return <Navigate to={`/o/${o.id}/dashboard`} replace />
  const shown = editing && step === 'confirm' ? 'history' : step
  return (
    <div className="mx-auto max-w-2xl space-y-4">
      <Stepper step={shown} />
      {shown === 'initializing' && <Initializing name={o.name} />}
      {shown === 'connect' && <ConnectGmail o={o} onConnected={() => void refetch()} />}
      {shown === 'history' && <ChooseHistory o={o} onDone={() => { setEditing(false); void refetch() }} />}
      {shown === 'confirm' && <Confirm o={o} onEdit={() => setEditing(true)} onStarted={() => setStarted(true)} />}
      {(shown === 'progress' || shown === 'failed') && <Progress o={o} failed={shown === 'failed'} />}
    </div>
  )
}

const STEPS = [['connect', 'Connect Gmail'], ['history', 'Choose history'], ['confirm', 'Confirm'], ['progress', 'Import']] as const
function Stepper({ step }: { step: string }) {
  const idx = Math.max(0, STEPS.findIndex(([k]) => k === (step === 'initializing' ? 'connect' : step === 'failed' ? 'progress' : step)))
  return (
    <ol className="flex flex-wrap items-center gap-2 text-xs" aria-label="Setup progress">
      {STEPS.map(([k, label], i) => (
        <li key={k} aria-current={i === idx ? 'step' : undefined}
          className={cn('rounded-full border px-3 py-1 font-semibold', i < idx ? 'border-white/60 bg-white/90 text-good' : i === idx ? 'border-white bg-white text-ink' : 'border-white/40 bg-black/25 text-white')}>
          {i + 1}. {label}
        </li>
      ))}
    </ol>
  )
}

function Initializing({ name }: { name: string }) {
  return (
    <Card className="rounded-[18px]">
      <CardHeader><CardTitle className="text-2xl font-bold">Setting up {name}</CardTitle></CardHeader>
      <CardContent><div aria-live="polite"><Spinner label="Preparing your workspace… this only takes a moment." /></div></CardContent>
    </Card>
  )
}

function ConnectGmail({ o, onConnected }: { o: Orchestrator; onConnected: () => void }) {
  const [cfg, setCfg] = useState<{ devAuth: boolean; gmailProvider: string } | null>(null)
  const [email, setEmail] = useState('')
  const [busy, setBusy] = useState(false)
  const dispatch = useAppDispatch()
  useEffect(() => { fetch('/auth/config').then((r) => r.json()).then(setCfg).catch(() => setCfg(null)) }, [])
  const dev = !!cfg && cfg.devAuth && cfg.gmailProvider === 'fake'
  const reauth = o.status === 'NEEDS_REAUTH'

  const devConnect = async () => {
    setBusy(true)
    try {
      const r = await fetch('/auth/dev-connect', { method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ email }) })
      if (!r.ok) throw new Error('Dev mailbox connect is unavailable')
      dispatch(toast('success', 'Dev mailbox connected.'))
      onConnected()
    } catch (e) { dispatch(toast('error', errorText(e))) } finally { setBusy(false) }
  }
  return (
    <Card className="rounded-[18px]">
      <CardHeader><CardTitle className="text-2xl font-bold">{reauth ? 'Reconnect Gmail' : 'Connect your Gmail account'}</CardTitle></CardHeader>
      <CardContent className="space-y-4 text-sm">
        {reauth && <p role="alert" className="rounded bg-critical-soft p-2 text-critical">Gmail authorization expired or was revoked. Reconnect to continue.</p>}
        <div className="flex gap-3 rounded-md bg-muted p-3">
          <ShieldCheck className="mt-0.5 h-5 w-5 shrink-0 text-good" aria-hidden />
          <div className="space-y-1">
            <p className="font-medium">Read-only access</p>
            <p className="text-muted-foreground">OrchHub asks Google for <code>gmail.readonly</code> only. It can read job-related email to keep your applications up to date,
              and can never send, modify, label, delete or mark mail as read. Signing in with Google did not give any mailbox access; this is a separate, explicit consent.</p>
          </div>
        </div>
        <Button asChild><a href={gmailConnectUrl(o.id)}>{reauth ? 'Reconnect Gmail' : 'Connect Gmail (read-only)'}</a></Button>
        {dev && (
          <div className="flex flex-wrap items-end gap-2 border-t border-border pt-3">
            <div><Label htmlFor="dev-mailbox">Development: fake mailbox for</Label>
              <Input id="dev-mailbox" type="email" placeholder="you@example.com" value={email} onChange={(e) => setEmail(e.target.value)} /></div>
            <Button variant="outline" onClick={devConnect} disabled={busy || !email.includes('@')}>Connect dev mailbox</Button>
          </div>
        )}
        <p className="text-xs text-muted-foreground" aria-live="polite">This page updates automatically once Gmail is connected.</p>
      </CardContent>
    </Card>
  )
}

function ChooseHistory({ o, onDone }: { o: Orchestrator; onDone: () => void }) {
  const [win, setWin] = useState<HistoryWindow>(o.historyWindow ?? DEFAULT_WINDOW)
  const needAccounts = !o.account
  const { data } = useQuery<{ integrations: Integration[] }>(INTEGRATIONS, { skip: !needAccounts })
  const usable = (data?.integrations ?? []).filter((a) => a.status === 'active')
  const [picked, setPicked] = useState('')
  const accountId = o.account?.id ?? (picked || usable[0]?.id || '')
  const [configure, { loading }] = useMutation(CONFIGURE_IMPORT)
  const dispatch = useAppDispatch()
  const submit = async () => {
    try { await configure({ variables: { orchestratorId: o.id, accountId, window: win } }); onDone() } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  return (
    <Card className="rounded-[18px]">
      <CardHeader><CardTitle className="text-2xl font-bold">How much email should we import?</CardTitle></CardHeader>
      <CardContent className="space-y-4 text-sm">
        {o.account
          ? <p>Gmail account: <strong>{o.account.email}</strong></p>
          : usable.length > 1 && (
            <div><Label htmlFor="acct">Gmail account</Label>
              <Select id="acct" value={accountId} onChange={(e) => setPicked(e.target.value)}>{usable.map((a) => <option key={a.id} value={a.id}>{a.email}</option>)}</Select></div>
          )}
        <fieldset className="space-y-2">
          <legend className="mb-1 text-xs font-medium text-muted-foreground">History to import</legend>
          {HISTORY_OPTIONS.map((opt) => (
            <label key={opt.value} className={cn('flex cursor-pointer items-start gap-3 rounded-[10px] border p-3', win === opt.value ? 'border-primary bg-brand-soft' : 'border-border bg-white hover:bg-muted')}>
              <input type="radio" name="history-window" className="mt-1 accent-[#12a085]" value={opt.value} checked={win === opt.value} onChange={() => setWin(opt.value)} />
              <span><span className="block font-medium">{opt.label}{opt.value === DEFAULT_WINDOW && <span className="ml-2 text-xs font-normal text-muted-foreground">(default)</span>}</span>
                <span className="text-xs text-muted-foreground">{opt.hint}</span></span>
            </label>
          ))}
        </fieldset>
        <p className="text-xs text-muted-foreground">Nothing is imported yet. You will confirm on the next screen.</p>
        <Button onClick={submit} disabled={!accountId || loading}>{loading ? 'Saving…' : 'Continue'}</Button>
      </CardContent>
    </Card>
  )
}

function Confirm({ o, onEdit, onStarted }: { o: Orchestrator; onEdit: () => void; onStarted: () => void }) {
  const [start, { loading }] = useMutation(START_TRACKING, { refetchQueries: ['Orchestrators'] })
  const dispatch = useAppDispatch()
  const confirm = async () => {
    try { await start({ variables: { orchestratorId: o.id } }); onStarted() } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  const fromNow = o.historyWindow === 'FROM_NOW'
  return (
    <Card className="rounded-[18px]">
      <CardHeader><CardTitle className="text-2xl font-bold">Ready to start tracking</CardTitle></CardHeader>
      <CardContent className="space-y-4 text-sm">
        <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
          <dt className="text-muted-foreground">Gmail account</dt><dd>{o.account?.email ?? '—'} <span className="text-xs text-muted-foreground">(read-only)</span></dd>
          <dt className="text-muted-foreground">History</dt><dd>{windowLabel(o.historyWindow)}</dd>
        </dl>
        <p className="text-muted-foreground">
          {fromNow
            ? 'OrchHub will not import older email. It will start from this moment and keep tracking new job-related email in the background.'
            : 'OrchHub will import job-related email from that period, then keep tracking new email in the background, even when this page is closed.'}
        </p>
        <div className="flex gap-2">
          <Button onClick={confirm} disabled={loading}>{loading ? 'Starting…' : 'Confirm and start tracking'}</Button>
          <Button variant="outline" onClick={onEdit} disabled={loading}>Change settings</Button>
        </div>
      </CardContent>
    </Card>
  )
}

function Progress({ o, failed }: { o: Orchestrator; failed: boolean }) {
  const ex = o.latestExecution
  const [retry, { loading }] = useMutation(TRIGGER_SYNC, { refetchQueries: ['Orchestrator'] })
  const dispatch = useAppDispatch()
  return (
    <Card className="rounded-[18px]">
      <CardHeader><CardTitle className="flex items-center gap-2 text-base">
        {failed ? <><AlertTriangle className="h-5 w-5 text-critical" aria-hidden />The first import did not finish</> : <><Loader2 className="h-5 w-5 animate-spin text-primary-dark" aria-hidden />Importing your email</>}</CardTitle></CardHeader>
      <CardContent className="space-y-4 text-[13px]">
        {failed && (
          <div role="alert" className="space-y-1 rounded-xl border border-[#f3c9c7] bg-critical-soft p-3 text-critical">
            <p className="font-semibold">{failureHint(ex?.error)}</p>
            {ex?.error && <p className="text-xs">Details: {ex.error}</p>}
          </div>
        )}
        {ex ? <ExecutionProgress ex={ex} reviewHref={`/o/${o.id}/review`} /> : <p className="text-muted-foreground" aria-live="polite">Starting…</p>}
        {!failed && <p className="flex items-center gap-1.5 text-xs text-muted-foreground"><CheckCircle2 className="h-3.5 w-3.5" aria-hidden />You can leave this page; tracking continues in the background.</p>}
        <div className="flex gap-2">
          {failed && <Button disabled={loading} onClick={async () => { try { await retry({ variables: { orchestratorId: o.id } }) } catch (e) { dispatch(toast('error', errorText(e))) } }}>Try again</Button>}
          <Button variant="outline" asChild><Link to={`/o/${o.id}/dashboard`}>Go to dashboard</Link></Button>
        </div>
      </CardContent>
    </Card>
  )
}
