import { useMutation, useQuery } from '@apollo/client'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { DELETE_MY_DATA, DISABLE, ME, ORCHESTRATORS, UPDATE_SCHEDULE } from '@/lib/queries'
import { ORCH_STATUS_LABEL } from '@/lib/orch'
import { errorText } from '@/lib/errors'
import type { Orchestrator, User } from '@/lib/types'
import { apollo } from '@/lib/apollo'
import { useAppDispatch } from '@/store'
import { toast } from '@/store/uiSlice'

const INTERVALS = [5, 15, 30, 60, 360, 1440]
const label = (m: number) => (m >= 60 ? `${m / 60} h` : `${m} min`)

export default function SettingsPage() {
  const me = useQuery<{ me: User }>(ME)
  const orchs = useQuery<{ orchestrators: Orchestrator[] }>(ORCHESTRATORS)
  const [del] = useMutation(DELETE_MY_DATA)
  const dispatch = useAppDispatch()
  return (
    <div className="max-w-3xl space-y-6">
      <h1 className="text-xl font-bold">Settings</h1>
      <Card>
        <CardHeader><CardTitle>Profile</CardTitle></CardHeader>
        <CardContent className="text-sm">
          {me.data?.me ? <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
            {me.data.me.displayName && <><dt className="text-muted-foreground">Name</dt><dd>{me.data.me.displayName}</dd></>}
            <dt className="text-muted-foreground">Email</dt><dd>{me.data.me.email}</dd></dl> : <Spinner />}
        </CardContent>
      </Card>
      {orchs.error && !orchs.data && <ErrorNote message={orchs.error.message} onRetry={() => orchs.refetch()} />}
      {orchs.data?.orchestrators.filter((o) => o.onboardingComplete).map((o) => <OrchestratorSettings key={o.id} o={o} />)}
      <Card className="border-[#f3c9c7]">
        <CardHeader><CardTitle>Delete all my data</CardTitle></CardHeader>
        <CardContent className="space-y-2 text-sm">
          <p className="text-muted-foreground">Erases your account, sessions, connected accounts, applications, tasks and history from OrchHub. This cannot be undone.</p>
          <Button variant="destructive" onClick={async () => {
            if (!window.confirm('Delete ALL your OrchHub data permanently?')) return
            try { await del(); await apollo.clearStore(); window.location.href = '/login' } catch (e) { dispatch(toast('error', errorText(e))) }
          }}>Delete everything</Button>
        </CardContent>
      </Card>
    </div>
  )
}

function OrchestratorSettings({ o }: { o: Orchestrator }) {
  const dispatch = useAppDispatch()
  const refetchQ = { refetchQueries: ['Orchestrators', 'Orchestrator'] }
  const [save] = useMutation(UPDATE_SCHEDULE, refetchQ)
  const [disable] = useMutation(DISABLE, refetchQ)
  const run = async (fn: () => Promise<unknown>, ok: string) => { try { await fn(); dispatch(toast('success', ok)) } catch (e) { dispatch(toast('error', errorText(e))) } }
  const cur = o.schedule.intervalMinutes
  return (
    <Card>
      <CardHeader><CardTitle>{o.name} <span className="text-xs font-normal text-muted-foreground">· {ORCH_STATUS_LABEL[o.status]}</span></CardTitle></CardHeader>
      <CardContent className="space-y-3 text-sm">
        <div className="max-w-xs">
          <label htmlFor={`int-${o.id}`} className="mb-1 block text-xs font-medium">Check for new mail every</label>
          <select id={`int-${o.id}`} className="h-9 w-full rounded-md border border-border bg-white px-2" value={cur}
            onChange={(e) => run(() => save({ variables: { id: o.id, intervalMinutes: Number(e.target.value) } }), 'Schedule updated')}>
            {!INTERVALS.includes(cur) && <option value={cur}>{label(cur)}</option>}
            {INTERVALS.map((m) => <option key={m} value={m}>{label(m)}</option>)}
          </select>
        </div>
        <Button variant="destructive" size="sm" disabled={o.status === 'DISABLED'}
          onClick={() => window.confirm('Disable this orchestrator? Existing data is kept.') && run(() => disable({ variables: { id: o.id } }), 'Orchestrator disabled')}>Disable orchestrator</Button>
      </CardContent>
    </Card>
  )
}
