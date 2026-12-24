import { useState } from 'react'
import { useMutation, useQuery } from '@apollo/client'
import { ShieldCheck } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { DISCONNECT_INTEGRATION, INTEGRATIONS } from '@/lib/queries'
import { gmailConnectUrl } from '@/lib/orch'
import { fmtRelative } from '@/lib/format'
import { errorText } from '@/lib/errors'
import type { Integration } from '@/lib/types'
import { useAppDispatch } from '@/store'
import { toast } from '@/store/uiSlice'

export default function IntegrationsPage() {
  const { data, loading, error, refetch } = useQuery<{ integrations: Integration[] }>(INTEGRATIONS)
  return (
    <div className="space-y-4">
      <h1 className="text-xl font-bold">Integrations</h1>
      <p className="text-sm text-muted-foreground">Accounts OrchHub reads from. Access is read-only; tokens are encrypted and never leave the server.</p>
      {loading && !data && <Spinner />}
      {error && !data && <ErrorNote message={error.message} onRetry={() => refetch()} />}
      {data && data.integrations.length === 0 && <p className="rounded-xl border border-dashed border-border bg-white p-8 text-center text-sm text-muted-foreground">No accounts connected yet. Connect one when you set up an orchestrator.</p>}
      {data?.integrations.map((a) => <AccountCard key={a.id} a={a} />)}
    </div>
  )
}

function AccountCard({ a }: { a: Integration }) {
  const [del, setDel] = useState(false)
  const dispatch = useAppDispatch()
  const [disconnect, { loading }] = useMutation(DISCONNECT_INTEGRATION, { refetchQueries: ['Integrations', 'Orchestrators', 'Orchestrator'] })
  const go = async () => {
    if (!window.confirm(`Disconnect ${a.email}? Stored tokens are erased.${del ? ' Applications imported from this account are deleted too.' : ''}`)) return
    try { await disconnect({ variables: { accountId: a.id, deleteData: del } }); dispatch(toast('success', 'Account disconnected')) } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  const tone = a.status === 'active' ? 'bg-good-soft text-good' : a.status === 'disconnected' ? 'bg-[#e8ecf1] text-ink-soft' : 'bg-critical-soft text-critical'
  return (
    <Card>
      <CardHeader className="flex-row flex-wrap items-center gap-3">
        <CardTitle>{a.email}</CardTitle><span className="text-xs capitalize text-muted-foreground">{a.provider}</span>
        <Badge className={tone}>{a.status}</Badge>
        {a.readOnly && <Badge className="bg-brand-soft text-primary-dark"><ShieldCheck className="mr-1 h-3 w-3" aria-hidden />Read-only</Badge>}
      </CardHeader>
      <CardContent className="flex flex-wrap items-center gap-3 text-sm">
        <span className="text-muted-foreground">Last synced {fmtRelative(a.lastSyncedAt)}</span>
        {(a.needsReauth || a.status === 'expired' || a.status === 'revoked') && <Button size="sm" asChild><a href={gmailConnectUrl()}>Reauthorize</a></Button>}
        <label className="ml-auto flex items-center gap-1 text-xs"><input type="checkbox" checked={del} onChange={(e) => setDel(e.target.checked)} />also delete imported data</label>
        <Button size="sm" variant="outline" disabled={loading || a.status === 'disconnected'} onClick={go}>Disconnect</Button>
      </CardContent>
    </Card>
  )
}
