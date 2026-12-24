import { useMutation, useQuery } from '@apollo/client'
import { REVIEW_ITEMS, RESOLVE_REVIEW } from '@/lib/queries'
import type { ReviewItem } from '@/lib/types'
import { Button } from '@/components/ui/button'
import { StatusBadge } from '@/components/StatusBadge'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { fmtDate } from '@/lib/format'
import { STATUS_LABEL } from '@/lib/status'
import { errorText } from '@/lib/errors'
import { useOrchestrator } from '@/features/orchestrator/OrchestratorLayout'
import { useAppDispatch } from '@/store'
import { selectApplication, toast } from '@/store/uiSlice'

const KIND: Record<string, string> = {
  ambiguous_match: 'Could belong to more than one application',
  low_confidence: 'Low confidence — please check',
  conflicting_information: 'Conflicts with what is already recorded',
}

/** Uncertain matches are never merged silently; the user decides here. */
export default function ReviewPage() {
  const o = useOrchestrator()
  const { data, loading, error, refetch } = useQuery<{ reviewItems: ReviewItem[] }>(REVIEW_ITEMS, { variables: { orchestratorId: o.id } })
  const [resolve, { loading: busy }] = useMutation(RESOLVE_REVIEW, { refetchQueries: ['ReviewItems', 'Applications', 'ApplicationSummary'] })
  const dispatch = useAppDispatch()
  const act = async (id: string, action: 'LINK' | 'CREATE' | 'DISMISS', applicationId?: string) => {
    try { await resolve({ variables: { id, action, applicationId } }) } catch (e) { dispatch(toast('error', errorText(e))) }
  }
  const items = data?.reviewItems ?? []
  return (
    <div className="space-y-3">
      <h1 className="text-xl font-bold">Review queue</h1>
      {loading && !data && <Spinner />}
      {error && !data && <ErrorNote message={error.message} onRetry={() => refetch()} />}
      {data && items.length === 0 && <p className="rounded-xl border border-dashed border-border bg-white p-8 text-center text-sm text-muted-foreground">Nothing needs your review.</p>}
      {items.map((it) => (
        <div key={it.id} className="space-y-2 rounded-xl border border-border bg-white p-4 text-sm">
          <div className="section-label !text-warning">{KIND[it.kind] ?? it.kind}</div>
          <div><span className="font-medium">{it.source?.subject || '(no subject)'}</span>{' '}
            <span className="text-muted-foreground">— {it.source?.account} · {fmtDate(it.source?.receivedAt ?? it.createdAt)}</span></div>
          <p className="text-muted-foreground">{it.reason}</p>
          {(it.proposedCompany || it.proposedStatus) && (
            <div className="text-muted-foreground">Proposed: {it.proposedCompany ?? 'unknown company'}{it.proposedRole ? ` · ${it.proposedRole}` : ''}{it.proposedStatus ? ` · ${STATUS_LABEL[it.proposedStatus]}` : ''}</div>
          )}
          <div className="flex flex-wrap items-center gap-2">
            {it.candidates.map((c) => (
              <span key={c.id} className="inline-flex items-center gap-1">
                <Button size="sm" variant="outline" disabled={busy} onClick={() => act(it.id, 'LINK', c.id)}>
                  Link to: {c.company}{c.role ? ` — ${c.role}` : ''}
                </Button>
                <StatusBadge status={c.status} round={c.interviewRound} type={c.interviewType} />
                <button className="text-xs text-primary-dark hover:underline" onClick={() => dispatch(selectApplication(c.id))}>details</button>
              </span>
            ))}
            {it.proposedCompany && <Button size="sm" disabled={busy} onClick={() => act(it.id, 'CREATE')}>Create new application</Button>}
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => act(it.id, 'DISMISS')}>Dismiss</Button>
          </div>
        </div>
      ))}
    </div>
  )
}
