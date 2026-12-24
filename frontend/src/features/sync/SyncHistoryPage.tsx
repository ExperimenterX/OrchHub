import { useQuery } from '@apollo/client'
import { ORCHESTRATOR_DETAIL } from '@/lib/queries'
import type { Orchestrator } from '@/lib/types'
import { fmtDateTime } from '@/lib/format'
import { Spinner } from '@/components/Spinner'
import { useOrchestrator } from '@/features/orchestrator/OrchestratorLayout'

const HEAD = ['Started', 'Type', 'Status', 'Found', 'Processed', 'Relevant', 'Created', 'Updated', 'Dupes skipped', 'Failed']

export default function SyncHistoryPage() {
  const o = useOrchestrator()
  const { data } = useQuery<{ orchestrator: Orchestrator | null }>(ORCHESTRATOR_DETAIL, { variables: { id: o.id } })
  const runs = data?.orchestrator?.recentExecutions ?? o.recentExecutions
  return (
    <div className="space-y-3">
      <h1 className="text-xl font-bold">Synchronization history</h1>
      {!runs && <Spinner />}
      {runs && runs.length === 0 && <p className="rounded-xl border border-dashed border-border bg-white p-8 text-center text-sm text-muted-foreground">No synchronizations yet.</p>}
      {runs && runs.length > 0 && (
        <div className="overflow-x-auto rounded-xl border border-border bg-white">
          <table className="w-full min-w-[720px] text-left text-xs">
            <thead className="bg-muted/60 text-muted-foreground"><tr>{HEAD.map((h) => <th key={h} className="px-3 py-2 font-medium">{h}</th>)}</tr></thead>
            <tbody>
              {runs.map((s) => (
                <tr key={s.id} className="border-t border-border">
                  <td className="px-3 py-2">{fmtDateTime(s.startedAt ?? s.createdAt)}</td><td className="px-3 py-2">{s.kind}</td>
                  <td className="px-3 py-2">{s.status}{s.error && <span className="block text-critical">{s.error}</span>}</td>
                  <td className="px-3 py-2">{s.discovered}</td><td className="px-3 py-2">{s.processed}</td><td className="px-3 py-2">{s.relevant}</td>
                  <td className="px-3 py-2">{s.applicationsCreated}</td><td className="px-3 py-2">{s.applicationsUpdated}</td>
                  <td className="px-3 py-2">{s.duplicatesSkipped}</td><td className="px-3 py-2">{s.failed}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
