import { useOrchestrator } from '@/features/orchestrator/OrchestratorLayout'
import SyncStatusCard from './SyncStatusCard'
import { SummaryCards } from '@/features/applications/SummaryCards'
import DeadlinesPanel from './DeadlinesPanel'
import ApplicationsSection from './ApplicationsSection'

/** Job Application Tracking dashboard (not a Kanban board: a server-paginated table is the primary view). */
export default function DashboardPage() {
  const o = useOrchestrator()
  return (
    <div className="space-y-4">
      <h1 className="text-[20px] font-bold">{o.name}</h1>
      <SyncStatusCard o={o} />
      <SummaryCards orchestratorId={o.id} />
      <div className="grid grid-cols-[minmax(0,1fr)] gap-4 xl:grid-cols-[minmax(0,1fr)_320px]">
        <ApplicationsSection orchestratorId={o.id} />
        <div className="order-first xl:order-last"><DeadlinesPanel orchestratorId={o.id} /></div>
      </div>
    </div>
  )
}
