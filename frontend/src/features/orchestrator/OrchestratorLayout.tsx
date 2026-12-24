import { createContext, useContext } from 'react'
import { useQuery } from '@apollo/client'
import { Link, Navigate, Outlet, useParams } from 'react-router-dom'
import { ORCHESTRATOR_DETAIL } from '@/lib/queries'
import type { Orchestrator } from '@/lib/types'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { ApplicationDrawer } from '@/features/applications/ApplicationDrawer'

const Ctx = createContext<Orchestrator | null>(null)
export const OrchestratorProvider = Ctx.Provider
export function useOrchestrator(): Orchestrator {
  const o = useContext(Ctx)
  if (!o) throw new Error('useOrchestrator must be used under OrchestratorLayout')
  return o
}

/** /o/:id — loads the orchestrator; unknown ids (or other users' ids: the server returns null) get a clear dead end. */
export default function OrchestratorLayout() {
  const { id = '' } = useParams()
  const { data, loading, error, refetch } = useQuery<{ orchestrator: Orchestrator | null }>(ORCHESTRATOR_DETAIL, { variables: { id } })
  const o = data?.orchestrator
  if (loading && !data) return <Spinner />
  if (!data) return <ErrorNote message={`Could not load this orchestrator: ${error?.message ?? 'unknown error'}`} onRetry={() => refetch()} />
  if (!o) {
    return (
      <div role="alert" className="rounded-xl border border-border bg-white p-8 text-center text-sm">
        <p className="font-medium">This orchestrator does not exist.</p>
        <Link className="mt-2 inline-block text-primary-dark hover:underline" to="/workspace">Back to the workspace</Link>
      </div>
    )
  }
  return <OrchestratorProvider value={o}><Outlet /></OrchestratorProvider>
}

/** Onboarding happens once: anything that needs a tracked workspace sends unfinished users back to it. */
export function RequireOnboarded() {
  const o = useOrchestrator()
  if (!o.onboardingComplete) return <Navigate to={`/o/${o.id}/onboarding`} replace />
  return (<><Outlet /><ApplicationDrawer /></>)
}
