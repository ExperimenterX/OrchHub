import { useQuery } from '@apollo/client'
import { Navigate } from 'react-router-dom'
import { ORCHESTRATORS } from '@/lib/queries'
import { decideLanding } from '@/lib/routing'
import type { Orchestrator } from '@/lib/types'
import { ErrorNote, Spinner } from '@/components/Spinner'

/** "/" — after login retrieve the user's orchestrators and route: new user -> workspace cards; existing -> their workspace. */
export default function Landing() {
  const { data, loading, error, refetch } = useQuery<{ orchestrators: Orchestrator[] }>(ORCHESTRATORS)
  if (loading && !data) return <Spinner label="Loading your workspace…" />
  if (!data) return <ErrorNote message={`Could not load your orchestrators: ${error?.message ?? 'unknown error'}`} onRetry={() => refetch()} />
  return <Navigate to={decideLanding(data.orchestrators)} replace />
}
