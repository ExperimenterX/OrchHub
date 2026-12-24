import { useEffect } from 'react'
import { useQuery } from '@apollo/client'
import { Navigate, Outlet } from 'react-router-dom'
import { ME } from '@/lib/queries'
import { apollo } from '@/lib/apollo'
import { isUnauthenticated } from '@/lib/errors'
import { RealtimeClient } from '@/lib/ws'
import { useAppDispatch } from '@/store'
import { Spinner, ErrorNote } from '@/components/Spinner'

/** Requires a (backend-managed, cookie) session, and runs the realtime connection while signed in. */
export function AuthGate() {
  const { data, loading, error, refetch } = useQuery(ME, { fetchPolicy: 'network-only' })
  const dispatch = useAppDispatch()
  const signedIn = !!data?.me

  useEffect(() => {
    if (!signedIn) return
    const rt = new RealtimeClient({ client: apollo, dispatch })
    rt.start()
    return () => rt.stop()
  }, [signedIn, dispatch])

  if (loading) return <div className="p-8"><Spinner /></div>
  if (isUnauthenticated(error) || (!data?.me && !error)) return <Navigate to="/login" replace />
  if (!data?.me) return <div className="p-8"><ErrorNote message="Cannot reach the OrchHub server." onRetry={() => refetch()} /></div>
  return <Outlet />
}

export async function signOut() {
  await fetch('/auth/logout', { method: 'POST', credentials: 'same-origin' })
  await apollo.clearStore()
  window.location.href = '/login'
}
