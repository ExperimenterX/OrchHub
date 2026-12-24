import { useCallback, useEffect, useMemo } from 'react'
import { useQuery } from '@apollo/client'
import { useSearchParams } from 'react-router-dom'
import { APPLICATIONS, INTEGRATIONS } from '@/lib/queries'
import type { AppRow, Integration } from '@/lib/types'
import { useAppDispatch, useAppSelector } from '@/store'
import { clearFilters, setPage, setPageSize, toVariables } from '@/store/filtersSlice'
import { selectApplication } from '@/store/uiSlice'
import { Button } from '@/components/ui/button'
import { ErrorNote } from '@/components/Spinner'
import { FilterBar } from '@/features/applications/FilterBar'
import { ApplicationsTable } from '@/features/applications/ApplicationsTable'
import { Pagination } from '@/features/applications/Pagination'

interface Page { total: number; totalPages: number; page: number; pageSize: number; rows: AppRow[] }

/** Searchable, sortable, filterable, server-paginated table. Variables come from Redux; rows live only in Apollo. */
export default function ApplicationsSection({ orchestratorId }: { orchestratorId: string }) {
  const filters = useAppSelector((s) => s.filters)
  const dispatch = useAppDispatch()
  const accounts = useQuery<{ integrations: Integration[] }>(INTEGRATIONS)
  const variables = useMemo(() => ({ orchestratorId, ...toVariables(filters) }), [filters, orchestratorId])
  const { data, previousData, loading, error, refetch } = useQuery<{ applications: Page }>(APPLICATIONS, { variables, notifyOnNetworkStatusChange: true })
  const page = (data ?? previousData)?.applications
  const open = useCallback((id: string) => dispatch(selectApplication(id)), [dispatch])

  const [params, setParams] = useSearchParams()
  const deep = params.get('app')
  useEffect(() => {
    if (!deep) return
    dispatch(selectApplication(deep))
    const p = new URLSearchParams(params); p.delete('app'); setParams(p, { replace: true })
  }, [deep, params, setParams, dispatch])

  return (
    <div className="space-y-4">
      <FilterBar accounts={accounts.data?.integrations ?? []} />
      {error && !page && <ErrorNote message={`Could not load applications: ${error.message}`} onRetry={() => refetch()} />}
      {loading && !page && <div className="rounded-xl border border-border bg-white p-8 text-center text-sm text-muted-foreground">Loading applications…</div>}
      {page && page.total === 0 && !loading && (
        <div className="rounded-xl border border-dashed border-border bg-white p-10 text-center text-sm">
          No applications match. <Button variant="link" onClick={() => dispatch(clearFilters())}>Clear filters</Button>
          <p className="text-muted-foreground">Applications appear only when OrchHub finds a real job application in your email.</p>
        </div>
      )}
      {page && page.total > 0 && (
        <>
          <ApplicationsTable rows={page.rows} loading={loading} onOpen={open} />
          <Pagination page={page.page} pageSize={page.pageSize} total={page.total} totalPages={page.totalPages} disabled={loading}
            onPage={(p) => dispatch(setPage(p))} onPageSize={(n) => dispatch(setPageSize(n))} />
        </>
      )}
    </div>
  )
}
