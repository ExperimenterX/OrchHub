import { ApolloError } from '@apollo/client'

type AnyErr = unknown

function codes(err: AnyErr): string[] {
  const e = err as ApolloError | undefined
  const out: string[] = []
  e?.graphQLErrors?.forEach((g) => { const c = g.extensions?.code; if (typeof c === 'string') out.push(c) })
  return out
}
const text = (err: AnyErr) => String((err as Error | undefined)?.message ?? '').toLowerCase()

/** The mutation was rejected because someone else (sync, another tab) changed the record first. */
export function isVersionConflict(err: AnyErr): boolean {
  if (codes(err).includes('VERSION_CONFLICT')) return true
  const m = text(err)
  return m.includes('version_conflict') || (m.includes('version') && (m.includes('conflict') || m.includes('mismatch') || m.includes('aborted')))
}

export function isUnauthenticated(err: AnyErr): boolean {
  return codes(err).includes('UNAUTHENTICATED') || text(err).includes('not authenticated')
}

export const errorText = (err: AnyErr) => (err as Error)?.message || 'Something went wrong'
