export function fmtDate(iso?: string | null): string {
  if (!iso) return '—'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return '—'
  return d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' })
}

export function fmtDateTime(iso?: string | null): string {
  if (!iso) return '—'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return '—'
  return d.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' })
}

export function fmtRelative(iso?: string | null, now = Date.now()): string {
  if (!iso) return 'never'
  const diff = now - new Date(iso).getTime()
  const abs = Math.abs(diff)
  const units: [number, string][] = [[86400000, 'd'], [3600000, 'h'], [60000, 'm']]
  for (const [ms, u] of units) {
    if (abs >= ms) {
      const n = Math.floor(abs / ms)
      return diff >= 0 ? `${n}${u} ago` : `in ${n}${u}`
    }
  }
  return 'just now'
}

/** yyyy-mm-dd (from <input type=date>) -> ISO start / end of that UTC day. */
export function dayStart(d: string): string | undefined {
  return d ? `${d}T00:00:00Z` : undefined
}
export function dayEnd(d: string): string | undefined {
  return d ? `${d}T23:59:59Z` : undefined
}

export function toDateInput(iso?: string | null): string {
  return iso ? iso.slice(0, 10) : ''
}
