// Application statuses (docs/graphql-schema.graphql: ApplicationStatus). No stage ordering is implied:
// applications may skip stages, and REJECTED is never inferred from inactivity.
export const STATUSES = [
  'APPLIED', 'ASSESSMENT', 'SCREENING', 'INTERVIEW', 'FINAL_INTERVIEW', 'OFFER', 'REJECTED', 'WITHDRAWN', 'ACCEPTED',
] as const
export type Status = (typeof STATUSES)[number]

export const STATUS_LABEL: Record<Status, string> = {
  APPLIED: 'Applied', ASSESSMENT: 'Assessment', SCREENING: 'Screening', INTERVIEW: 'Interview',
  FINAL_INTERVIEW: 'Final interview', OFFER: 'Offer', REJECTED: 'Rejected', WITHDRAWN: 'Withdrawn', ACCEPTED: 'Accepted',
}

export const STATUS_TONE: Record<Status, string> = {
  APPLIED: 'bg-[#eef2f6] text-ink-soft',
  ASSESSMENT: 'bg-warning-soft text-warning',
  SCREENING: 'bg-brand-soft text-primary-dark',
  INTERVIEW: 'bg-[#cdeee5] text-[#085a4b]',
  FINAL_INTERVIEW: 'bg-[#b9e8dc] text-[#064a3d]',
  OFFER: 'bg-good-soft text-good',
  REJECTED: 'bg-critical-soft text-critical',
  WITHDRAWN: 'bg-[#e8ecf1] text-ink-soft',
  ACCEPTED: 'bg-[#cfeedb] text-[#0f4f2b]',
}

/** Statuses hidden by the "hide closed" toggle. Records are never deleted. */
export const CLOSED_STATUSES: Status[] = ['REJECTED', 'WITHDRAWN', 'ACCEPTED']

export function isStatus(s: string): s is Status {
  return (STATUSES as readonly string[]).includes(s)
}

/** "Round 2 · technical" — interview round and type are separate from the status. */
export function stageDetail(round?: number | null, type?: string | null): string {
  const parts: string[] = []
  if (round && round > 0) parts.push(`Round ${round}`)
  if (type) parts.push(type.replace(/_/g, ' '))
  return parts.join(' · ')
}
