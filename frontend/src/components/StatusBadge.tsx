import { Badge } from '@/components/ui/badge'
import { STATUS_LABEL, STATUS_TONE, isStatus, stageDetail } from '@/lib/status'
import { cn } from '@/lib/utils'

/** Status pill; interview round / type are shown beside it (they are not separate statuses). */
export function StatusBadge({ status, round, type }: { status: string; round?: number | null; type?: string | null }) {
  const known = isStatus(status)
  const detail = stageDetail(round, type)
  return (
    <span className="inline-flex flex-col items-start gap-0.5">
      <Badge className={cn(known ? STATUS_TONE[status] : 'bg-[#e8ecf1] text-ink-soft')}>{known ? STATUS_LABEL[status] : status}</Badge>
      {detail && <span className="text-[11px] capitalize text-muted-foreground">{detail}</span>}
    </span>
  )
}
