import { Loader2 } from 'lucide-react'
import { cn } from '@/lib/utils'

export function Spinner({ label, className }: { label?: string; className?: string }) {
  return (
    <div role="status" className={cn('flex items-center gap-2 text-sm text-muted-foreground', className)}>
      <Loader2 className="h-4 w-4 animate-spin" aria-hidden />{label ?? 'Loading…'}
    </div>
  )
}

export function ErrorNote({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <div role="alert" className="rounded-xl border border-[#f3c9c7] bg-critical-soft p-3 text-[13px] text-critical">
      {message}{onRetry && <button className="ml-2 underline" onClick={onRetry}>Retry</button>}
    </div>
  )
}
