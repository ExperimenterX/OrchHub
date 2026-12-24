import { cn } from '@/lib/utils'

/** Compact 12px chip; callers pass a semantic soft background + matching text colour. */
export function Badge({ className, ...p }: React.HTMLAttributes<HTMLSpanElement>) {
  return <span className={cn('inline-flex items-center rounded-full px-2 py-0.5 text-xs font-semibold', className)} {...p} />
}
