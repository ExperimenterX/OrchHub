import { cn } from '@/lib/utils'

/** 12px radius, 1px #e1e6ef border, 18px padding (CardHeader/CardContent carry the padding). */
export const Card = ({ className, ...p }: React.HTMLAttributes<HTMLDivElement>) => (
  <div className={cn('rounded-xl border border-border bg-surface', className)} style={{ background: 'var(--surface)' }} {...p} />
)
export const CardHeader = ({ className, ...p }: React.HTMLAttributes<HTMLDivElement>) => <div className={cn('px-[18px] pb-1 pt-[18px]', className)} {...p} />
export const CardTitle = ({ className, ...p }: React.HTMLAttributes<HTMLHeadingElement>) => <h3 className={cn('text-[15px] font-bold', className)} {...p} />
export const CardContent = ({ className, ...p }: React.HTMLAttributes<HTMLDivElement>) => <div className={cn('px-[18px] pb-[18px] pt-2', className)} {...p} />
