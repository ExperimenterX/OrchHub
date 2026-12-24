import { useEffect } from 'react'
import { useAppDispatch, useAppSelector } from '@/store'
import { dismissToast } from '@/store/uiSlice'
import { cn } from '@/lib/utils'

export function Toasts() {
  const toasts = useAppSelector((s) => s.ui.toasts)
  const dispatch = useAppDispatch()
  useEffect(() => {
    const timers = toasts.map((t) => setTimeout(() => dispatch(dismissToast(t.id)), 5000))
    return () => timers.forEach(clearTimeout)
  }, [toasts, dispatch])
  return (
    <div className="fixed bottom-4 right-4 z-[60] flex flex-col gap-2" role="status" aria-live="polite">
      {toasts.map((t) => (
        <div key={t.id} className={cn('rounded-[10px] border px-4 py-2.5 text-[13px] shadow-toast',
          t.kind === 'error' ? 'border-[#f3c9c7] bg-critical-soft text-critical' : t.kind === 'success' ? 'border-[#bfe3cd] bg-good-soft text-good' : 'border-border bg-white')}>
          {t.text}
        </div>
      ))}
    </div>
  )
}
