import { useEffect, useRef, useState } from 'react'
import { ChevronDown } from 'lucide-react'
import { cn } from '@/lib/utils'

/** Checkbox dropdown for multi-status selection. */
export function MultiSelect({ label, options, value, onToggle, className }: {
  label: string
  options: { value: string; label: string }[]
  value: string[]
  onToggle: (v: string) => void
  className?: string
}) {
  const [open, setOpen] = useState(false)
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const h = (e: MouseEvent) => { if (!ref.current?.contains(e.target as Node)) setOpen(false) }
    document.addEventListener('mousedown', h)
    return () => document.removeEventListener('mousedown', h)
  }, [])
  return (
    <div ref={ref} className={cn('relative', className)}>
      <button type="button" aria-haspopup="listbox" aria-expanded={open} onClick={() => setOpen((o) => !o)}
        className="flex h-9 items-center gap-2 rounded-md border border-border bg-white px-3 text-sm hover:bg-muted">
        {label}{value.length > 0 && <span className="rounded-full bg-primary px-1.5 text-xs text-white">{value.length}</span>}
        <ChevronDown className="h-4 w-4" />
      </button>
      {open && (
        <div role="listbox" className="absolute z-30 mt-1 w-56 rounded-md border border-border bg-white p-1 shadow-lg">
          {options.map((o) => (
            <label key={o.value} className="flex cursor-pointer items-center gap-2 rounded px-2 py-1.5 text-sm hover:bg-muted">
              <input type="checkbox" checked={value.includes(o.value)} onChange={() => onToggle(o.value)} />
              {o.label}
            </label>
          ))}
        </div>
      )}
    </div>
  )
}
