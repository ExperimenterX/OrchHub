import * as Dialog from '@radix-ui/react-dialog'
import { X } from 'lucide-react'
import { cn } from '@/lib/utils'

export function Sheet({ open, onOpenChange, title, children, className }: {
  open: boolean; onOpenChange: (o: boolean) => void; title: string; children: React.ReactNode; className?: string
}) {
  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-[rgb(10_20_30/45%)]" />
        <Dialog.Content
          aria-describedby={undefined}
          className={cn('fixed right-0 top-0 z-50 flex h-full w-full max-w-2xl flex-col overflow-y-auto bg-white shadow-dialog', className)}
        >
          <div className="sticky top-0 z-10 flex items-center justify-between border-b border-border bg-white px-5 py-3">
            <Dialog.Title className="truncate text-base font-bold">{title}</Dialog.Title>
            <Dialog.Close className="rounded p-1 hover:bg-muted" aria-label="Close"><X className="h-5 w-5" /></Dialog.Close>
          </div>
          <div className="p-5">{children}</div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}
