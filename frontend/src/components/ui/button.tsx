import * as React from 'react'
import { Slot } from '@radix-ui/react-slot'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from '@/lib/utils'

/** 7px radius, 10x14 padding, 13px text. Primary = teal with dark green text; secondary = soft teal; ghost = transparent. */
const buttonVariants = cva(
  'inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-[7px] text-[13px] font-semibold transition-colors disabled:pointer-events-none disabled:opacity-50',
  {
    variants: {
      variant: {
        default: 'bg-primary text-primary-foreground hover:bg-primary-hover',
        secondary: 'bg-brand-soft text-primary-dark hover:bg-[#d3efe8]',
        outline: 'border border-[#cbd5e1] bg-white text-foreground hover:bg-brand-soft',
        ghost: 'bg-transparent text-primary-dark hover:bg-brand-soft',
        destructive: 'bg-critical text-white hover:bg-[#8a1f1c]',
        link: 'text-primary-dark underline-offset-4 hover:underline',
      },
      size: { default: 'px-3.5 py-2.5', sm: 'px-2.5 py-1.5 text-xs', icon: 'h-8 w-8' },
    },
    defaultVariants: { variant: 'default', size: 'default' },
  },
)

export interface ButtonProps extends React.ButtonHTMLAttributes<HTMLButtonElement>, VariantProps<typeof buttonVariants> {
  asChild?: boolean
}

export const Button = React.forwardRef<HTMLButtonElement, ButtonProps>(({ className, variant, size, asChild, ...props }, ref) => {
  const Comp = asChild ? Slot : 'button'
  return <Comp ref={ref} className={cn(buttonVariants({ variant, size }), className)} {...props} />
})
Button.displayName = 'Button'
