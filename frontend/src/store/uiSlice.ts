import { createSlice, type PayloadAction } from '@reduxjs/toolkit'

export interface Toast { id: number; kind: 'info' | 'error' | 'success'; text: string }
let n = 0

// Client-only UI state: toasts, which application's drawer is open, the mobile sidebar.
const slice = createSlice({
  name: 'ui',
  initialState: { toasts: [] as Toast[], selectedApplicationId: null as string | null, sidebarOpen: false },
  reducers: {
    toast: { reducer(s, a: PayloadAction<Toast>) { s.toasts.push(a.payload) },
      prepare(kind: Toast['kind'], text: string) { return { payload: { id: ++n, kind, text } } } },
    dismissToast(s, a: PayloadAction<number>) { s.toasts = s.toasts.filter((t) => t.id !== a.payload) },
    selectApplication(s, a: PayloadAction<string | null>) { s.selectedApplicationId = a.payload },
    setSidebar(s, a: PayloadAction<boolean>) { s.sidebarOpen = a.payload },
  },
})
export const { toast, dismissToast, selectApplication, setSidebar } = slice.actions
export default slice.reducer
