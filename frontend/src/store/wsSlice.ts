import { createSlice, type PayloadAction } from '@reduxjs/toolkit'

export type WsStatus = 'idle' | 'connecting' | 'open' | 'reconnecting' | 'closed'

// Connection state only. Application data never lives in Redux (Apollo cache is the single copy).
const slice = createSlice({
  name: 'ws',
  initialState: { status: 'idle' as WsStatus, lastEventId: 0, lastEventAt: 0, attempts: 0 },
  reducers: {
    status(s, a: PayloadAction<WsStatus>) { s.status = a.payload; if (a.payload === 'open') s.attempts = 0 },
    attempt(s) { s.attempts += 1 },
    event(s, a: PayloadAction<number>) { s.lastEventId = Math.max(s.lastEventId, a.payload); s.lastEventAt = Date.now() },
  },
})
export const wsActions = slice.actions
export default slice.reducer
