import { useState } from 'react'
import { isQuiet } from './talks'
import type { Connection, ServerEvent } from './types'

interface Seen {
  events: ServerEvent[]
  connections: Connection[]
  startedAt: number | undefined
}

/**
 * 커서가 목록이나 브로커 안쪽에 있는 동안 고정 - 읽거나 누르려는 자리가 새 요청에 밀리지 않게
 *
 * @returns seen 은 화면에 보일 것, waiting 은 고정하는 동안 온 새 소식 수, hold 는 고정할 구역에 다는 속성
 */
export function useHeld(events: ServerEvent[], connections: Connection[], startedAt: number | undefined) {
  const [held, setHeld] = useState<Seen | null>(null)
  const now: Seen = { events, connections, startedAt }
  // 브로커가 재시작하면 순번도 처음부터 - 예전 고정은 무효
  const seen = held?.startedAt === startedAt && held ? held : now
  const last = seen.events[seen.events.length - 1]?.seq ?? 0
  return {
    seen,
    waiting: events.filter((event) => event.seq > last && !isQuiet(event)).length,
    hold: {
      onMouseMove: () => setHeld((before) => (before?.startedAt === startedAt ? before : now)),
      onMouseLeave: () => setHeld(null),
    },
  }
}
