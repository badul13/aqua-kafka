import { useEffect, useReducer } from 'react'
import type { Broker, ServerEvent, State } from './types'

/** 서버 보관 개수(Recorder.CAPACITY)와 같게 - 더 오래된 요청은 바이트 조회 불가 */
const MAX_EVENTS = 500

export type Status = 'connecting' | 'live' | 'offline'

export interface Stream {
  status: Status
  broker: Broker | null
  state: State | null
  /** 오래된 것부터 */
  events: ServerEvent[]
  /** 브로커 시계가 이 PC 보다 빠른 만큼 */
  clockLead: number
}

type Action =
  | { type: 'offline' }
  | { type: 'broker'; broker: Broker; clockLead: number }
  | { type: 'state'; state: State }
  | { type: 'events'; events: ServerEvent[] }

const NOTHING: Stream = { status: 'connecting', broker: null, state: null, events: [], clockLead: 0 }

function reduce(stream: Stream, action: Action): Stream {
  switch (action.type) {
    case 'offline':
      return { ...stream, status: 'offline' }
    case 'broker':
      // 새 연결의 첫 메시지 - 서버가 보관분을 처음부터 다시 보냄
      return { status: 'live', broker: action.broker, state: null, events: [], clockLead: action.clockLead }
    case 'state':
      return { ...stream, state: action.state }
    case 'events':
      return { ...stream, events: append(stream.events, action.events) }
  }
}

/** 같은 줄은 마지막 하나만 - 서버 Recorder 와 같은 규칙 */
function append(before: ServerEvent[], events: ServerEvent[]): ServerEvent[] {
  const renewed = new Set(events.map((event) => (event.type === 'exchange' && event.repeats > 1 ? event.line : 0)))
  const kept = before.filter((event) => event.type !== 'exchange' || !renewed.has(event.line))
  return [...kept, ...events].slice(-MAX_EVENTS)
}

export function useStream(): Stream {
  const [stream, dispatch] = useReducer(reduce, NOTHING)

  useEffect(() => {
    // 끊기면 브라우저가 알아서 재접속
    const source = new EventSource('/api/stream')
    source.addEventListener('broker', (e) => {
      const broker: Broker = JSON.parse(e.data)
      dispatch({ type: 'broker', broker, clockLead: broker.now - Date.now() })
    })
    source.addEventListener('state', (e) => dispatch({ type: 'state', state: JSON.parse(e.data) }))
    source.addEventListener('events', (e) => dispatch({ type: 'events', events: JSON.parse(e.data) }))
    source.onerror = () => dispatch({ type: 'offline' })
    return () => source.close()
  }, [])

  return stream
}
