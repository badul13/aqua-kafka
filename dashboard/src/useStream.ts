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
}

type Action =
  | { type: 'offline' }
  | { type: 'broker'; broker: Broker }
  | { type: 'state'; state: State }
  | { type: 'events'; events: ServerEvent[] }

function reduce(stream: Stream, action: Action): Stream {
  switch (action.type) {
    case 'offline':
      return { ...stream, status: 'offline' }
    case 'broker':
      // 새 연결의 첫 메시지 - 서버가 보관분을 처음부터 다시 보냄
      return { status: 'live', broker: action.broker, state: null, events: [] }
    case 'state':
      return { ...stream, state: action.state }
    case 'events':
      return { ...stream, events: [...stream.events, ...action.events].slice(-MAX_EVENTS) }
  }
}

export function useStream(): Stream {
  const [stream, dispatch] = useReducer(reduce, { status: 'connecting', broker: null, state: null, events: [] })

  useEffect(() => {
    // 끊기면 브라우저가 알아서 재접속
    const source = new EventSource('/api/stream')
    source.addEventListener('broker', (e) => dispatch({ type: 'broker', broker: JSON.parse(e.data) }))
    source.addEventListener('state', (e) => dispatch({ type: 'state', state: JSON.parse(e.data) }))
    source.addEventListener('events', (e) => dispatch({ type: 'events', events: JSON.parse(e.data) }))
    source.onerror = () => dispatch({ type: 'offline' })
    return () => source.close()
  }, [])

  return stream
}
