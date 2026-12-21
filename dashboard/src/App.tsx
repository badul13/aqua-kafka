import { useCallback, useEffect, useMemo, useState } from 'react'
import { inOrder, lineColors } from './colors'
import { Clients } from './components/Clients'
import { Inside } from './components/Inside'
import { Links } from './components/Links'
import { Topics } from './components/Topics'
import { messageCount } from './format'
import { toReaders } from './readers'
import { toTalks } from './talks'
import type { Connection, Entry, Item, Topic } from './types'
import { useStream } from './useStream'
import { useThrottled } from './useThrottled'

const STATUS_LABELS = { connecting: '연결 중', live: '실행 중', offline: '연결 끊김' } as const

/** 최신 요청을 따라갈 때 화면을 바꾸는 최소 간격 */
const FOLLOW_MS = 1_000

const NO_TOPICS: Topic[] = []
const NO_CONNECTIONS: Connection[] = []

interface Seen {
  events: Item[]
  connections: Connection[]
  startedAt: number | undefined
}

/** 새 메시지를 기다리다 끝난 요청 - 0.5초마다 반복되어 새 소식으로 치지 않음 */
function isEmptyFetch(event: Item): boolean {
  return event.type === 'exchange' && event.emptyFetches > 0
}

/** 왼쪽 클라이언트 → 가운데 브로커 안쪽 → 오른쪽 토픽 */
export default function App() {
  const { status, broker, state, events } = useStream()
  const connections = state?.connections ?? NO_CONNECTIONS
  const startedAt = broker?.startedAt

  const topics = useMemo(() => inOrder(state?.topics ?? NO_TOPICS), [state?.topics])
  const colors = useMemo(() => lineColors(topics), [topics])
  const readers = useMemo(() => toReaders(connections), [connections])
  const partitions = topics.reduce((sum, topic) => sum + topic.partitions.length, 0)
  const messages = topics.reduce((sum, topic) => sum + messageCount(topic), 0)

  /** 커서가 목록이나 브로커 안쪽에 있는 동안 고정 - 읽거나 누르려는 자리가 새 요청에 밀리지 않게 */
  const [held, setHeld] = useState<Seen | null>(null)
  const hold = {
    onMouseMove: () => setHeld((now) => (now?.startedAt === startedAt ? now : { events, connections, startedAt })),
    onMouseLeave: () => setHeld(null),
  }
  // 브로커가 재시작하면 순번도 처음부터 - 예전 고정은 무효
  const seen: Seen = held?.startedAt === startedAt && held ? held : { events, connections, startedAt }
  const talks = useMemo(() => toTalks(seen.events, seen.connections), [seen.events, seen.connections])
  const lastSeen = seen.events[seen.events.length - 1]?.seq ?? 0
  const waiting = events.filter((event) => event.seq > lastSeen && !isEmptyFetch(event)).length

  /** 고른 요청 - null 이면 최신을 따라감 */
  const [choice, setChoice] = useState<{ exchange: Entry; startedAt: number | undefined } | null>(null)
  const chosen = choice && choice.startedAt === startedAt ? choice.exchange : null
  const latest = useMemo(
    () => seen.events.findLast((event): event is Entry => event.type === 'exchange' && !isEmptyFetch(event)) ?? null,
    [seen.events],
  )
  const followed = useThrottled(latest, FOLLOW_MS)
  const shown = chosen ?? (latest && followed)

  const pick = useCallback(
    (line: number) => {
      const exchange = events.find((event): event is Entry => event.type === 'exchange' && event.line === line)
      if (exchange) setChoice({ exchange, startedAt })
    },
    [events, startedAt, setChoice],
  )

  /** 커서가 있는 토픽 - 관련 요청이 하나도 없으면 목록은 그대로 */
  const [hovered, setHovered] = useState<string | null>(null)
  const related =
    hovered !== null && talks.some((talk) => talk.turns.some((turn) => turn.last.topics.includes(hovered)))

  // ↑↓ - 위아래 요청, Esc - 최신 요청으로
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.ctrlKey || event.altKey || event.metaKey) return
      if (event.key === 'Escape') {
        setChoice(null)
      } else if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
        event.preventDefault()
        const rows = [...document.querySelectorAll<HTMLElement>('.turn')]
        const now = rows.findIndex((row) => row.classList.contains('on'))
        const next = rows[now + (event.key === 'ArrowUp' ? -1 : 1)]
        if (next) pick(Number(next.dataset.line))
      } else {
        return
      }
      // 마우스로 눌렀던 줄에 초점 테두리가 남지 않게
      if (document.activeElement instanceof HTMLElement) document.activeElement.blur()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [pick])

  // 직접 고른 요청만 - 최신을 따라갈 때는 보던 자리 유지
  useEffect(() => {
    if (!chosen) return
    if (chosen.topics.length > 0) {
      document.querySelector('[data-topic="' + CSS.escape(chosen.topics[0]) + '"]')?.scrollIntoView({ block: 'nearest' })
    }
    document.querySelector('.turn.on')?.scrollIntoView({ block: 'nearest' })
  }, [chosen])

  const address = broker ? broker.host + ':' + broker.port : '127.0.0.1:9092'

  return (
    <div className={'app ' + status}>
      <header className="heads">
        <div className="head clients-head">
          <h2>클라이언트</h2>
          <span className="note">
            접속 {connections.length.toLocaleString()} · 요청 {(state?.requests ?? 0).toLocaleString()}
          </span>
          {waiting > 0 && <span className="waiting">고정 중 · 새 소식 {waiting}건</span>}
        </div>
        <div className="head broker-head">
          <h2>브로커 {broker?.nodeId}</h2>
          <span className="note">{broker && address}</span>
          <span className="status">{STATUS_LABELS[status]}</span>
        </div>
        <div className="head topics-head">
          <h2>토픽</h2>
          <span className="note">
            토픽 {topics.length.toLocaleString()} · 파티션 {partitions.toLocaleString()} · 메시지{' '}
            {messages.toLocaleString()}
          </span>
        </div>
      </header>

      <main className="stage">
        <div className="clients scroll" {...hold}>
          <Clients
            talks={talks}
            colors={colors}
            picked={shown?.line ?? null}
            topic={related ? hovered : null}
            onPick={pick}
          />
          {talks.length === 0 && <p className="none">접속한 클라이언트 없음</p>}
        </div>
        <div className="broker" {...hold}>
          {shown ? (
            <Inside exchange={shown} broker={broker} following={!chosen} onFollow={() => setChoice(null)} />
          ) : (
            <div className="waiting-first">
              <h1>첫 요청 대기 중</h1>
              <code>kcat -b {address} -L</code>
            </div>
          )}
        </div>
        <div className="topics scroll">
          <Topics topics={topics} readers={readers} colors={colors} onHover={setHovered} />
          {topics.length === 0 && <p className="none">토픽 없음</p>}
        </div>
        {shown && (
          <Links
            seq={shown.seq}
            topics={shown.all ? topics.map((topic) => topic.name) : shown.topics}
            colors={colors}
          />
        )}
      </main>
    </div>
  )
}
