import { memo, useState } from 'react'
import { clockTime } from '../format'
import type { Talk, Turn } from '../talks'

/** 접속마다 보이는 요청 수 - 나머지는 펼쳐서 */
const SHOWN = 6

/** 접속별 요청 목록 - 한 줄이 물음과 답 */
export const Clients = memo(function Clients({
  talks,
  colors,
  picked,
  topic,
  onPick,
}: {
  talks: Talk[]
  colors: Map<string, string>
  /** 고른 줄 */
  picked: number | null
  /** 커서가 있는 토픽 - 관련 없는 요청은 흐리게 */
  topic: string | null
  onPick: (line: number) => void
}) {
  return talks.map((talk) => (
    <Client key={talk.id} talk={talk} colors={colors} picked={picked} topic={topic} onPick={onPick} />
  ))
})

function Client({
  talk,
  colors,
  picked,
  topic,
  onPick,
}: {
  talk: Talk
  colors: Map<string, string>
  picked: number | null
  topic: string | null
  onPick: (line: number) => void
}) {
  const [open, setOpen] = useState(false)
  const hidden = open ? 0 : Math.max(0, talk.turns.length - SHOWN)
  return (
    <section className="client">
      <h3 className={talk.ended ? undefined : 'live'}>
        {talk.client || '이름 없는 접속'}
        <span className="note">{talk.ended ?? '접속 중'}</span>
        <time>{clockTime(talk.openedAt).slice(0, 8)}</time>
      </h3>
      {hidden > 0 && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          앞선 요청 {hidden}건
        </button>
      )}
      {talk.turns.slice(hidden).map((turn) => (
        <Row
          key={turn.key}
          turn={turn}
          colors={colors}
          on={picked !== null && turn.lines.includes(picked)}
          dim={topic !== null && !turn.last.all && !turn.last.topics.includes(topic)}
          onPick={onPick}
        />
      ))}
      {talk.turns.length === 0 && <p className="none">요청 없음</p>}
    </section>
  )
}

function Row({
  turn,
  colors,
  on,
  dim,
  onPick,
}: {
  turn: Turn
  colors: Map<string, string>
  on: boolean
  dim: boolean
  onPick: (line: number) => void
}) {
  const { last, times } = turn
  const name = last.topics.length === 1 ? last.topics[0] : null
  const color = name === null ? undefined : colors.get(name)
  return (
    <button
      type="button"
      className={'turn' + (on ? ' on' : '') + (dim ? ' dim' : '') + (last.refused ? ' refused' : '')}
      data-line={last.line}
      onClick={() => onPick(last.line)}
    >
      <span className="question">{last.question}</span>
      {name !== null && (
        <span className="target" title={name}>
          {color && <i style={{ background: color }} />}
          {name || '빈 이름'}
        </span>
      )}
      {times > 1 && <span className="times">×{times.toLocaleString()}</span>}
      <span className="leader" />
      <span className="answer">{last.answer}</span>
    </button>
  )
}
