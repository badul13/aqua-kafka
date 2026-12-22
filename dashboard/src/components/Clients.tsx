import { memo, useState } from 'react'
import { clockTime } from '../format'
import { targetOf } from '../talks'
import type { Talk, Turn } from '../talks'
import type { Exchange } from '../types'

/** 접속마다 보이는 요청 수 - 나머지는 펼쳐서 */
const SHOWN = 6

/** 접속별 요청 목록 - 한 줄이 물음과 답 */
export const Clients = memo(function Clients({
  talks,
  colors,
  picked,
  related,
  onPick,
}: {
  talks: Talk[]
  colors: Map<string, string>
  /** 고른 줄 */
  picked: number | null
  /** 커서가 있는 그룹이나 토픽의 요청인지 - 아니면 흐리게, 커서가 없으면 null */
  related: ((exchange: Exchange) => boolean) | null
  onPick: (line: number) => void
}) {
  return talks.map((talk) => (
    <Client key={talk.id} talk={talk} colors={colors} picked={picked} related={related} onPick={onPick} />
  ))
})

function Client({
  talk,
  colors,
  picked,
  related,
  onPick,
}: {
  talk: Talk
  colors: Map<string, string>
  picked: number | null
  related: ((exchange: Exchange) => boolean) | null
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
          dim={related !== null && !related(turn.last)}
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
  const target = targetOf(last)
  const color = target?.topic ? colors.get(target.name) : 'var(--ink)'
  return (
    <button
      type="button"
      className={'turn' + (on ? ' on' : '') + (dim ? ' dim' : '') + (last.refused ? ' refused' : '')}
      data-line={last.line}
      onClick={() => onPick(last.line)}
    >
      <span className="question">{last.question}</span>
      {target && (
        <span className="target" title={target.name}>
          {color && <i style={{ background: color }} />}
          {target.name || '빈 이름'}
        </span>
      )}
      {times > 1 && <span className="times">×{times.toLocaleString()}</span>}
      <span className="leader" />
      <span className="answer">{last.answer}</span>
    </button>
  )
}
