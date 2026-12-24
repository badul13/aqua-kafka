import { memo, useState } from 'react'
import { OFFSETS_TOPIC } from '../colors'
import { clockTime } from '../format'
import type { BrokerNode, Change, Topic } from '../types'
import { useGlide } from '../useGlide'

/** 브로커마다 보이는 파티션 수 */
const SHOWN_CELLS = 16
/** 변경마다 보이는 파티션 수 */
const SHOWN_MOVED = 6
/** 먼저 보이는 변경 수 */
const SHOWN_CHANGES = 6

/** 컨트롤러가 없으면 다른 브로커의 상태는 마지막으로 알던 것 */
type Shown = BrokerNode['state'] | 'UNKNOWN'

const STATES: Record<Shown, string> = {
  ON: '켜짐',
  LEAVING: '끄는 중',
  OFF: '꺼짐',
  UNKNOWN: '확인 불가',
}

/** 클러스터 - 브로커마다 리더를 맡은 파티션, 그 아래가 켜지고 꺼지며 리더가 옮겨 간 과정 */
export const Cluster = memo(function Cluster({
  brokers,
  controller,
  changes,
  topics,
  colors,
  nodeId,
}: {
  brokers: BrokerNode[]
  controller: number
  changes: Change[]
  topics: Topic[]
  colors: Map<string, string>
  /** 이 화면을 보낸 브로커 */
  nodeId: number | undefined
}) {
  const area = useGlide<HTMLElement>()
  const [open, setOpen] = useState(false)
  const partitions = topics.flatMap(({ name, partitions }) =>
    partitions.map((partition) => ({ topic: name, ...partition })),
  )
  const led = (broker: number) => partitions.filter((partition) => partition.leader === broker).map(cellOf)
  const unled = led(-1)
  const hidden = open ? 0 : Math.max(0, changes.length - SHOWN_CHANGES)
  return (
    <section className="cluster" ref={area}>
      <ul>
        {brokers.map(({ id, host, port, state }) => (
          <li key={id} className={state === 'OFF' ? 'off' : undefined}>
            <span className="member" title={host + ':' + port}>
              <span className="member-name">브로커 {id}</span>
              {id === controller && <span className="note">컨트롤러</span>}
              {id === nodeId && <span className="note">이 화면</span>}
            </span>
            <Cells cells={led(id)} owner={id} shown={SHOWN_CELLS} colors={colors} />
            <Status
              state={controller < 0 && id !== nodeId ? 'UNKNOWN' : state}
              behind={partitions.filter((one) => one.replicas.includes(id) && !one.isr.includes(id)).length}
            />
          </li>
        ))}
        {unled.length > 0 && (
          <li className="unowned">
            <span className="member">리더 없음</span>
            <Cells cells={unled} owner={-1} shown={SHOWN_CELLS} colors={colors} />
            <span className="left lost">사용 불가</span>
          </li>
        )}
      </ul>
      {hidden > 0 && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          앞선 변경 {hidden.toLocaleString()}건
        </button>
      )}
      <ol className="changes">
        {changes.slice(hidden).map((change) => (
          <li key={[change.at, change.kind, change.broker, change.from].join()}>
            <time>{clockTime(change.at).slice(0, 8)}</time>
            <span>{textOf(change)}</span>
            <Cells
              cells={change.moved.flatMap(({ topic, partitions }) => partitions.map((index) => ({ topic, index })))}
              shown={SHOWN_MOVED}
              colors={colors}
            />
          </li>
        ))}
      </ol>
    </section>
  )
})

interface Cell {
  topic: string
  index: number
}

const cellOf = ({ topic, index }: Cell): Cell => ({ topic, index })

/** @param owner 맡은 브로커 - 옮겨 갈 때 미끄러지는 칸만 */
function Cells({
  cells,
  owner,
  shown,
  colors,
}: {
  cells: Cell[]
  owner?: number
  shown: number
  colors: Map<string, string>
}) {
  // 내부 토픽은 파티션이 50개 - 수만
  const own = cells.filter((cell) => cell.topic !== OFFSETS_TOPIC)
  const internal = cells.length - own.length
  return (
    <span className="cells">
      {own.slice(0, shown).map(({ topic, index }) => (
        <i
          key={topic + '/' + index}
          data-cell={owner === undefined ? undefined : topic + '/' + index}
          data-owner={owner}
          title={topic + ' 파티션 ' + index}
          style={{ '--line': colors.get(topic) } as React.CSSProperties}
        >
          {index}
        </i>
      ))}
      {own.length > shown && <span className="note">+{own.length - shown}</span>}
      {internal > 0 && (
        <span className="note" title={OFFSETS_TOPIC}>
          내부 {internal}
        </span>
      )}
    </span>
  )
}

/** @param behind 가지고 있지만 아직 리더를 따라잡지 못한 파티션 수 */
function Status({ state, behind }: { state: Shown; behind: number }) {
  if (state === 'OFF') return <span className="left lost">{STATES[state]}</span>
  if (state !== 'UNKNOWN' && behind > 0) return <span className="left behind">{behind.toLocaleString()}개 따라가는 중</span>
  return <span className={'left' + (state === 'LEAVING' ? ' behind' : '')}>{STATES[state]}</span>
}

function textOf({ kind, broker, from }: Change): string {
  const moved = (from ?? '없음') + ' → ' + (broker ?? '없음')
  switch (kind) {
    case 'CONTROLLER':
      return from === null || from === broker ? '컨트롤러 브로커 ' + broker : '컨트롤러 ' + moved
    case 'JOINED':
      return '브로커 ' + broker + ' 켜짐'
    case 'LEAVING':
      return '브로커 ' + broker + ' 끄는 중'
    case 'LEFT':
      return '브로커 ' + broker + ' 꺼짐'
    case 'LOST':
      return '브로커 ' + broker + ' 연결 끊김'
    case 'LEADER':
      return '리더 ' + moved
    case 'RETURNED':
      return '리더 되돌림 ' + moved
    case 'BEHIND':
      return '브로커 ' + broker + ' 뒤처짐'
    case 'CAUGHT_UP':
      return '브로커 ' + broker + ' 따라잡음'
  }
}
