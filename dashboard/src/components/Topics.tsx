import { memo, useState } from 'react'
import { OFFSETS_TOPIC } from '../colors'
import { clockTime, messageCount } from '../format'
import type { Reader, Readers } from '../readers'
import type { Partition, Topic } from '../types'
import { CELL, firstCell, useCells } from '../useCells'

/** 토픽마다 먼저 보이는 파티션 수 */
const SHOWN = 8
/** 파티션마다 보이는 소비자 수 */
const SHOWN_READERS = 4

const NO_READERS: Reader[] = []

/** 토픽과 파티션 - 파티션 하나가 메시지를 뒤로 이어 붙이는 긴 칸 한 줄, 그 아래가 읽고 있는 소비자 */
export const Topics = memo(function Topics({
  topics,
  readers,
  colors,
  onHover,
}: {
  topics: Topic[]
  readers: Readers
  colors: Map<string, string>
  onHover: (name: string | null) => void
}) {
  return topics.map((topic) => (
    <TopicView
      key={topic.id}
      topic={topic}
      readers={readers.get(topic.name)}
      color={colors.get(topic.name)}
      onHover={onHover}
    />
  ))
})

function TopicView({
  topic,
  readers,
  color,
  onHover,
}: {
  topic: Topic
  readers: Map<number, Reader[]> | undefined
  color: string | undefined
  onHover: (name: string | null) => void
}) {
  const [open, setOpen] = useState(false)
  const [cells, ruler] = useCells()
  const internal = topic.name === OFFSETS_TOPIC
  // 내부 토픽은 파티션이 50개라 대부분 비어 있음 - 그룹이 저장된 곳만
  const first = internal ? topic.partitions.filter((partition) => partition.endOffset > 0) : topic.partitions
  const shown = open ? topic.partitions : first.slice(0, SHOWN)
  const hidden = topic.partitions.length - shown.length
  return (
    <section
      className="topic"
      data-topic={topic.name}
      style={{ '--line': color } as React.CSSProperties}
      onMouseEnter={() => onHover(topic.name)}
      onMouseLeave={() => onHover(null)}
    >
      <h3>
        <span className="topic-name" title={topic.name}>
          {topic.name}
        </span>
        <span className="note">
          {internal ? '읽은 위치 저장소' : '파티션 ' + topic.partitions.length.toLocaleString()} · 메시지{' '}
          {messageCount(topic).toLocaleString()}
        </span>
        <time>{clockTime(topic.createdAt).slice(0, 8)}</time>
      </h3>
      <ol>
        {shown.map((partition, i) => (
          <PartitionView
            key={partition.index}
            partition={partition}
            readers={readers?.get(partition.index) ?? NO_READERS}
            cells={cells}
            ruler={i === 0 ? ruler : undefined}
          />
        ))}
      </ol>
      {hidden > 0 && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          {internal ? '빈 파티션' : '나머지'} {hidden.toLocaleString()}개
        </button>
      )}
    </section>
  )
}

function PartitionView({
  partition,
  readers,
  cells,
  ruler,
}: {
  partition: Partition
  readers: Reader[]
  cells: number
  ruler: ((element: HTMLElement) => () => void) | undefined
}) {
  const { startOffset, endOffset } = partition
  const first = firstCell(startOffset, endOffset, cells)
  const count = endOffset - startOffset
  const hidden = readers.length - SHOWN_READERS
  return (
    <li>
      <span className="index">{partition.index}</span>
      <span
        className={'log' + (first > startOffset ? ' cut' : '')}
        ref={ruler}
        title={count > 0 ? '오프셋 ' + startOffset.toLocaleString() + '~' + (endOffset - 1).toLocaleString() : undefined}
      >
        <span className="stored" style={{ width: cells > 0 ? (endOffset - first) * CELL : 0 }} />
      </span>
      <span className="count">{count.toLocaleString()}</span>
      {readers.slice(0, SHOWN_READERS).map((reader) => (
        <ReaderView key={reader.key} reader={reader} first={first} partition={partition} />
      ))}
      {hidden > 0 && <span className="reader note">소비자 {hidden.toLocaleString()}개 더</span>}
    </li>
  )
}

/** 소비자 하나 - 읽은 데까지 선, 그룹이 저장한 위치에 고리, 줄에서 밀려난 자리면 왼쪽 화살표 */
function ReaderView({ reader, first, partition }: { reader: Reader; first: number; partition: Partition }) {
  const { offset, saved, left } = reader
  // 지워졌거나 아직 없는 오프셋을 물을 수도 있음 - 남아 있는 범위 안으로
  const inside = (at: number) => Math.min(Math.max(at, partition.startOffset), partition.endOffset)
  const at = inside(offset ?? saved ?? 0)
  return (
    <span className={'reader' + (offset === null ? ' idle' : '')}>
      {at < first ? (
        <svg className="before" viewBox="0 0 6 8" width="6" height="8" aria-hidden="true">
          <path d="M6 0 0 4 6 8Z" />
        </svg>
      ) : (
        <span className="read" style={{ width: (at - first) * CELL }} />
      )}
      {saved !== null && inside(saved) >= first && (
        <span className="saved" style={{ left: (inside(saved) - first) * CELL }} />
      )}
      <span className="reader-name" title={reader.name}>
        {reader.name}
      </span>
      {reader.tail && <span className="tail">{reader.tail}</span>}
      {offset !== null && <span className="note">오프셋 {offset.toLocaleString()}</span>}
      {saved !== null && <span className="note saved-at">저장 {saved.toLocaleString()}</span>}
      <span className={'left' + (left > 0 ? ' behind' : '')}>
        {left > 0 ? left.toLocaleString() + '건 남음' : '모두 읽음'}
      </span>
    </span>
  )
}
