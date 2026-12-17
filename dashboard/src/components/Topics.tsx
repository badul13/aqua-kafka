import { memo, useState } from 'react'
import { clockTime, messageCount } from '../format'
import type { Topic } from '../types'

/** 토픽마다 먼저 보이는 파티션 수 */
const SHOWN = 8

/** 토픽과 파티션 - 파티션 하나가 메시지를 뒤로 이어 붙이는 긴 칸 한 줄 */
export const Topics = memo(function Topics({
  topics,
  colors,
  onHover,
}: {
  topics: Topic[]
  colors: Map<string, string>
  onHover: (name: string | null) => void
}) {
  return topics.map((topic) => (
    <TopicView key={topic.id} topic={topic} color={colors.get(topic.name)} onHover={onHover} />
  ))
})

function TopicView({
  topic,
  color,
  onHover,
}: {
  topic: Topic
  color: string | undefined
  onHover: (name: string | null) => void
}) {
  const [open, setOpen] = useState(false)
  const shown = open ? topic.partitions : topic.partitions.slice(0, SHOWN)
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
          파티션 {topic.partitions.length.toLocaleString()} · 메시지 {messageCount(topic).toLocaleString()}
        </span>
        <time>{clockTime(topic.createdAt).slice(0, 8)}</time>
      </h3>
      <ol>
        {shown.map((partition) => (
          <li key={partition.index}>
            <span className="index">{partition.index}</span>
            <span className="log" />
            <span className="count">{(partition.endOffset - partition.startOffset).toLocaleString()}</span>
          </li>
        ))}
      </ol>
      {hidden > 0 && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          나머지 {hidden.toLocaleString()}개
        </button>
      )}
    </section>
  )
}
