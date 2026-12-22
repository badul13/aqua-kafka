import { useMemo, useState } from 'react'
import type { Talk } from './talks'
import type { Exchange } from './types'

/**
 * 커서가 있는 토픽이나 그룹의 요청인지 가리는 함수
 * 커서가 없거나 관련 요청이 하나도 없으면 null - 목록은 그대로
 */
export function useRelated(talks: Talk[]) {
  const [topic, onTopic] = useState<string | null>(null)
  const [group, onGroup] = useState<string | null>(null)
  const related = useMemo(() => {
    if (topic === null && group === null) return null
    const touches = (exchange: Exchange) =>
      topic === null ? exchange.group === group : exchange.all || exchange.topics.includes(topic)
    return talks.some((talk) => talk.turns.some((turn) => !turn.last.all && touches(turn.last))) ? touches : null
  }, [topic, group, talks])
  return { related, onTopic, onGroup }
}
