import type { Topic } from './types'

/** 토픽 색 - 순서까지 색각 이상 구분 검증을 거친 배열, 순서 변경 금지 */
const LINES = [
  '#257de0',
  '#f47230',
  '#00b894',
  '#f2a600',
  '#ee7fac',
  '#008a17',
  '#6a4ce2',
  '#ec4647',
]
/** 색을 다 쓴 뒤의 토픽과 내부 토픽 - 같은 색 재사용 대신 회색 */
const REST = '#8c8c8c'

/** 그룹이 읽은 위치를 저장하는 내부 토픽 */
export const OFFSETS_TOPIC = '__consumer_offsets'

/** 만든 순서, 내부 토픽은 맨 뒤 */
export function inOrder(topics: Topic[]): Topic[] {
  const internal = (topic: Topic) => Number(topic.name === OFFSETS_TOPIC)
  return [...topics].sort(
    (a, b) => internal(a) - internal(b) || a.createdAt - b.createdAt || (a.name < b.name ? -1 : 1),
  )
}

/** 토픽 이름 → 색 - 만든 순서대로라 새 토픽이 생겨도 기존 색 유지 */
export function lineColors(ordered: Topic[]): Map<string, string> {
  return new Map(
    ordered.map((topic, index) => [topic.name, topic.name === OFFSETS_TOPIC ? REST : (LINES[index] ?? REST)]),
  )
}
