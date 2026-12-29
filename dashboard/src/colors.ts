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

/** 토픽 번호 → 색 */
export type Painted = ReadonlyMap<string, string>

/**
 * 새 토픽은 남은 색 중 앞의 것 - 토픽이 생기거나 지워져도 나머지는 쓰던 색 그대로
 *
 * @returns 바뀐 것이 없으면 before 그대로
 */
export function paint(before: Painted, ordered: Topic[]): Painted {
  if (ordered.length === before.size && ordered.every((topic) => before.has(topic.id))) return before
  const kept = ordered.map((topic) => before.get(topic.id))
  const left = LINES.filter((color) => !kept.includes(color))
  return new Map(
    ordered.map((topic, index) => [
      topic.id,
      kept[index] ?? (topic.name === OFFSETS_TOPIC ? REST : (left.shift() ?? REST)),
    ]),
  )
}

/** 토픽 이름 → 색 */
export function lineColors(ordered: Topic[], painted: Painted): Map<string, string> {
  return new Map(ordered.map((topic) => [topic.name, painted.get(topic.id) ?? REST]))
}
