import type { Connection, Exchange, ServerEvent } from './types'

/** 똑같이 되풀이된 요청 묶음 */
export interface Turn {
  /** 묶음의 첫 요청 - 되풀이가 늘어도 그대로 */
  key: number
  last: Exchange
  lines: number[]
  times: number
}

/** 접속 하나에서 오간 요청들 */
export interface Talk {
  id: number
  client: string
  openedAt: number
  /** 접속 종료 · 서버가 끊음 · 열려 있으면 null */
  ended: string | null
  turns: Turn[]
}

/** 가만히 있는 소비자가 몇 초마다 되풀이하는 요청 - 새 소식으로 치지 않음 */
export function isQuiet(event: ServerEvent): boolean {
  return event.type === 'exchange' && event.repeats > 0
}

/** 접속별로 묶기 - 새 접속이 위, 접속 안에서는 오간 순서 */
export function toTalks(events: ServerEvent[], connections: Connection[]): Talk[] {
  const talks = new Map<number, Talk>()
  const of = (id: number, at: number) => {
    let talk = talks.get(id)
    if (!talk) {
      talk = { id, client: '', openedAt: at, ended: null, turns: [] }
      talks.set(id, talk)
    }
    return talk
  }
  // 되풀이된 요청은 처음 온 자리에 - 새로 올 때마다 줄이 맨 아래로 옮겨 가지 않게
  const line = (event: ServerEvent) => (event.type === 'exchange' ? event.line : event.seq)
  for (const event of [...events].sort((a, b) => line(a) - line(b))) {
    const talk = of(event.connection, event.at)
    if (event.type === 'closed') {
      talk.ended = event.reason === null ? '접속 종료' : '서버가 끊음'
    } else if (event.type === 'exchange') {
      talk.client = event.client || talk.client
      const turn = talk.turns[talk.turns.length - 1]
      const times = Math.max(1, event.repeats)
      if (turn && same(turn.last, event)) {
        turn.last = event
        turn.lines.push(event.line)
        turn.times += times
      } else {
        talk.turns.push({ key: event.line, last: event, lines: [event.line], times })
      }
    }
  }
  // 오래 열려 있어 접속 기록이 밀려난 경우 - 서버의 접속 목록으로 보충
  for (const connection of connections) {
    const talk = of(connection.id, connection.openedAt)
    talk.openedAt = connection.openedAt
    talk.client = connection.client || talk.client
  }
  return [...talks.values()].sort((a, b) => b.id - a.id)
}

function same(a: Exchange, b: Exchange): boolean {
  return (
    a.question === b.question &&
    a.answer === b.answer &&
    a.group === b.group &&
    a.topics.join() === b.topics.join() &&
    a.version === b.version
  )
}

/** 물음 옆에 적을 대상 - 답에 파티션이 나오는 요청은 토픽, 나머지는 그룹 */
export function targetOf(exchange: Exchange): { name: string; topic: boolean } | null {
  if (exchange.topics.length === 1) return { name: exchange.topics[0], topic: true }
  return exchange.group === null ? null : { name: exchange.group, topic: false }
}
