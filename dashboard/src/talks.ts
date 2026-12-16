import type { Connection, Entry, Item } from './types'

/** 똑같이 되풀이된 요청 묶음 */
export interface Turn {
  /** 묶음의 첫 요청 - 되풀이가 늘어도 그대로 */
  key: number
  last: Entry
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

/** 접속별로 묶기 - 새 접속이 위, 접속 안에서는 오간 순서 */
export function toTalks(events: Item[], connections: Connection[]): Talk[] {
  const talks = new Map<number, Talk>()
  const of = (id: number, at: number) => {
    let talk = talks.get(id)
    if (!talk) {
      talk = { id, client: '', openedAt: at, ended: null, turns: [] }
      talks.set(id, talk)
    }
    return talk
  }
  for (const event of events) {
    const talk = of(event.connection, event.at)
    if (event.type === 'closed') {
      talk.ended = event.reason === null ? '접속 종료' : '서버가 끊음'
    } else if (event.type === 'exchange') {
      talk.client = event.client || talk.client
      const turn = talk.turns[talk.turns.length - 1]
      if (turn && same(turn.last, event)) {
        turn.last = event
        turn.lines.push(event.line)
        turn.times++
      } else {
        talk.turns.push({ key: event.line, last: event, lines: [event.line], times: Math.max(1, event.emptyFetches) })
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

function same(a: Entry, b: Entry): boolean {
  return a.question === b.question && a.answer === b.answer && a.topics.join() === b.topics.join() && a.version === b.version
}
