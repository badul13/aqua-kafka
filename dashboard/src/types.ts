// 서버 observe/DashboardJson 과 1:1

export interface Api {
  key: number
  name: string
  min: number
  max: number
}

export interface Broker {
  nodeId: number
  clusterId: string
  host: string
  port: number
  startedAt: number
  apis: Api[]
}

export interface Partition {
  index: number
  leader: number
  epoch: number
  replicas: number[]
  isr: number[]
  /** 남아 있는 가장 오래된 메시지의 번호 */
  startOffset: number
  /** 다음 메시지가 받을 번호 */
  endOffset: number
}

export interface Topic {
  name: string
  id: string
  createdAt: number
  partitions: Partition[]
}

/** 접속 하나가 읽고 있는 파티션 */
export interface Read {
  topic: string
  partition: number
  /** 다음에 읽을 오프셋 - 그 앞까지는 받아 감 */
  offset: number
}

export interface Connection {
  id: number
  remote: string
  openedAt: number
  client: string
  software: string
  requests: number
  reads: Read[]
}

export interface State {
  requests: number
  topics: Topic[]
  connections: Connection[]
}

interface Base {
  seq: number
  at: number
  connection: number
}

export interface Opened extends Base {
  type: 'opened'
  remote: string
}

export interface Closed extends Base {
  type: 'closed'
  /** 서버가 닫은 이유 - 상대가 닫았으면 null */
  reason: string | null
}

export interface Exchange extends Base {
  type: 'exchange'
  apiKey: number
  api: string
  version: number
  correlationId: number
  client: string
  nanos: number
  requestSize: number
  responseSize: number
  error: string | null
  /** 응답 없이 접속을 닫은 이유 */
  problem: string | null
  /** 새 메시지 없이 끝난 Fetch 가 이 접속에서 몇 번째 이어졌는지 - 아니면 0 */
  emptyFetches: number
  /** 읽히는 말로 옮긴 요청과 응답 */
  question: string
  answer: string
  /** 요청이 가리키는 토픽 이름 - 앞의 20개까지 */
  topics: string[]
  /** 모든 토픽을 가리킴 - topics 는 비어 있음 */
  all: boolean
  refused: boolean
}

/** 화면 목록의 한 줄 */
export interface Entry extends Exchange {
  /** 이어진 빈 Fetch 는 처음 것의 순번 - 내용이 새 것으로 바뀌어도 같은 줄 */
  line: number
}

export type ServerEvent = Opened | Closed | Exchange

export type Item = Opened | Closed | Entry

export interface WireField {
  depth: number
  name: string
  type: string
  start: number
  end: number
  /** 앞쪽 길이 표기 바이트 수 */
  prefix: number
  value: string | null
}

export interface WireMessage {
  size: number
  hex: string
  headerEnd: number
  problem: string | null
  fields: WireField[]
}

export interface WireData {
  seq: number
  request: WireMessage
  response: WireMessage | null
}
