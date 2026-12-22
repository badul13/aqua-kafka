import { bytes, clockTime, duration } from '../format'
import { targetOf } from '../talks'
import type { Broker, Exchange } from '../types'
import { useWire } from '../useWire'
import { Message } from './Message'

/** 브로커 안쪽 - 고른 요청을 어떻게 읽고 무엇을 돌려줬는지 */
export function Inside({
  exchange,
  broker,
  following,
  onFollow,
}: {
  exchange: Exchange
  broker: Broker | null
  /** 고르지 않은 상태 - 늘 최신 요청 */
  following: boolean
  onFollow: () => void
}) {
  const wire = useWire(exchange.seq, broker?.startedAt)
  const apis = broker?.apis ?? []
  const target = targetOf(exchange)
  return (
    <>
      <header className={'entry' + (exchange.refused ? ' refused' : '')}>
        <h1>
          {exchange.question}
          {target && <b>{target.name || '빈 이름'}</b>}
        </h1>
        <p className="result">{exchange.answer}</p>
        <dl>
          <Fact name="종류" value={exchange.api + ' v' + exchange.version} />
          <Fact name="받은 시각" value={clockTime(exchange.at)} />
          <Fact name="처리 시간" value={exchange.problem ? '—' : duration(exchange.nanos)} />
          <Fact
            name="크기"
            value={bytes(exchange.requestSize) + ' → ' + (exchange.responseSize === 0 ? '—' : bytes(exchange.responseSize))}
          />
        </dl>
        {following ? (
          <span className="follow">최신 요청</span>
        ) : (
          <button type="button" className="follow" onClick={onFollow} title="Esc">
            최신 요청으로
          </button>
        )}
      </header>
      <div className="messages">
        {wire === 'gone' && <p className="none">보관 기간이 지난 요청</p>}
        {wire !== null && wire !== 'gone' && (
          <>
            <Message key={'q' + wire.seq} title="받은 요청" message={wire.request} api={exchange.api} apis={apis} />
            {wire.response && (
              <Message key={'s' + wire.seq} title="보낸 응답" message={wire.response} api={exchange.api} apis={apis} />
            )}
            {!wire.response && !exchange.problem && <p className="none">응답 없음 · 클라이언트가 기다리지 않는 요청</p>}
          </>
        )}
      </div>
    </>
  )
}

function Fact({ name, value }: { name: string; value: string }) {
  return (
    <div>
      <dt>{name}</dt>
      <dd>{value}</dd>
    </div>
  )
}
