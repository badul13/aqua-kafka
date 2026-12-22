import { memo, useMemo, useState } from 'react'
import { bytes } from '../format'
import { glossOf } from '../glossary'
import type { Api, WireField, WireMessage } from '../types'

/** 필드 옆에 바로 보이는 바이트 수 - 나머지는 개수로 */
const SHOWN_BYTES = 8
/** 묶음을 접었을 때 대신 보여 줄 필드 - 앞에 있는 것부터, 바로 아래에 없으면 더 안쪽에서 */
const KEY_FIELDS = [
  'Name',
  'Topic',
  'GroupId',
  'MemberId',
  'NodeId',
  'PartitionIndex',
  'Partition',
  'Index',
  'ApiKey',
  'BaseOffset',
  'Value',
]
/** 설명을 붙이지 않아도 되는 값 */
const NAMELESS = ['Name', 'Topic', 'GroupId', 'MemberId', 'Value']

/** 메시지 하나 - 필드마다 이름, 값, 그 값이 차지한 바이트 */
export const Message = memo(function Message({
  title,
  message,
  api,
  apis,
}: {
  title: string
  message: WireMessage
  /** 요청 종류 이름 */
  api: string
  apis: Api[]
}) {
  /** 기본 상태에서 뒤집은 묶음 */
  const [flipped, setFlipped] = useState<ReadonlySet<number>>(new Set())
  const { fields } = message
  const hex = useMemo(() => message.hex.match(/../g) ?? [], [message.hex])

  const rows = []
  for (let i = 0; i < fields.length; ) {
    const field = fields[i]
    const end = childrenEnd(fields, i)
    const item = field.type === 'struct'
    // 원소가 하나뿐인 목록은 처음부터 펼침
    const open = !item || isOnly(field, fields[end]) !== flipped.has(i)
    rows.push(
      <Row
        key={i}
        index={i}
        field={field}
        open={item ? open : null}
        gloss={glossOf(api, field.name)}
        summary={item && !open ? summary(fields.slice(i + 1, end), api, apis) : null}
        // 하위 항목이 있으면 자기 몫은 앞쪽 개수 표기뿐
        data={item ? [] : hex.slice(field.start, end > i + 1 ? field.start + field.prefix : field.end)}
        named={apiName(field, apis)}
        bodyStart={i > 0 && field.start >= message.headerEnd && fields[i - 1].start < message.headerEnd}
        onFlip={(index) =>
          setFlipped((now) => {
            const next = new Set(now)
            if (!next.delete(index)) next.add(index)
            return next
          })
        }
      />,
    )
    i = open ? i + 1 : end
  }

  return (
    <section className="message">
      <h2>
        {title}
        <span className="note">{bytes(message.size)}</span>
        {hex.length < message.size && <span className="note">앞 {bytes(hex.length)}만 보관</span>}
      </h2>
      {message.problem && <p className="problem">{message.problem}</p>}
      {rows}
    </section>
  )
})

const Row = memo(
  function Row({
    index,
    field,
    gloss,
    open,
    summary,
    data,
    named,
    bodyStart,
    onFlip,
  }: {
    index: number
    field: WireField
    gloss: string | undefined
    /** 접을 수 없는 줄이면 null */
    open: boolean | null
    summary: string | null
    data: string[]
    /** 번호가 뜻하는 요청 종류 */
    named: string | null
    bodyStart: boolean
    onFlip: (index: number) => void
  }) {
    const style = { paddingLeft: 12 + field.depth * 16 }
    const border = bodyStart ? ' body-start' : ''
    if (open !== null) {
      return (
        <button type="button" className={'field item' + border} onClick={() => onFlip(index)} aria-expanded={open}>
          <span className="name" style={style}>
            <svg viewBox="0 0 8 8" width="8" height="8">
              <path d={open ? 'M1 2.5 4 5.5 7 2.5' : 'M2.5 1 5.5 4 2.5 7'} />
            </svg>
            {field.name.replace(/[[\]]/g, '')}
          </span>
          <span className="value">{summary}</span>
        </button>
      )
    }
    const empty = field.value === null || field.value === '' || field.type === 'tags'
    return (
      <div className={'field' + border}>
        <span className="name" style={style}>
          {field.name}
          <span className="note">{gloss}</span>
        </span>
        <span className={'value' + (empty ? ' empty' : '')} title={field.value ?? undefined}>
          {valueText(field)}
          {named && <span className="note">{named}</span>}
        </span>
        <span className="bytes" title={data.length > SHOWN_BYTES ? data.join(' ') : undefined}>
          {data.slice(0, SHOWN_BYTES).map((pair, i) => (
            <i key={i} className={i < field.prefix ? 'prefix' : undefined}>
              {pair}
            </i>
          ))}
          {data.length > SHOWN_BYTES && <i className="rest">+{data.length - SHOWN_BYTES}</i>}
        </span>
      </div>
    )
  },
  // 콜백은 매번 새로 만들지만 하는 일은 같음
  (a, b) => a.field === b.field && a.open === b.open && a.summary === b.summary && a.named === b.named,
)

/** 하위 항목이 끝나는 자리 */
function childrenEnd(fields: WireField[], index: number): number {
  let end = index + 1
  while (end < fields.length && fields[end].depth > fields[index].depth) end++
  return end
}

/**
 * 목록에 하나뿐인 묶음인지
 *
 * @param next 묶음이 끝난 다음 필드
 */
function isOnly(item: WireField, next: WireField | undefined): boolean {
  return item.name === '[0]' && !(next?.depth === item.depth && next.type === 'struct')
}

function summary(children: WireField[], api: string, apis: Api[]): string {
  const direct = children.filter((child) => child.depth === children[0].depth)
  for (const fields of [direct, children]) {
    for (const name of KEY_FIELDS) {
      const field = fields.find((child) => child.name === name && child.value !== null)
      if (!field) continue
      const label = NAMELESS.includes(name) ? '' : (glossOf(api, name) ?? name) + ' '
      return apiName(field, apis) ?? label + field.value
    }
  }
  return ''
}

function valueText(field: WireField): string {
  if (field.value === null) return 'null'
  if (field.value === '') return '빈 문자열'
  return field.type.startsWith('[]') || field.type === 'tags' ? field.value + '개' : field.value
}

function apiName(field: WireField, apis: Api[]): string | null {
  if (field.name !== 'RequestApiKey' && field.name !== 'ApiKey') return null
  return apis.find((api) => String(api.key) === field.value)?.name ?? null
}
