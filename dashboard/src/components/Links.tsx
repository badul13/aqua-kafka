import { useLayoutEffect, useRef, useState } from 'react'

interface Shape {
  /** 고른 줄에서 브로커로 들어가는 띠 - 채움과 위아래 테두리 */
  inlet: { fill: string; edges: string } | null
  /** 브로커에서 건드린 그룹과 토픽으로 나가는 선 */
  outlets: { key: string; color: string | undefined; path: string }[]
}

/** 선이 닿을 곳 - 오른쪽 구역의 data-group 또는 data-topic */
export interface Target {
  kind: 'group' | 'topic'
  name: string
  color: string | undefined
}

const NOTHING: Shape = { inlet: null, outlets: [] }

/**
 * 세 구역 사이의 연결선 - 실제로 그려진 자리를 재서 이음
 * 부모(.stage)가 기준, 화면 밖으로 스크롤된 쪽은 생략
 */
export function Links({ seq, targets }: { seq: number; targets: Target[] }) {
  const svg = useRef<SVGSVGElement>(null)
  const [shape, setShape] = useState(NOTHING)

  // 목록이 늘거나 줄 때마다 자리가 바뀌므로 그릴 때마다 다시 재기 - 같으면 그대로
  useLayoutEffect(() => {
    const stage = svg.current?.parentElement
    if (!stage) return
    const update = () => {
      const next = measure(stage, targets)
      setShape((now) => (JSON.stringify(now) === JSON.stringify(next) ? now : next))
    }
    update()
    stage.addEventListener('scroll', update, { capture: true, passive: true })
    const resize = new ResizeObserver(update)
    resize.observe(stage)
    // 묶음을 펼치면 구역의 크기는 그대로고 안쪽만 밀림
    for (const part of stage.querySelectorAll('.topics > *')) resize.observe(part)
    return () => {
      stage.removeEventListener('scroll', update, { capture: true })
      resize.disconnect()
    }
  })

  return (
    <svg className="links" ref={svg} aria-hidden="true">
      {shape.inlet && (
        <>
          <path className="inlet" d={shape.inlet.fill} />
          <path className="inlet-edge" d={shape.inlet.edges} />
        </>
      )}
      {shape.outlets.map((outlet) => (
        <path key={seq + outlet.key} className="outlet" d={outlet.path} pathLength={1} stroke={outlet.color} />
      ))}
    </svg>
  )
}

function measure(stage: HTMLElement, targets: Target[]): Shape {
  const broker = stage.querySelector('.broker')
  const entry = stage.querySelector('.entry')
  if (!broker || !entry) return NOTHING
  const origin = stage.getBoundingClientRect()
  const box = broker.getBoundingClientRect()
  const left = box.left - origin.left
  const right = box.right - origin.left
  const top = entry.getBoundingClientRect().top - origin.top

  let inlet = null
  const row = stage.querySelector('.turn.on')
  if (row && visible(row)) {
    const rect = row.getBoundingClientRect()
    const from = rect.right - origin.left
    if (from <= left) {
      const y1 = rect.top - origin.top
      const y2 = rect.bottom - origin.top
      // 브로커 쪽 입구 - 제목 줄 높이
      const to1 = top + 18
      const to2 = to1 + (y2 - y1)
      const upper = curve(from, y1, left, to1)
      inlet = {
        fill: upper + ` L${left + 2} ${to1} L${left + 2} ${to2} L${left} ${to2}` + back(left, to2, from, y2) + 'Z',
        edges: upper + curve(from, y2, left, to2),
      }
    }
  }

  const heads = targets
    .map(({ kind, name, color }) => ({
      key: kind + name,
      color,
      head: stage.querySelector('[data-' + kind + '="' + CSS.escape(name) + '"] h3'),
    }))
    .filter((target) => target.head && visible(target.head))
  const outlets = heads.flatMap(({ key, color, head }, i) => {
    const rect = head!.getBoundingClientRect()
    const to = rect.left - origin.left
    if (to <= right) return []
    const start = top + 36 + (i - (heads.length - 1) / 2) * Math.min(6, 48 / heads.length)
    return [{ key, color, path: curve(right, start, to, rect.top + rect.height / 2 - origin.top) }]
  })
  return { inlet, outlets }
}

function curve(x1: number, y1: number, x2: number, y2: number): string {
  return `M${round(x1)} ${round(y1)}` + back(x1, y1, x2, y2)
}

function back(x1: number, y1: number, x2: number, y2: number): string {
  const middle = round((x1 + x2) / 2)
  return ` C${middle} ${round(y1)} ${middle} ${round(y2)} ${round(x2)} ${round(y2)}`
}

function round(value: number): number {
  return Math.round(value * 2) / 2
}

/** 스크롤 상자 안에 온전히 보이는지 */
function visible(target: Element): boolean {
  const box = target.closest('.scroll')?.getBoundingClientRect()
  const rect = target.getBoundingClientRect()
  return box !== undefined && rect.top >= box.top - 1 && rect.bottom <= box.bottom + 1
}
