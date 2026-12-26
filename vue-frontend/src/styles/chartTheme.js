export const CHART_COLORS = ['#60a5fa', '#34d399', '#f59e0b', '#f87171', '#a78bfa', '#22d3ee', '#fb7185']

export const AXIS_TEXT_COLOR = '#71717a'
export const AXIS_LINE_COLOR = 'rgba(255, 255, 255, 0.08)'
export const SPLIT_LINE_COLOR = 'rgba(255, 255, 255, 0.05)'

export function createLinearGradient(echarts, colorStart, colorEnd) {
  return new echarts.graphic.LinearGradient(0, 0, 0, 1, [
    { offset: 0, color: colorStart },
    { offset: 1, color: colorEnd }
  ])
}

export function baseGrid(overrides = {}) {
  return {
    left: 16,
    right: 16,
    top: 38,
    bottom: 22,
    containLabel: true,
    ...overrides
  }
}

export function baseTooltip(overrides = {}) {
  return {
    trigger: 'axis',
    backgroundColor: '#18181b',
    borderColor: 'rgba(255, 255, 255, 0.12)',
    textStyle: { color: '#fafafa', fontFamily: 'Inter, sans-serif', fontSize: 12, fontWeight: 400 },
    extraCssText: 'box-shadow: 0 12px 32px rgba(0,0,0,0.65); border-radius: 10px; padding: 10px 12px;',
    ...overrides
  }
}

export function categoryAxis(overrides = {}) {
  return {
    type: 'category',
    axisLine: { lineStyle: { color: AXIS_LINE_COLOR } },
    axisLabel: { color: AXIS_TEXT_COLOR, fontFamily: 'JetBrains Mono, monospace', fontSize: 10.5, margin: 12 },
    axisTick: { show: false },
    ...overrides
  }
}

export function valueAxis(overrides = {}) {
  return {
    type: 'value',
    axisLine: { show: false },
    axisLabel: { color: AXIS_TEXT_COLOR, fontFamily: 'JetBrains Mono, monospace', fontSize: 10.5, margin: 12 },
    splitLine: { lineStyle: { color: SPLIT_LINE_COLOR, type: 'solid' } },
    ...overrides
  }
}

export function baseLegend(overrides = {}) {
  return {
    top: 0,
    right: 0,
    textStyle: { color: '#a1a1aa', fontFamily: 'Inter, sans-serif', fontSize: 11.5, fontWeight: 400 },
    itemWidth: 8,
    itemHeight: 8,
    icon: 'roundRect',
    itemGap: 14,
    ...overrides
  }
}
