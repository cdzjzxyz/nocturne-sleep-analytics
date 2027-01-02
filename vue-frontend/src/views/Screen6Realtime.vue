<template>
  <div class="rt-page">
    <!-- 顶部状态与刷新栏 -->
    <section class="rt-header">
      <div class="rt-head-left">
        <h1 class="rt-title">实时数仓流监测</h1>
        <p class="rt-subtitle">
          ODS → DWD → CEP / Lookup Join → DWS 5m 滚动窗口 → ADS 告警与 DLQ 死信分流
        </p>
      </div>
      <div class="rt-head-right">
        <span class="status-pill" :title="data.engine_note || ''">
          <span class="status-dot" :class="data.engine === 'python_reference_pipeline' ? 'dot-amber' : 'dot-teal'"></span>
          <span>{{ engineLabel }}</span>
        </span>
        <span class="status-pill" :title="`探活目标: ${data.clickhouse_probe_target || 'localhost:8123'}`">
          <span class="status-dot" :class="data.data_source_mode === 'clickhouse_live' ? 'dot-teal' : (data.clickhouse_connected ? 'dot-amber' : 'dot-muted')"></span>
          <span>{{ chStatusLabel }}</span>
        </span>
        <button
          :class="['btn-secondary rt-refresh-btn', { 'rt-poll-active': autoPoll }]"
          @click="toggleAutoPoll"
          title="每 10 秒自动轮询 /api/realtime/overview"
        >
          <span class="status-dot" :class="autoPoll ? 'dot-teal' : 'dot-muted'"></span>
          <span>{{ autoPoll ? '轮询中 10s' : '自动刷新' }}</span>
        </button>
        <button class="btn-secondary rt-refresh-btn" :disabled="loading" @click="loadOverview">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" :class="{ spin: loading }">
            <polyline points="23 4 23 10 17 10"/><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"/>
          </svg>
          <span>刷新</span>
        </button>
      </div>
    </section>

    <div v-if="errorMsg" class="rt-banner rt-banner--err">
      <span>加载实时数仓快照失败：{{ errorMsg }}</span>
      <button class="btn-secondary btn-xs" @click="loadOverview">重试</button>
    </div>

    <!-- KPI 指标带 -->
    <section class="rt-kpi-grid">
      <KpiCard label="总输入事件" :value="data.total_events_in" unit="条" color="sky" />
      <KpiCard label="DWD 有效入仓" :value="data.dwd_valid_events" unit="条" color="teal" />
      <KpiCard label="状态去重丢弃" :value="data.duplicate_events_dropped" unit="条" color="amber" />
      <KpiCard label="CEP 重症升级" :value="data.cep_critical_alerts" unit="条" color="rose" />
      <KpiCard label="告警静默收敛" :value="data.alerts_suppressed" unit="条" color="lavender" />
      <KpiCard label="Lookup 缓存命中率" :value="hitRateDisplay" unit="%" color="teal" />
    </section>

    <!-- 主图区：2 列 -->
    <section class="rt-two-col">
      <PanelCard title="CEP 告警收敛与防风暴漏斗" :sub="suppressionSub">
        <EChart v-if="!loading" :option="cepFunnelOption" height="280px" />
        <div v-else class="state-loading">Loading…</div>
      </PanelCard>

      <PanelCard title="DLQ 死信拦截原因分布" :sub="`共拦截 ${totalDlq.toLocaleString('en-US')} 条`">
        <EChart v-if="!loading && dlqEntries.length" :option="dlqChartOption" height="280px" />
        <div v-else-if="loading" class="state-loading">Loading…</div>
        <div v-else class="state-empty">暂无死信拦截记录</div>
      </PanelCard>
    </section>

    <!-- 第二行：窗口趋势 + 引擎参数摘要 -->
    <section class="rt-two-col">
      <PanelCard title="5 分钟 DWS 窗口聚合对比" :sub="aggSub">
        <div class="seg-toggle-wrap">
          <div class="seg-toggle" role="tablist" aria-label="聚合维度">
            <button
              :class="['seg-btn', { active: aggDim === 'region' }]"
              @click="aggDim = 'region'"
            >按区域</button>
            <button
              :class="['seg-btn', { active: aggDim === 'device_model' }]"
              @click="aggDim = 'device_model'"
            >按设备</button>
          </div>
        </div>
        <EChart v-if="!loading && aggregatedGroups.length" :option="dwsAggOption" height="252px" />
        <div v-else-if="loading" class="state-loading">Loading…</div>
        <div v-else class="state-empty">暂无窗口样本</div>
      </PanelCard>

      <PanelCard title="流算子基准与微批参数" :sub="data.generated_at ? `快照 ${data.generated_at}` : ''">
        <div class="spec-list">
          <div class="spec-row">
            <span class="spec-key">评估引擎</span>
            <span class="spec-val mono">{{ data.engine || 'python_reference_pipeline' }}</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">单机参考吞吐</span>
            <span class="spec-val mono">{{ fmtNum(data.throughput_events_per_sec) }} EPS</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">平均单事件延迟</span>
            <span class="spec-val mono">{{ data.avg_per_event_latency_ms ?? '--' }} ms</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">DWS 5m 产出窗口</span>
            <span class="spec-val mono">{{ fmtInt(data.dws_5min_windows_emitted) }} 个</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">ClickHouse 攒批写入</span>
            <span class="spec-val mono">{{ fmtInt(data.clickhouse_http_batches) }} 次 (batch={{ data.clickhouse_batch_size || 500 }})</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">HTTP 批写载荷</span>
            <span class="spec-val mono">{{ data.clickhouse_payload_mb ?? '--' }} MB</span>
          </div>
          <div class="spec-row">
            <span class="spec-key">Lookup LRU 命中 / 未命中</span>
            <span class="spec-val mono">{{ fmtInt(data.lookup_cache_hits) }} / {{ fmtInt(data.lookup_cache_misses) }}</span>
          </div>
        </div>
        <p class="honest-note">
          {{ data.engine_note || '单机 Python 参考流算子压测（镜像 Flink 1.19 Watermark / CEP / Lookup Join 语义）；集群吞吐需在 Kafka+Flink+ClickHouse 容器环境实测。' }}
        </p>
      </PanelCard>
    </section>

    <!-- 底部明细表：DWS 5 分钟滚动窗口 -->
    <PanelCard title="5 分钟滚动窗口明细" :sub="`共 ${filteredWindows.length} 条样本窗口`">
      <div class="table-toolbar">
        <select v-model="selectedRegion" class="region-select" aria-label="按区域筛选">
          <option value="">全部区域</option>
          <option v-for="r in regionOptions" :key="r" :value="r">{{ r }}</option>
        </select>
        <select v-model="selectedDevice" class="region-select" aria-label="按设备筛选">
          <option value="">全部设备</option>
          <option v-for="d in deviceOptions" :key="d" :value="d">{{ d }}</option>
        </select>
      </div>

      <div class="table-wrap">
        <table class="obs-table">
          <thead>
            <tr>
              <th>窗口起始</th>
              <th>区域</th>
              <th>设备型号</th>
              <th class="num">事件数</th>
              <th class="num">去重 UV</th>
              <th class="num">平均睡眠分</th>
              <th class="num">最低血氧均值</th>
              <th class="num">压力均值</th>
              <th class="num">高危数</th>
              <th class="num">高危率</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(row, idx) in pagedWindows" :key="`${row.window_start}-${row.region}-${row.device_model}-${idx}`">
              <td class="mono muted">{{ shortTime(row.window_start) }}–{{ shortClock(row.window_end) }}</td>
              <td>{{ row.region }}</td>
              <td class="mono">{{ row.device_model }}</td>
              <td class="num mono">{{ fmtInt(row.event_count) }}</td>
              <td class="num mono">{{ fmtInt(row.unique_users) }}</td>
              <td class="num mono">{{ row.avg_sleep_score?.toFixed(2) }}</td>
              <td class="num mono">{{ row.avg_spo2_min?.toFixed(2) }}%</td>
              <td class="num mono">{{ row.avg_stress_score?.toFixed(2) }}</td>
              <td class="num mono">{{ fmtInt(row.high_risk_count) }}</td>
              <td class="num mono">
                <span :class="['tag', row.high_risk_rate_pct >= 16 ? 'tag-rose' : row.high_risk_rate_pct >= 13 ? 'tag-amber' : 'tag-teal']">
                  {{ row.high_risk_rate_pct?.toFixed(2) }}%
                </span>
              </td>
            </tr>
            <tr v-if="!pagedWindows.length">
              <td colspan="10" class="empty-cell">当前筛选条件下暂无窗口数据</td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="pager-bar" v-if="totalPages > 1">
        <span class="pager-info">第 {{ page }} / {{ totalPages }} 页</span>
        <div class="pager-btns">
          <button class="pager-btn" :disabled="page <= 1" @click="page--">上一页</button>
          <button class="pager-btn" :disabled="page >= totalPages" @click="page++">下一页</button>
        </div>
      </div>
    </PanelCard>
  </div>
</template>

<script setup>
import { ref, computed, watch, onMounted, onBeforeUnmount } from 'vue'
import KpiCard from '../components/KpiCard.vue'
import PanelCard from '../components/PanelCard.vue'
import EChart from '../components/EChart.vue'
import { getRealtimeOverview } from '../api/realtime'
import { baseGrid, baseTooltip, categoryAxis, valueAxis, baseLegend } from '../styles/chartTheme'

const loading = ref(true)
const errorMsg = ref('')
const autoPoll = ref(false)
let pollTimer = null
const data = ref({
  engine: 'python_reference_pipeline',
  clickhouse_connected: false,
  total_events_in: 0,
  dwd_valid_events: 0,
  duplicate_events_dropped: 0,
  dlq_dirty_intercepted: 0,
  dlq_late_intercepted: 0,
  dlq_reason_counts: {},
  raw_alert_candidates: 0,
  cep_critical_alerts: 0,
  alerts_suppressed: 0,
  ads_high_risk_alerts: 0,
  lookup_cache_hits: 0,
  lookup_cache_misses: 0,
  lookup_cache_hit_rate_pct: 0,
  dws_sample_windows: []
})

const aggDim = ref('region')
const selectedRegion = ref('')
const selectedDevice = ref('')
const page = ref(1)
const PAGE_SIZE = 10

const DLQ_LABEL_MAP = {
  spo2_out_of_bounds: '血氧越界脏数据',
  late_behind_watermark: '超 Watermark\n迟到',
  missing_user_id: '缺失用户 ID',
  sleep_score_out_of_bounds: '睡眠分越界'
}

const engineLabel = computed(() => {
  if (data.value.engine === 'clickhouse_live_stream') return 'ClickHouse 实时直查'
  if (data.value.engine === 'python_reference_pipeline') return 'Python 参考流算子基线'
  return data.value.engine || '未知引擎'
})

const chStatusLabel = computed(() => {
  if (data.value.data_source_mode === 'clickhouse_live') return 'ClickHouse 实时在线'
  if (data.value.clickhouse_connected) return 'ClickHouse 在线 · 快照回退'
  return 'ClickHouse 离线 · 快照模式'
})

const hitRateDisplay = computed(() => {
  if (data.value.lookup_cache_hit_rate_pct === null || data.value.lookup_cache_hit_rate_pct === undefined) return '--'
  const v = Number(data.value.lookup_cache_hit_rate_pct)
  return Number.isFinite(v) ? v.toFixed(1) : '--'
})

const suppressionSub = computed(() => {
  const raw = Number(data.value.raw_alert_candidates) || 0
  const sup = Number(data.value.alerts_suppressed) || 0
  if (!raw) return '900s 冷却防风暴'
  return `900s 冷却抑制率 ${((sup / raw) * 100).toFixed(1)}%`
})

const dlqEntries = computed(() => {
  const counts = data.value.dlq_reason_counts || {}
  return Object.entries(counts)
    .map(([key, value]) => ({
      key,
      label: DLQ_LABEL_MAP[key] || key,
      value: Number(value) || 0
    }))
    .sort((a, b) => b.value - a.value)
})

const totalDlq = computed(() => dlqEntries.value.reduce((s, x) => s + x.value, 0))

const cepFunnelOption = computed(() => {
  const rows = [
    { name: '实际推送 ADS', value: Number(data.value.ads_high_risk_alerts) || 0, color: '#34d399' },
    { name: '静默冷却抑制', value: Number(data.value.alerts_suppressed) || 0, color: '#a78bfa' },
    { name: 'CEP 重症升级', value: Number(data.value.cep_critical_alerts) || 0, color: '#f87171' },
    { name: '单点候选告警', value: Number(data.value.raw_alert_candidates) || 0, color: '#60a5fa' }
  ]
  return {
    tooltip: baseTooltip({ trigger: 'axis', axisPointer: { type: 'shadow' } }),
    grid: baseGrid({ left: 16, right: 54, top: 18, bottom: 16 }),
    xAxis: valueAxis({ splitNumber: 3 }),
    yAxis: categoryAxis({ data: rows.map(r => r.name), axisLabel: { color: '#d4d4d8', fontSize: 12, margin: 12 } }),
    series: [{
      type: 'bar',
      barWidth: 20,
      data: rows.map(r => ({
        value: r.value,
        itemStyle: { color: r.color, borderRadius: [0, 5, 5, 0] }
      })),
      label: {
        show: true,
        position: 'right',
        color: '#a1a1aa',
        fontFamily: 'JetBrains Mono, monospace',
        fontSize: 11,
        formatter: ({ value }) => Number(value).toLocaleString('en-US')
      }
    }]
  }
})

const dlqChartOption = computed(() => ({
  tooltip: baseTooltip({ trigger: 'axis', axisPointer: { type: 'shadow' } }),
  grid: baseGrid({ left: 16, right: 20, top: 28, bottom: 26 }),
  xAxis: categoryAxis({
    data: dlqEntries.value.map(d => d.label),
    axisLabel: { color: '#a1a1aa', fontSize: 10.5, margin: 10, interval: 0, lineHeight: 14 }
  }),
  yAxis: valueAxis({ splitNumber: 4 }),
  series: [{
    name: '拦截条数',
    type: 'bar',
    barMaxWidth: 52,
    data: dlqEntries.value.map((d, i) => ({
      value: d.value,
      itemStyle: {
        color: i === 0 ? '#f87171' : '#f59e0b',
        borderRadius: [5, 5, 0, 0]
      }
    })),
    label: {
      show: true,
      position: 'top',
      color: '#d4d4d8',
      fontFamily: 'JetBrains Mono, monospace',
      fontSize: 11,
      formatter: ({ value }) => Number(value).toLocaleString('en-US')
    }
  }]
}))

const sampleWindows = computed(() => Array.isArray(data.value.dws_sample_windows) ? data.value.dws_sample_windows : [])

const regionOptions = computed(() => [...new Set(sampleWindows.value.map(r => r.region).filter(Boolean))])
const deviceOptions = computed(() => [...new Set(sampleWindows.value.map(r => r.device_model).filter(Boolean))])

const aggSub = computed(() => aggDim.value === 'region' ? '平均睡眠分 vs 高危率 (%)' : '不同设备型号指标分布')

const aggregatedGroups = computed(() => {
  const buckets = new Map()
  for (const row of sampleWindows.value) {
    const key = row[aggDim.value] || '未知'
    if (!buckets.has(key)) {
      buckets.set(key, { key, events: 0, scoreSum: 0, highRisk: 0 })
    }
    const b = buckets.get(key)
    const cnt = Number(row.event_count) || 0
    b.events += cnt
    b.scoreSum += (Number(row.avg_sleep_score) || 0) * cnt
    b.highRisk += Number(row.high_risk_count) || 0
  }
  return [...buckets.values()].map(b => ({
    key: b.key,
    avgScore: b.events ? Number((b.scoreSum / b.events).toFixed(2)) : 0,
    highRiskRate: b.events ? Number(((b.highRisk / b.events) * 100).toFixed(2)) : 0
  }))
})

const dwsAggOption = computed(() => {
  const isDevice = aggDim.value === 'device_model'
  return {
    tooltip: baseTooltip({ trigger: 'axis' }),
    legend: baseLegend({ top: 0, left: 'center', right: 'auto' }),
    grid: baseGrid({ left: isDevice ? 26 : 12, right: 12, top: 44, bottom: isDevice ? 42 : 22 }),
    xAxis: categoryAxis({
      data: aggregatedGroups.value.map(g => g.key),
      axisLabel: {
        color: '#a1a1aa',
        fontSize: isDevice ? 10 : 11,
        margin: 10,
        interval: 0,
        rotate: isDevice ? 22 : 0
      }
    }),
    yAxis: [
      valueAxis({ name: '分', min: 55, max: 60, nameGap: 10, nameTextStyle: { color: '#71717a', fontSize: 10 } }),
      valueAxis({ name: '%', min: 0, max: 25, nameGap: 10, splitLine: { show: false }, nameTextStyle: { color: '#71717a', fontSize: 10 } })
    ],
    series: [
      {
        name: '平均睡眠分',
        type: 'bar',
        barMaxWidth: 26,
        itemStyle: { color: '#60a5fa', borderRadius: [4, 4, 0, 0] },
        data: aggregatedGroups.value.map(g => g.avgScore)
      },
      {
        name: '高危率 (%)',
        type: 'line',
        yAxisIndex: 1,
        smooth: true,
        symbolSize: 6,
        itemStyle: { color: '#f87171' },
        lineStyle: { width: 2, color: '#f87171' },
        data: aggregatedGroups.value.map(g => g.highRiskRate)
      }
    ]
  }
})

const filteredWindows = computed(() =>
  sampleWindows.value.filter(r =>
    (!selectedRegion.value || r.region === selectedRegion.value) &&
    (!selectedDevice.value || r.device_model === selectedDevice.value)
  )
)

const totalPages = computed(() => Math.max(1, Math.ceil(filteredWindows.value.length / PAGE_SIZE)))
const pagedWindows = computed(() => {
  const start = (page.value - 1) * PAGE_SIZE
  return filteredWindows.value.slice(start, start + PAGE_SIZE)
})

watch([selectedRegion, selectedDevice], () => { page.value = 1 })

function fmtInt(v) {
  if (v === null || v === undefined) return '--'
  const n = Number(v)
  return Number.isFinite(n) ? Math.round(n).toLocaleString('en-US') : '--'
}

function fmtNum(v) {
  if (v === null || v === undefined) return '--'
  const n = Number(v)
  return Number.isFinite(n) ? n.toLocaleString('en-US', { maximumFractionDigits: 1 }) : '--'
}

function shortTime(ts) {
  if (!ts) return '--'
  return String(ts).slice(5, 16)
}

function shortClock(ts) {
  if (!ts) return '--'
  return String(ts).slice(11, 16)
}

async function loadOverview() {
  loading.value = true
  errorMsg.value = ''
  try {
    const res = await getRealtimeOverview()
    if (res) data.value = res
  } catch (err) {
    errorMsg.value = err?.message || '无法连接后端服务'
  } finally {
    loading.value = false
  }
}

function toggleAutoPoll() {
  autoPoll.value = !autoPoll.value
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
  if (autoPoll.value) {
    loadOverview()
    pollTimer = setInterval(loadOverview, 10000)
  }
}

onMounted(loadOverview)
onBeforeUnmount(() => {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
})
</script>

<style scoped>
.rt-page {
  display: flex;
  flex-direction: column;
  gap: 14px;
  min-width: 0;
}

.rt-header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
}

.rt-head-left { min-width: 0; }
.rt-title {
  margin: 0;
  font-size: 20px;
  font-weight: 600;
  letter-spacing: -0.02em;
  color: var(--text-primary);
}
.rt-subtitle {
  margin: 4px 0 0;
  font-size: 12.5px;
  color: var(--text-muted);
}

.rt-head-right {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.status-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 30px;
  padding: 0 11px;
  border-radius: 999px;
  border: 1px solid var(--border-subtle);
  background: var(--bg-surface);
  color: var(--text-secondary);
  font-size: 11.5px;
  white-space: nowrap;
}
.status-dot { width: 6px; height: 6px; border-radius: 50%; flex-shrink: 0; }
.dot-teal { background: var(--accent-teal); }
.dot-amber { background: var(--accent-amber); }
.dot-muted { background: var(--text-muted); }

.rt-refresh-btn {
  height: 30px;
  min-height: 30px;
  padding: 0 12px;
  font-size: 12px;
  gap: 6px;
}
.rt-refresh-btn svg { width: 13px; height: 13px; }
.rt-poll-active { border-color: rgba(52, 211, 153, 0.35); color: var(--text-primary); }
.spin { animation: rt-spin 0.8s linear infinite; }
@keyframes rt-spin { to { transform: rotate(360deg); } }

.rt-banner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 14px;
  border-radius: 9px;
  font-size: 12.5px;
}
.rt-banner--err {
  background: rgba(248, 113, 113, 0.1);
  border: 1px solid rgba(248, 113, 113, 0.25);
  color: var(--accent-rose);
}

.rt-kpi-grid {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  gap: 12px;
  min-width: 0;
}

.rt-two-col {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
  gap: 14px;
  min-width: 0;
}

.seg-toggle-wrap {
  display: flex;
  justify-content: flex-end;
  margin-bottom: 4px;
}
.seg-toggle {
  display: inline-flex;
  padding: 2px;
  border-radius: 7px;
  background: var(--bg-canvas);
  border: 1px solid var(--border-subtle);
}
.seg-btn {
  border: none;
  background: transparent;
  color: var(--text-muted);
  font-size: 11.5px;
  padding: 4px 10px;
  border-radius: 5px;
  cursor: pointer;
  transition: all 0.15s;
}
.seg-btn.active {
  background: var(--bg-elevated);
  color: var(--text-primary);
  font-weight: 500;
}

.spec-list {
  display: flex;
  flex-direction: column;
}
.spec-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 9px 0;
  border-bottom: 1px solid var(--border-subtle);
  font-size: 12.5px;
}
.spec-key { color: var(--text-muted); }
.spec-val { color: var(--text-primary); text-align: right; }

.honest-note {
  margin: 14px 0 0;
  padding: 10px 12px;
  border-radius: 8px;
  background: rgba(245, 158, 11, 0.06);
  border: 1px solid rgba(245, 158, 11, 0.18);
  color: var(--text-secondary);
  font-size: 11.5px;
  line-height: 1.5;
}

.table-toolbar {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 12px;
  flex-wrap: wrap;
}
.region-select {
  width: 150px;
  padding: 6px 10px;
  font-size: 12px;
}

.table-wrap {
  width: 100%;
  overflow-x: auto;
}
.obs-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
}
.obs-table th {
  text-align: left;
  padding: 9px 10px;
  color: var(--text-muted);
  font-weight: 500;
  font-size: 11.5px;
  border-bottom: 1px solid var(--border-default);
  white-space: nowrap;
}
.obs-table td {
  padding: 9px 10px;
  border-bottom: 1px solid var(--border-subtle);
  color: var(--text-prose);
  white-space: nowrap;
}
.obs-table tbody tr:hover td {
  background: rgba(255, 255, 255, 0.02);
}
.num { text-align: right !important; }
.mono { font-family: var(--font-mono); font-variant-numeric: tabular-nums; }
.muted { color: var(--text-muted) !important; }
.empty-cell { text-align: center; color: var(--text-muted); padding: 28px 12px !important; }

.pager-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid var(--border-subtle);
}
.pager-info { font-family: var(--font-mono); font-size: 11.5px; color: var(--text-muted); }
.pager-btns { display: flex; gap: 6px; }
.pager-btn {
  padding: 4px 12px;
  border-radius: 6px;
  border: 1px solid var(--border-default);
  background: var(--bg-elevated);
  color: var(--text-secondary);
  font-size: 12px;
  cursor: pointer;
}
.pager-btn:hover:not(:disabled) { color: var(--text-primary); border-color: var(--border-focus); }
.pager-btn:disabled { opacity: 0.35; cursor: not-allowed; }

@media (max-width: 1200px) {
  .rt-kpi-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); }
}
@media (max-width: 960px) {
  .rt-two-col { grid-template-columns: minmax(0, 1fr); }
}
@media (max-width: 640px) {
  .rt-kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .region-select { flex: 1; min-width: 120px; }
}
</style>
