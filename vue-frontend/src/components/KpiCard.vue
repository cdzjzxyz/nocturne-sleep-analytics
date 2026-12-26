<template>
  <div class="kpi-card">
    <div class="kpi-top">
      <span class="kpi-label">{{ label }}</span>
      <span class="kpi-dot" :style="{ background: accentColor }"></span>
    </div>
    <div class="kpi-bottom">
      <span class="kpi-value">{{ displayValue }}</span>
      <span class="kpi-unit" v-if="unit">{{ unit }}</span>
    </div>
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  label: String,
  value: [String, Number],
  unit: String,
  color: { type: String, default: 'amber' }
})

const accentColor = computed(() => {
  const map = {
    amber: 'var(--accent-amber)',
    sky: 'var(--accent-sky)',
    rose: 'var(--accent-rose)',
    teal: 'var(--accent-teal)',
    lavender: 'var(--accent-lavender)'
  }
  return map[props.color] || 'var(--accent-amber)'
})

const displayValue = computed(() => {
  if (props.value === null || props.value === undefined || props.value === '--') return '--'
  if (typeof props.value === 'string' && (props.value.includes('h') || props.value.includes('m'))) {
    return props.value
  }
  const n = Number(props.value)
  if (isNaN(n)) return props.value
  if (n % 1 !== 0) return n.toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: 1 })
  return n.toLocaleString('en-US')
})
</script>

<style scoped>
.kpi-card {
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 10px;
  padding: 16px 18px;
  background: var(--bg-surface);
  border: 1px solid var(--border-subtle);
  border-radius: 11px;
  box-shadow: var(--inner-sheen);
  min-width: 0;
  transition: border-color 0.16s ease;
}

.kpi-card:hover {
  border-color: var(--border-default);
}

.kpi-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.kpi-label {
  font-size: 12px;
  font-weight: 500;
  color: var(--text-muted);
}

.kpi-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  flex-shrink: 0;
}

.kpi-bottom {
  display: flex;
  align-items: baseline;
  gap: 5px;
}

.kpi-value {
  font-family: var(--font-mono);
  font-size: 26px;
  font-weight: 600;
  line-height: 1.1;
  color: var(--text-primary);
  letter-spacing: -0.02em;
  font-variant-numeric: tabular-nums;
}

.kpi-unit {
  font-size: 12px;
  color: var(--text-muted);
}
</style>
