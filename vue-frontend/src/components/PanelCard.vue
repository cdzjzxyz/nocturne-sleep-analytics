<template>
  <section
    class="panel-card"
    :class="{ 'panel-card--span': span }"
    :style="span ? { gridColumn: `span ${span}` } : {}"
  >
    <div class="panel-head" v-if="title">
      <h3 class="panel-title">{{ title }}</h3>
      <span v-if="sub" class="panel-sub">{{ sub }}</span>
    </div>
    <div class="panel-body">
      <div v-if="loading" class="state-loading">Loading…</div>
      <div v-else-if="empty" class="state-empty">No data</div>
      <slot v-else />
    </div>
  </section>
</template>

<script setup>
defineProps({
  title: { type: String, default: '' },
  sub: { type: String, default: '' },
  span: { type: Number, default: 0 },
  loading: { type: Boolean, default: false },
  empty: { type: Boolean, default: false }
})
</script>

<style scoped>
.panel-card {
  background: var(--bg-surface);
  border: 1px solid var(--border-subtle);
  border-radius: 12px;
  padding: 18px 20px;
  box-shadow: var(--inner-sheen);
  position: relative;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  min-width: 0;
  transition: border-color 0.16s ease;
}

.panel-card:hover {
  border-color: var(--border-default);
}

.panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 16px;
  gap: 10px;
}

.panel-title {
  font-size: 14px;
  font-weight: 600;
  color: var(--text-primary);
  margin: 0;
  letter-spacing: -0.01em;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.panel-sub {
  font-size: 11px;
  color: var(--text-muted);
  white-space: nowrap;
  flex-shrink: 0;
}

.panel-body {
  flex: 1;
  display: flex;
  flex-direction: column;
  min-height: 0;
  min-width: 0;
}
</style>
