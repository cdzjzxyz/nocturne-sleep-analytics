<template>
  <div
    class="dashboard-shell"
    :class="{
      'shell--collapsed': showNavBar && sidebarCollapsed,
      'shell--public': !showNavBar
    }"
  >
    <NavBar v-if="showNavBar" :collapsed="sidebarCollapsed" @open-ai="aiOpen = true" />

    <div class="dashboard-content">
      <header class="top-header" v-if="showNavBar">
        <div class="topbar-left">
          <button class="top-ghost-btn desktop-only" @click="toggleSidebar" title="折叠 / 展开左侧导航">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="18" height="18" rx="2"/><line x1="9" y1="3" x2="9" y2="21"/></svg>
          </button>
          <span class="crumb-root">Nocturne</span>
          <span class="crumb-sep">/</span>
          <strong class="crumb-current">{{ currentRouteTitle }}</strong>
        </div>

        <div class="topbar-right">
          <span class="header-clock">{{ now }}</span>
          <button :class="['top-ghost-btn', { active: aiOpen }]" @click="aiOpen = !aiOpen" title="打开或收起 AI 睡眠诊断助手">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>
            <span>AI 诊断</span>
          </button>
        </div>
      </header>

      <main class="dashboard-main" :style="{ padding: showNavBar ? undefined : '0' }">
        <div :class="showNavBar ? 'dashboard-main-inner' : ''">
          <router-view />
        </div>
      </main>
    </div>

    <AiAssistant v-if="showNavBar" :open="aiOpen" @close="aiOpen = false" />
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { useRoute } from 'vue-router'
import NavBar from './components/NavBar.vue'
import AiAssistant from './components/AiAssistant.vue'

const route = useRoute()
const showNavBar = computed(() => route.path !== '/login')
const currentRouteTitle = computed(() => route.meta?.title || '睡眠健康总览')

const sidebarCollapsed = ref(localStorage.getItem('sidebar_collapsed') === 'true')
const aiOpen = ref(false)

function toggleSidebar() {
  sidebarCollapsed.value = !sidebarCollapsed.value
  localStorage.setItem('sidebar_collapsed', sidebarCollapsed.value ? 'true' : 'false')
  setTimeout(() => window.dispatchEvent(new Event('resize')), 220)
}

const now = ref('')
let timer = null
const tick = () => {
  const d = new Date()
  const pad = n => String(n).padStart(2, '0')
  now.value = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}
onMounted(() => { tick(); timer = setInterval(tick, 1000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.topbar-left {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  color: var(--text-muted);
  min-width: 0;
}
.crumb-current {
  color: var(--text-primary);
  font-weight: 500;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.topbar-right {
  display: flex;
  align-items: center;
  gap: 12px;
  flex-shrink: 0;
}
.top-ghost-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  height: 30px;
  padding: 0 10px;
  border-radius: 7px;
  border: 1px solid var(--border-subtle);
  background: transparent;
  color: var(--text-secondary);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
  white-space: nowrap;
}
.top-ghost-btn svg { width: 14px; height: 14px; }
.top-ghost-btn:hover, .top-ghost-btn.active {
  background: var(--bg-elevated);
  border-color: var(--border-default);
  color: var(--text-primary);
}
@media (max-width: 767px) {
  .desktop-only, .crumb-root, .crumb-sep { display: none !important; }
}
</style>
