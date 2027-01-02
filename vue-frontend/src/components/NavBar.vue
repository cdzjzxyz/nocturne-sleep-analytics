<template>
  <aside class="sidebar" :class="{ 'sidebar--collapsed': collapsed }">
    <div class="brand-row">
      <div class="brand-mark">
        <span class="brand-icon" aria-hidden="true">
          <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
            <path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/>
          </svg>
        </span>
        <span>Nocturne</span>
      </div>
      <span class="brand-ver">Sleep</span>
    </div>

    <div class="nav-group">
      <div class="nav-section">监测工作区</div>
      <router-link
        v-for="item in menuItems"
        :key="item.path"
        :to="item.path"
        class="nav-item"
        active-class="nav-item--active"
      >
        <svg v-if="item.id === 's1'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="20" x2="18" y2="10"/><line x1="12" y1="20" x2="12" y2="4"/><line x1="6" y1="20" x2="6" y2="14"/></svg>
        <svg v-else-if="item.id === 's2'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>
        <svg v-else-if="item.id === 's3'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="18" cy="5" r="3"/><circle cx="6" cy="12" r="3"/><circle cx="18" cy="19" r="3"/><line x1="8.59" y1="13.51" x2="15.42" y2="17.49"/><line x1="15.41" y1="6.51" x2="8.59" y2="10.49"/></svg>
        <svg v-else-if="item.id === 's4'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>
        <svg v-else-if="item.id === 's5'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
        <svg v-else viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M13 2L3 14h9l-1 8 10-12h-9l1-8z"/></svg>
        <span class="nav-label">{{ item.label }}</span>
      </router-link>
    </div>

    <div class="sidebar-spacer"></div>

    <div class="sidebar-footer">
      <button class="rail-action" @click="$emit('open-ai')">
        <span class="rail-action-left">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>
          AI 睡眠诊断
        </span>
        <span class="rail-tag">CBT-I</span>
      </button>

      <div class="account-row" v-if="username">
        <div class="account-meta">
          <span class="pulse-dot"></span>
          <span class="username">{{ username }}</span>
        </div>
        <button class="logout-icon-btn" @click="handleLogout" title="退出登录" aria-label="退出登录">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" y1="12" x2="9" y2="12"/></svg>
        </button>
      </div>
    </div>
  </aside>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import request from '../api/request'

defineProps({ collapsed: { type: Boolean, default: false } })
defineEmits(['open-ai'])

const router = useRouter()
const username = ref(localStorage.getItem('username') || '')

const menuItems = [
  { id: 's1', path: '/screen1', label: '睡眠总览' },
  { id: 's2', path: '/screen2', label: '个人画像' },
  { id: 's3', path: '/screen3', label: '因子关联' },
  { id: 's4', path: '/screen4', label: '诊断预测' },
  { id: 's5', path: '/screen5', label: '极速检索' },
  { id: 's6', path: '/screen6', label: '实时监控' }
]

function handleLogout() {
  localStorage.removeItem('token')
  localStorage.removeItem('username')
  router.push('/login')
}

onMounted(async () => {
  if (!username.value && localStorage.getItem('token')) {
    try {
      const res = await request.get('/auth/info')
      if (res && res.username) {
        username.value = res.username
        localStorage.setItem('username', res.username)
      }
    } catch (_) {}
  }
})
</script>

<style scoped>
.sidebar {
  background: var(--bg-sidebar);
  border-right: 1px solid var(--border-subtle);
  display: flex;
  flex-direction: column;
  height: 100dvh;
  padding: 16px 12px 14px;
  gap: 18px;
  min-width: 0;
  overflow-y: auto;
  transition: opacity 0.16s ease;
}

.sidebar--collapsed {
  opacity: 0;
  pointer-events: none;
  padding-left: 0;
  padding-right: 0;
  border-right-color: transparent;
}

.brand-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 2px 8px;
}
.brand-mark {
  display: inline-flex;
  align-items: center;
  gap: 9px;
  font-size: 14px;
  font-weight: 600;
  letter-spacing: -0.02em;
  color: var(--text-primary);
}
.brand-icon {
  width: 22px;
  height: 22px;
  border-radius: 6px;
  background: var(--text-primary);
  color: var(--bg-canvas);
  display: grid;
  place-items: center;
  flex-shrink: 0;
}
.brand-ver { font-family: var(--font-mono); font-size: 10.5px; color: var(--text-muted); }

.nav-group { display: flex; flex-direction: column; gap: 2px; }
.nav-section { font-size: 11px; font-weight: 500; color: var(--text-muted); padding: 0 10px 6px; }

.nav-item {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 10px;
  border-radius: 7px;
  border: 1px solid transparent;
  color: var(--text-secondary);
  font-size: 13px;
  font-weight: 450;
  transition: background 0.15s, color 0.15s;
}
.nav-item svg { width: 15px; height: 15px; opacity: 0.65; flex-shrink: 0; }
.nav-item:hover { background: var(--bg-surface); color: var(--text-primary); }
.nav-item--active {
  background: var(--bg-elevated);
  border-color: var(--border-subtle);
  color: var(--text-primary);
  font-weight: 500;
}
.nav-item--active svg { opacity: 1; }
.nav-label { white-space: nowrap; }

.sidebar-spacer { flex: 1; }

.sidebar-footer {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding-top: 12px;
  border-top: 1px solid var(--border-subtle);
}

.rail-action {
  display: flex;
  align-items: center;
  justify-content: space-between;
  width: 100%;
  padding: 7px 10px;
  border-radius: 7px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--text-secondary);
  font-size: 12.5px;
  cursor: pointer;
  transition: background 0.15s, color 0.15s;
}
.rail-action:hover { background: var(--bg-elevated); color: var(--text-primary); }
.rail-action-left { display: inline-flex; align-items: center; gap: 8px; }
.rail-action svg { width: 14px; height: 14px; opacity: 0.75; }
.rail-tag { font-family: var(--font-mono); font-size: 10.5px; color: var(--text-muted); }

.account-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 6px 10px 2px;
  gap: 8px;
}
.account-meta { display: inline-flex; align-items: center; gap: 7px; min-width: 0; }
.pulse-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--accent-teal);
  box-shadow: 0 0 8px rgba(52, 211, 153, 0.55);
  flex-shrink: 0;
}
.username { font-size: 12px; color: var(--text-secondary); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.logout-icon-btn {
  width: 26px;
  height: 26px;
  border-radius: 6px;
  border: none;
  background: transparent;
  color: var(--text-muted);
  display: grid;
  place-items: center;
  cursor: pointer;
}
.logout-icon-btn svg { width: 14px; height: 14px; }
.logout-icon-btn:hover { background: var(--bg-surface); color: var(--accent-rose); }

@media (max-width: 767px) {
  .sidebar {
    grid-row: 2;
    flex-direction: row;
    align-items: center;
    height: 58px;
    padding: 4px 6px;
    gap: 0;
    border-right: none;
    border-top: 1px solid var(--border-subtle);
    overflow: hidden;
  }
  .brand-row, .nav-section, .sidebar-spacer, .sidebar-footer { display: none !important; }
  .nav-group { flex-direction: row; width: 100%; justify-content: space-around; gap: 2px; }
  .nav-item {
    flex: 1;
    flex-direction: column;
    justify-content: center;
    align-items: center;
    gap: 2px;
    min-height: 46px;
    padding: 4px 1px;
    font-size: 9.5px;
    min-width: 0;
  }
  .nav-item svg { width: 15px; height: 15px; }
}
</style>
