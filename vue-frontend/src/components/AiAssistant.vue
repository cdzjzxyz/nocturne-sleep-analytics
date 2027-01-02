<template>
  <div v-if="open" class="drawer-root">
    <div class="drawer-backdrop" @click="$emit('close')"></div>
    <aside class="ai-drawer" role="dialog" aria-label="睡眠健康 AI 诊断助手">
      <div class="chat-header">
        <div class="header-meta">
          <span class="avatar-box" aria-hidden="true">
            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>
          </span>
          <div>
            <div class="header-title">睡眠健康 AI 诊断助手</div>
            <div class="header-sub">
              <span class="status-dot"></span>
              {{ submitting ? '正在调用工具并流式生成…' : 'Tool Calling · MySQL 实时检索 + PMML 推理' }}
            </div>
          </div>
        </div>
        <div class="header-actions">
          <button class="icon-btn" @click="chatList = []" title="清空对话" aria-label="清空对话">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/></svg>
          </button>
          <button class="icon-btn" @click="$emit('close')" title="关闭抽屉" aria-label="关闭抽屉">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
          </button>
        </div>
      </div>

      <div class="chat-messages" ref="msgListRef">
        <div v-if="chatList.length === 0" class="welcome-stage">
          <div class="welcome-title">Nocturne AI · 睡眠健康诊断智能体</div>
          <p class="welcome-desc">支持管理员全量人群分析、按 user_id 检索个人监测画像，以及直接调用 PMML 随机森林模型进行参数模拟预测。</p>
          <div class="quick-list">
            <button v-for="(tag, idx) in quickPrompts" :key="idx" class="quick-row" @click="sendQuickPrompt(tag)">
              <span>{{ tag }}</span>
              <span class="arrow">→</span>
            </button>
          </div>
        </div>

        <div v-for="(msg, index) in chatList" :key="index" class="msg-block">
          <div v-if="msg.role === 'user'" class="user-prompt">{{ msg.content }}</div>
          <template v-else>
            <div v-if="msg.traces && msg.traces.length" class="trace-capsule">
              <span class="trace-dot"></span>
              <span>已调用工具：{{ msg.traces.map(t => `${t.label} (${t.latencyMs}ms)`).join(' · ') }}</span>
            </div>
            <div v-if="msg.streaming && !msg.content" class="typing-line">正在调用工具并分析监测数据…</div>
            <div v-else class="assistant-prose" v-html="renderMarkdown(msg.content)"></div>
            <span v-if="msg.streaming && msg.content" class="stream-cursor" aria-hidden="true">▍</span>
          </template>
        </div>
      </div>

      <div class="chat-input-area">
        <input
          type="text"
          v-model="inputMsg"
          @keyup.enter="sendMessage"
          placeholder="例如：分析全量群体风险，或查询 user_00332…"
          class="chat-input"
          :disabled="submitting"
        />
        <button class="btn-send" @click="sendMessage" :disabled="submitting || !inputMsg.trim()" aria-label="发送">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" width="15" height="15">
            <line x1="12" y1="19" x2="12" y2="5"/><polyline points="5 12 12 5 19 12"/>
          </svg>
        </button>
      </div>
      <div class="drawer-footer">SSE 流式输出 · Function Calling · 6 轮上下文记忆</div>
    </aside>
  </div>
</template>

<script setup>
import { ref, nextTick } from 'vue'
import request from '../api/request'
import { renderMarkdown } from '../utils/markdown'

defineProps({ open: { type: Boolean, default: false } })
defineEmits(['close'])

const submitting = ref(false)
const inputMsg = ref('')
const chatList = ref([])
const msgListRef = ref(null)

const quickPrompts = [
  '分析当前全量群体睡眠健康状况与核心风险',
  '查询 user_00332 的睡眠画像与 CBT-I 建议',
  '若压力降至 20、屏幕时间 30 分钟，PMML 预测得分是多少？',
  '夜间打鼾与最低血氧偏低有哪些风险及干预方案？'
]

const sendQuickPrompt = (query) => {
  inputMsg.value = query
  sendMessage()
}

const sendMessage = async () => {
  if (!inputMsg.value || !inputMsg.value.trim() || submitting.value) return
  const userText = inputMsg.value.trim()
  const history = chatList.value.slice(-6).map(m => ({ role: m.role, content: m.content }))
  chatList.value.push({ role: 'user', content: userText })
  const assistantMsg = { role: 'assistant', content: '', traces: [], streaming: true }
  chatList.value.push(assistantMsg)
  const targetIdx = chatList.value.length - 1

  inputMsg.value = ''
  submitting.value = true
  scrollBottom()

  try {
    const token = localStorage.getItem('token') || ''
    const resp = await fetch('/api/ai/chat/stream', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { Authorization: `Bearer ${token}` } : {})
      },
      body: JSON.stringify({ message: userText, history })
    })

    if (!resp.ok || !resp.body) {
      throw new Error(`HTTP ${resp.status}`)
    }

    const reader = resp.body.getReader()
    const decoder = new TextDecoder('utf-8')
    let buffer = ''
    let currentEvent = 'message'

    while (true) {
      const { value, done } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      const lines = buffer.split(/\r?\n/)
      buffer = lines.pop() || ''

      for (const rawLine of lines) {
        const line = rawLine.trim()
        if (!line) {
          currentEvent = 'message'
          continue
        }
        if (line.startsWith('event:')) {
          currentEvent = line.slice(6).trim()
          continue
        }
        if (line.startsWith('data:')) {
          const payloadText = line.slice(5).trim()
          if (!payloadText) continue
          try {
            const payload = JSON.parse(payloadText)
            if (currentEvent === 'trace') {
              chatList.value[targetIdx].traces.push(payload)
            } else if (currentEvent === 'token') {
              chatList.value[targetIdx].content += payload.delta || ''
            } else if (currentEvent === 'error') {
              chatList.value[targetIdx].content = payload.message || '生成失败'
            }
            scrollBottom()
          } catch (_) {}
        }
      }
    }
    chatList.value[targetIdx].streaming = false
  } catch (streamErr) {
    // 降级为同步接口
    try {
      const res = await request({
        url: '/ai/chat',
        method: 'post',
        data: { message: userText, history }
      })
      chatList.value[targetIdx].content = typeof res === 'string' ? res : (res?.reply || JSON.stringify(res))
    } catch (err) {
      chatList.value[targetIdx].content = '连接服务失败：' + (err.message || streamErr.message || '请确认后端服务已启动')
    } finally {
      chatList.value[targetIdx].streaming = false
    }
  } finally {
    submitting.value = false
    scrollBottom()
  }
}

const scrollBottom = () => {
  nextTick(() => {
    if (msgListRef.value) msgListRef.value.scrollTop = msgListRef.value.scrollHeight
  })
}
</script>

<style scoped>
.drawer-root { position: fixed; inset: 0; z-index: 9999; }
.drawer-backdrop { position: absolute; inset: 0; background: rgba(0, 0, 0, 0.55); backdrop-filter: blur(4px); }

.ai-drawer {
  position: absolute;
  top: 0;
  right: 0;
  bottom: 0;
  width: min(420px, 94vw);
  background: var(--bg-sidebar);
  border-left: 1px solid var(--border-default);
  box-shadow: -16px 0 48px rgba(0, 0, 0, 0.65);
  display: flex;
  flex-direction: column;
}

.chat-header {
  padding: 14px 18px;
  border-bottom: 1px solid var(--border-subtle);
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-shrink: 0;
}

.header-meta { display: flex; align-items: center; gap: 10px; }
.avatar-box {
  width: 30px;
  height: 30px;
  border-radius: 8px;
  background: var(--bg-elevated);
  border: 1px solid var(--border-default);
  color: var(--text-primary);
  display: grid;
  place-items: center;
}
.header-title { font-size: 13.5px; font-weight: 600; color: var(--text-primary); }
.header-sub { font-size: 11px; color: var(--text-muted); display: flex; align-items: center; gap: 6px; margin-top: 1px; }
.status-dot { width: 6px; height: 6px; border-radius: 50%; background: var(--accent-teal); }

.header-actions { display: flex; gap: 4px; }
.icon-btn {
  width: 28px;
  height: 28px;
  border-radius: 7px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--text-muted);
  display: grid;
  place-items: center;
  cursor: pointer;
}
.icon-btn:hover { background: var(--bg-elevated); border-color: var(--border-subtle); color: var(--text-primary); }

.chat-messages {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  overflow-x: hidden;
  padding: 18px;
  display: flex;
  flex-direction: column;
  gap: 16px;
  scrollbar-width: thin;
  scrollbar-color: rgba(255, 255, 255, 0.16) transparent;
}
.chat-messages::-webkit-scrollbar { width: 6px; }
.chat-messages::-webkit-scrollbar-thumb { background: rgba(255, 255, 255, 0.16); border-radius: 999px; }
.chat-messages::-webkit-scrollbar-track { background: transparent; }

.msg-block { min-width: 0; }

.welcome-stage { display: flex; flex-direction: column; gap: 8px; padding-top: 8px; }
.welcome-title { font-size: 15px; font-weight: 600; color: var(--text-primary); }
.welcome-desc { font-size: 12.5px; color: var(--text-muted); line-height: 1.6; }

.quick-list { display: flex; flex-direction: column; border-top: 1px solid var(--border-subtle); margin-top: 8px; }
.quick-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 11px 4px;
  border: none;
  border-bottom: 1px solid var(--border-subtle);
  background: transparent;
  color: var(--text-secondary);
  font-size: 12.5px;
  text-align: left;
  cursor: pointer;
  transition: color 0.15s, padding-left 0.15s;
}
.quick-row:hover { color: var(--text-primary); padding-left: 6px; }
.quick-row .arrow { color: var(--text-muted); flex-shrink: 0; }

.user-prompt {
  font-size: 13.5px;
  font-weight: 600;
  color: var(--text-primary);
  padding: 10px 12px;
  border-radius: 9px;
  background: var(--bg-elevated);
  border: 1px solid var(--border-subtle);
}

.trace-capsule {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 11px;
  font-family: var(--font-mono);
  color: var(--text-secondary);
  background: var(--bg-surface);
  border: 1px solid var(--border-subtle);
  border-radius: 999px;
  padding: 3px 10px;
  margin-bottom: 8px;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.trace-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--accent-teal);
  flex-shrink: 0;
}

.assistant-prose {
  min-width: 0;
  word-break: break-word;
  font-size: 13px;
  line-height: 1.7;
  color: var(--text-prose);
}
.assistant-prose :deep(.md-h1),
.assistant-prose :deep(.md-h2),
.assistant-prose :deep(.md-h3),
.assistant-prose :deep(.md-h4) {
  color: var(--text-primary);
  font-weight: 600;
  line-height: 1.4;
  margin: 14px 0 6px;
}
.assistant-prose :deep(.md-h1) { font-size: 15px; }
.assistant-prose :deep(.md-h2) { font-size: 14px; padding-bottom: 4px; border-bottom: 1px solid var(--border-subtle); }
.assistant-prose :deep(.md-h3) { font-size: 13.5px; }
.assistant-prose :deep(.md-h4) { font-size: 12.5px; color: var(--text-secondary); }
.assistant-prose :deep(> :first-child) { margin-top: 0; }
.assistant-prose :deep(> :last-child) { margin-bottom: 0; }

.assistant-prose :deep(.md-p) { margin: 0 0 8px; }
.assistant-prose :deep(.md-list) {
  margin: 4px 0 10px;
  padding-left: 18px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}
.assistant-prose :deep(.md-list li) { line-height: 1.65; }
.assistant-prose :deep(.md-quote) {
  margin: 8px 0;
  padding: 6px 10px;
  border-left: 2px solid var(--border-strong);
  background: var(--bg-surface);
  color: var(--text-secondary);
  border-radius: 0 6px 6px 0;
}
.assistant-prose :deep(.md-hr) {
  border: none;
  border-top: 1px solid var(--border-subtle);
  margin: 12px 0;
}
.assistant-prose :deep(.md-table-wrap) {
  width: 100%;
  max-width: 100%;
  overflow-x: auto;
  margin: 8px 0 12px;
  border: 1px solid var(--border-subtle);
  border-radius: 8px;
  background: var(--bg-surface);
  scrollbar-width: thin;
  scrollbar-color: rgba(255, 255, 255, 0.16) transparent;
}
.assistant-prose :deep(.md-table-wrap::-webkit-scrollbar) { height: 5px; }
.assistant-prose :deep(.md-table-wrap::-webkit-scrollbar-thumb) { background: rgba(255, 255, 255, 0.16); border-radius: 999px; }
.assistant-prose :deep(.md-table) {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
  line-height: 1.45;
  font-variant-numeric: tabular-nums;
}
.assistant-prose :deep(.md-table th) {
  padding: 7px 9px;
  font-weight: 600;
  color: var(--text-primary);
  background: var(--bg-elevated);
  border-bottom: 1px solid var(--border-default);
  white-space: nowrap;
}
.assistant-prose :deep(.md-table td) {
  padding: 6px 9px;
  color: var(--text-prose);
  border-bottom: 1px solid var(--border-subtle);
  vertical-align: top;
  white-space: normal;
  word-break: normal;
  overflow-wrap: break-word;
}
.assistant-prose :deep(.md-table td:first-child) { white-space: nowrap; }
.assistant-prose :deep(.md-table tbody tr:last-child td) { border-bottom: none; }
.assistant-prose :deep(.md-table tbody tr:hover td) { background: rgba(255, 255, 255, 0.025); }

.assistant-prose :deep(.md-code-block) {
  margin: 8px 0 10px;
  border: 1px solid var(--border-subtle);
  border-radius: 8px;
  background: var(--bg-surface);
  overflow: hidden;
}
.assistant-prose :deep(.md-code-lang) {
  padding: 4px 10px;
  font-size: 10.5px;
  font-family: var(--font-mono);
  color: var(--text-muted);
  border-bottom: 1px solid var(--border-subtle);
  background: var(--bg-elevated);
}
.assistant-prose :deep(.md-code-block pre) {
  margin: 0;
  padding: 10px 12px;
  overflow-x: auto;
  font-family: var(--font-mono);
  font-size: 12px;
  line-height: 1.55;
  color: var(--text-primary);
}
.assistant-prose :deep(.md-code-block pre code) {
  background: transparent;
  border: none;
  padding: 0;
  font-size: inherit;
}

.assistant-prose :deep(strong) { color: var(--text-primary); font-weight: 600; }
.assistant-prose :deep(em) { color: var(--text-secondary); }
.assistant-prose :deep(a) { color: var(--text-primary); text-decoration: underline; text-underline-offset: 2px; }
.assistant-prose :deep(code) {
  background: var(--bg-elevated);
  border: 1px solid var(--border-subtle);
  padding: 1px 5px;
  border-radius: 4px;
  font-family: var(--font-mono);
  font-size: 11.5px;
}

.typing-line { font-size: 12.5px; color: var(--text-muted); }
.stream-cursor {
  display: inline-block;
  color: var(--text-primary);
  margin-left: 2px;
  animation: cursor-blink 1s steps(2, start) infinite;
}
@keyframes cursor-blink {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.15; }
}

.chat-input-area {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 12px 16px 8px;
  border-top: 1px solid var(--border-subtle);
  flex-shrink: 0;
}

.chat-input {
  flex: 1;
  background: var(--bg-surface);
  border: 1px solid var(--border-default);
  border-radius: 9px;
  color: var(--text-primary);
  font-size: 13px;
  padding: 9px 12px;
}

.btn-send {
  width: 36px;
  height: 36px;
  border-radius: 9px;
  background: var(--accent-solid);
  color: var(--accent-solid-text);
  border: none;
  cursor: pointer;
  display: grid;
  place-items: center;
  flex-shrink: 0;
}
.btn-send:disabled { opacity: 0.3; cursor: not-allowed; }

.drawer-footer {
  text-align: center;
  font-family: var(--font-mono);
  font-size: 10.5px;
  color: var(--text-muted);
  padding: 2px 0 12px;
  flex-shrink: 0;
}
</style>
