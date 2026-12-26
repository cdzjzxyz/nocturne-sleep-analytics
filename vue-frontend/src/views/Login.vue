<template>
  <div class="login-container">
    <div class="login-card">
      <div class="logo">
        <span class="logo-mark" aria-hidden="true">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
            <path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/>
          </svg>
        </span>
        <h2>Nocturne 睡眠健康分析平台</h2>
        <p class="subtitle">智能手表多维生理监测 · Spark 离线数仓与 PMML 实时诊断</p>
      </div>

      <div class="auth-tabs">
        <button type="button" :class="['tab-btn', { active: !isRegister }]" @click="toggleMode(false)">登录</button>
        <button type="button" :class="['tab-btn', { active: isRegister }]" @click="toggleMode(true)">注册</button>
      </div>

      <div class="error-msg" v-if="errorMsg">{{ errorMsg }}</div>
      <div class="success-msg" v-if="successMsg">{{ successMsg }}</div>

      <form v-if="!isRegister" @submit.prevent="handleLogin" class="auth-form">
        <div class="form-group">
          <label class="form-label" for="login-username">用户名</label>
          <input id="login-username" name="username" v-model="loginForm.username" type="text" placeholder="请输入用户名" required />
        </div>

        <div class="form-group">
          <label class="form-label" for="login-password">密码</label>
          <input id="login-password" name="password" v-model="loginForm.password" type="password" placeholder="请输入密码" required />
        </div>

        <button type="submit" class="btn-primary submit-btn" :disabled="submitting">
          {{ submitting ? '验证中…' : '立即登录' }}
        </button>

        <div class="demo-fill-row">
          <span class="demo-fill-label">快捷演示填充</span>
          <button type="button" class="demo-fill-btn" @click="fillDemo('root', '123456')">管理员 (root / 123456)</button>
        </div>
      </form>

      <form v-else @submit.prevent="handleRegister" class="auth-form">
        <div class="form-group">
          <label class="form-label" for="register-username">用户名</label>
          <input id="register-username" name="username" v-model="registerForm.username" type="text" placeholder="字母与数字组合" required />
        </div>

        <div class="form-group">
          <label class="form-label" for="register-nickname">昵称</label>
          <input id="register-nickname" name="nickname" v-model="registerForm.nickname" type="text" placeholder="选填个性化昵称" />
        </div>

        <div class="form-group">
          <label class="form-label" for="register-password">密码</label>
          <input id="register-password" name="password" v-model="registerForm.password" type="password" placeholder="不少于 6 位" required />
        </div>

        <button type="submit" class="btn-primary submit-btn" :disabled="submitting">
          {{ submitting ? '注册中…' : '创建账户' }}
        </button>
      </form>

      <div class="auth-footer">Nocturne Sleep Analytics · PBKDF2-SHA256 Auth</div>
    </div>
  </div>
</template>

<script setup>
import { ref, reactive } from 'vue'
import { useRouter } from 'vue-router'
import request from '../api/request'

const router = useRouter()
const isRegister = ref(false)
const submitting = ref(false)
const errorMsg = ref('')
const successMsg = ref('')

const loginForm = reactive({ username: '', password: '' })
const registerForm = reactive({ username: '', nickname: '', password: '' })

function toggleMode(toRegister) {
  isRegister.value = toRegister
  errorMsg.value = ''
  successMsg.value = ''
}

function fillDemo(username, password) {
  loginForm.username = username
  loginForm.password = password
}

async function handleLogin() {
  submitting.value = true
  errorMsg.value = ''
  try {
    const res = await request.post('/auth/login', loginForm)
    localStorage.setItem('token', res.token)
    localStorage.setItem('username', res.username)
    router.push('/')
  } catch (err) {
    errorMsg.value = err.message || '登录失败，请检查账号或后端服务'
  } finally {
    submitting.value = false
  }
}

async function handleRegister() {
  if (registerForm.password.length < 6) {
    errorMsg.value = '密码长度不能小于 6 位'
    return
  }
  submitting.value = true
  errorMsg.value = ''
  try {
    await request.post('/auth/register', registerForm)
    successMsg.value = '注册成功，请登录'
    loginForm.username = registerForm.username
    loginForm.password = ''
    isRegister.value = false
  } catch (err) {
    errorMsg.value = err.message || '注册失败，用户名可能已存在'
  } finally {
    submitting.value = false
  }
}
</script>

<style scoped>
.login-container {
  position: fixed;
  inset: 0;
  width: 100%;
  height: 100dvh;
  display: flex;
  justify-content: center;
  align-items: center;
  padding: 20px;
  background: radial-gradient(640px 260px at 50% 0%, rgba(255, 255, 255, 0.045), transparent 70%), var(--bg-canvas);
  z-index: 9999;
}

.login-card {
  width: 100%;
  max-width: 396px;
  background: var(--bg-surface);
  border: 1px solid var(--border-default);
  border-radius: 14px;
  padding: 28px 28px 24px;
  box-shadow: var(--inner-sheen), 0 24px 64px rgba(0, 0, 0, 0.65);
}

.logo {
  display: flex;
  flex-direction: column;
  align-items: center;
  text-align: center;
  gap: 8px;
  margin-bottom: 22px;
}

.logo-mark {
  width: 36px;
  height: 36px;
  border-radius: 9px;
  background: var(--text-primary);
  color: var(--bg-canvas);
  display: grid;
  place-items: center;
  margin-bottom: 2px;
}

.logo h2 {
  font-size: 17px;
  font-weight: 600;
  color: var(--text-primary);
  letter-spacing: -0.02em;
  margin: 0;
}

.subtitle {
  font-size: 12px;
  color: var(--text-muted);
  margin: 0;
  line-height: 1.45;
}

.auth-tabs {
  display: grid;
  grid-template-columns: 1fr 1fr;
  background: var(--bg-canvas);
  padding: 3px;
  border-radius: 9px;
  border: 1px solid var(--border-subtle);
  margin-bottom: 18px;
}

.tab-btn {
  padding: 7px 0;
  border-radius: 7px;
  border: none;
  background: transparent;
  color: var(--text-muted);
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
}
.tab-btn.active {
  background: var(--bg-elevated);
  color: var(--text-primary);
  box-shadow: var(--inner-sheen);
}

.auth-form { display: flex; flex-direction: column; gap: 14px; }
.form-group { display: flex; flex-direction: column; gap: 6px; }
.form-label { font-size: 12px; color: var(--text-secondary); font-weight: 500; }
.submit-btn { width: 100%; min-height: 40px; margin-top: 4px; }

.error-msg, .success-msg {
  padding: 9px 12px;
  border-radius: 8px;
  font-size: 12.5px;
  margin-bottom: 14px;
  text-align: center;
}
.error-msg {
  background: rgba(248, 113, 113, 0.1);
  color: var(--accent-rose);
  border: 1px solid rgba(248, 113, 113, 0.25);
}
.success-msg {
  background: rgba(52, 211, 153, 0.1);
  color: var(--accent-teal);
  border: 1px solid rgba(52, 211, 153, 0.25);
}

.auth-footer {
  text-align: center;
  margin-top: 20px;
  font-family: var(--font-mono);
  font-size: 11px;
  color: var(--text-muted);
}

.demo-fill-row {
  margin-top: 4px;
  padding-top: 14px;
  border-top: 1px solid var(--border-subtle);
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
}
.demo-fill-label { font-size: 11.5px; color: var(--text-muted); }
.demo-fill-btn {
  padding: 5px 12px;
  border-radius: 7px;
  border: 1px solid var(--border-subtle);
  background: var(--bg-canvas);
  color: var(--text-secondary);
  font-size: 12px;
  cursor: pointer;
  transition: all 0.15s;
}
.demo-fill-btn:hover {
  border-color: var(--border-strong);
  color: var(--text-primary);
  background: var(--bg-elevated);
}
</style>
