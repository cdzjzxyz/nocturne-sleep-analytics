# DESIGN.md — 睡眠健康大数据分析与 AI 诊断平台（Nocturne Obsidian Edition）

> 本规范约束 `vue-frontend/` 下所有页面、ECharts 看板、预测表单与 AI 诊断抽屉的视觉与布局标准，严格遵循 `frontend-design` 插件与 Obsidian Minimal 体系。

## 1. 视觉气质与主题
- **产品类型**：智能手表睡眠健康大数据分析与随机森林 / AI 临床辅助诊断工作台
- **视觉关键词**：极简暗黑 · 医疗级克制 · 高信噪比
- **主题模式**：纯正中性炭黑（`#09090B` 画布 / `#0C0C0E` 左侧轨 / `#111114` 卡片表面）；彻底废除浮动星云大光球、深海蓝毛玻璃渐变、3D 鼠标倾角卡片、3D 翻转登录页与外部阻塞字体 CDN。

## 2. 色彩系统（60-30-10 + 单一主强调）
- **60% 画布**：`--bg-canvas: #09090b`
- **30% 表面容器**：`--bg-sidebar: #0c0c0e`、`--bg-surface: #111114`、`--bg-elevated: #18181b`、`1px solid rgba(255,255,255,0.07)` 细微光边 + `inset 0 1px 0 rgba(255,255,255,0.045)`
- **10% 主强调与临床语义色**：
  - 唯一主按钮 / 选中高光：`#fafafa` 白底 + `#09090b` 黑字
  - 健康 / 优质睡眠：`#34d399`
  - 时长 / 生理基线：`#60a5fa`
  - 轻度预警 / 节律偏移：`#f59e0b`
  - 高危呼吸暂停 / 失眠预警：`#f87171`

## 3. 排版、布局与滚动铁律
- **字体栈**：`'Inter', -apple-system, BlinkMacSystemFont, 'PingFang SC', 'Microsoft YaHei', sans-serif`，时钟、评分、RMSE/R² 与表格数字统一使用 `'JetBrains Mono', Consolas, monospace` + `font-variant-numeric: tabular-nums`。
- **最多 2 个常驻主栏**：`212px` 可折叠左侧导航轨 + `minmax(0, 1fr)` 主工作区；`AI 睡眠助手` 收口为顶栏一键呼出的 `420px` 右侧滑出抽屉（取消右下角遮挡图表的旋转悬浮球）。
- **单层滚动与细滚动条**：锁定 `html, body { height: 100%; overflow: hidden }` 与 `100dvh` 壳层，全局 `scrollbar-width: thin` 细滚动条；所有 Grid/Flex 子项显式设置 `min-width: 0`。
- **响应式断点**：`>= 1280px` 完整双栏 / `<= 767px` 自动切换为底部 5 标签导航栏，零整页横向溢出。

## 4. 负面清单
- ❌ 严禁背景动态光球、深海蓝毛玻璃（`rgba(35,40,68,...)`）与悬停 3D 跳动卡片。
- ❌ 严禁 Emoji 替代功能图标（统一线性 SVG）。
- ❌ 每次 UI 改版必须在 `1280×800`、`1440×900`、`375×812` 三视口实机核验。
