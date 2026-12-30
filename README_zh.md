<div align="center">

# YieldFleet：插件级动态经济性多 Agent 编排路由

**不换你的终端，把每份订阅用到刀刃上。**
装好不用天天折腾，派活自己会进化。

你的编程订阅受限于 5 小时 / 每周 / 双周 / 每月滚动额度，到期没用完就清零，难活还常被派给弱模型。YieldFleet 直接挂进 Google Antigravity（`agy`）、Pi（原生 `pi-package`）以及本机已登录的 Claude Code、OpenAI Codex CLI、Kimi、OMP、Muse，原生支持 macOS、Linux、Windows 11，采用纯 Python 3.9+ 标准库，零客户端魔改、零 API 代理中转。它以动态经济性路由（`p_rank`、`EC`）、热 KV-Cache 粘性会话、跨模型家族审查、`L0–L4` 与可选 `Lx` 能力探测、免 Key 实时榜单（`Terminal-Bench`、`AA Coding`、`LiveBench 2.0`）以及局域网 / TUN 手机 WebUI，在额度重置前把每一份订阅都用在刀刃上。

<sub>插件级零入侵 &nbsp;|&nbsp; 零反代中转 &nbsp;|&nbsp; 动态经济性调度 &nbsp;|&nbsp; Antigravity 插件 · Pi Package · 独立 CLI &nbsp;|&nbsp; macOS · Linux · Windows 11</sub>

<p>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="MIT License" /></a>
  <a href="https://doi.org/10.5281/zenodo.25654099"><img src="https://zenodo.org/badge/DOI/10.5281/zenodo.25654099.svg" alt="DOI" /></a>
  <img src="https://img.shields.io/badge/Python-3.9%2B%20stdlib-blue.svg" alt="Python 3.9+ stdlib" />
  <img src="https://img.shields.io/badge/Platforms-macOS%2C%20Linux%20%26%20Windows-lightgrey.svg" alt="macOS, Linux & Windows" />
  <img src="https://img.shields.io/badge/Dependencies-Zero%20External-brightgreen.svg" alt="Zero External Deps" />
  <a href="https://linux.do"><img src="https://img.shields.io/badge/LINUX-DO-e5a00d?style=flat-square" alt="LINUX DO" /></a>
  <a href="docs/QQ-GROUP.md"><img src="https://img.shields.io/badge/QQ%E7%BE%A4-1055633829-12B7F5" alt="QQ 交流群 1055633829" /></a>
</p>

<p>
  <a href="README.md">English</a> · <b>简体中文</b> · <a href="docs/README.md">文档与截图索引</a> · <a href="docs/METRICS_AND_CHARTS.md">指标规范</a> · <a href="https://github.com/kid0114/agy-fleet-paper">技术报告</a> · <a href="docs/QQ-GROUP.md">QQ 群 1055633829</a>
</p>

<p>
  <a href="#快速开始">快速开始</a> ·
  <a href="#为什么选择-yieldfleet">为什么选择 YieldFleet</a> ·
  <a href="#界面预览">界面预览</a> ·
  <a href="#与相关工具对比">对比</a> ·
  <a href="#深度工程参考">深度工程参考</a> ·
  <a href="#技术报告与实测笔记">技术报告</a>
</p>

<br />

<a href="docs/images/budget-zh.png"><img src="docs/images/budget-zh.png" alt="YieldFleet 多池 5h/7d 配额总览与实时状态面板" width="100%" /></a>
<br /><sub><i>本地 WebUI 配额总览：实时 5h/7d/月度进度条、<code>5h 节流</code> / <code>无可用 Agent</code> 状态标识、重置余量预测及在途 Worker KPI。</i></sub>

</div>

---

> **主要实验与参考宿主：** 本项目的主要实验、日常实测与全链路 hook 均在 **Google Antigravity**（`agy` CLI / Desktop / Remote Control）上完成，`PreInvocation`、`PreToolUse`（`NotificationTimeoutSeconds` 动态覆盖与可选英语门控）、`PostToolUse` 与 `Stop` 原生遥测同步完整可用。Pi（`adapters/pi/yieldfleet.ts`）与独立 CLI 为兼容适配形态；Pi 的同步 `tool_call` 钩子支持聚焦池、时间窗口与语言门控，不包含 Antigravity 的异步检查定时器覆盖能力。

## 快速开始

需要 **macOS、Linux 或 Windows 11** 与 **Python 3.9+**，以及已登录个人订阅的受支持编程智能体 CLI。

```bash
git clone https://github.com/kid0114/yieldfleet.git
cd yieldfleet
```

### 方式 A：Google Antigravity 插件

```bash
# macOS / Linux
./install.sh --mode agy-plugin --dry-run
./install.sh --mode agy-plugin
```

```powershell
# Windows PowerShell
.\install.ps1 -Mode agy-plugin -DryRun
.\install.ps1 -Mode agy-plugin
```

在 Antigravity 中运行 `/fleet` 打开本地 WebUI，或 `/fleet budget` 查看池余量。原生 `invoke_subagent` 与 `/swarm` 遥测仅以只读观测模式同步（不保存提示词、回复或 diff）。

### 方式 B：独立 CLI（`yf` / `aw`）

```bash
# macOS / Linux（纯 XDG 目录，不创建 ~/.gemini）
./install.sh --mode standalone --dry-run
./install.sh --mode standalone
yf budget --brief
```

```powershell
# Windows 11 PowerShell（原生入口 yf.cmd / aw.cmd；仅 yf run 派发需要 Git Bash）
.\install.ps1 -Mode standalone -DryRun
.\install.ps1 -Mode standalone
yf.cmd budget --brief
```

将 `~/.local/bin`（Windows 为 `%USERPROFILE%\.local\bin`）加入 `PATH`。可选离线容器自检（POSIX）：`bash scripts/test-clean-docker.sh`。卸载：`./install.sh --mode standalone --uninstall`（Windows：`.\install.ps1 -Mode standalone -Uninstall`）。

### 方式 C：原生 Pi Package

```bash
pi -e .
pi install https://github.com/kid0114/yieldfleet.git
```

在 Pi 中使用 `/fleet`、`/yf` 与 `/skill:yieldfleet`。

**初始配置：** 运行 `yf discover --json` 探测本机已安装 CLI 与原生思考档位，再在 `agents.json`（或 WebUI **代理**页）中仅保留你实际持有的订阅池。

**默认从自动路由开始**（`yf` 与 `aw` 参数一致）：

```bash
yf run --role project-coding --owns scripts/ -- "Implement feature X."
yf run --role review -- "Review the current changes."
yf plan --role project-coding
yf budget --brief
```

`run` 自动选择并执行；`plan` 预览同一决策策略而不启动 Worker。显式指定如 `yf sol -- "Implement feature X."` 属于覆盖选项：保持指定 Agent 或返回准入错误，绝不悄悄替换模型。

## 为什么选择 YieldFleet

- **装好不用天天折腾，派活自己会进化** —— 不维护静态模型表，不用手写 YAML 工作流，也不用频繁手动切模型；额度、速度、真实结果和新模型一变，路由会自动跟着调整。
- **零反代、零中转，直接调用官方 CLI** —— 不搭反代、不转发 API 请求、不搞共享号池、也不魔改客户端。YieldFleet 直接调用你本机已登录的官方 CLI，只读获取官方用量命令或本地凭据配额窗口（自动化使用仍须遵守各服务商服务条款）。
- **在额度清零前看见并消化它** —— 围绕 5 小时 / 7 天 / 14 天 / 30 天（`5h/7d/14d/30d`）滚动余量连续调节经济曲线（`λ`、`h_equiv`），当 5h 余量从 50% 降到 20% 时触发独立的 `5h guard`（`5h 节流`），与周 `EXPIRING` 临期红利互不掩盖。
- **按难度匹配思考深度，而不是凡事都砸给顶配模型** —— YieldFleet 在你的所有订阅、模型档位与思考深度（`low` 到 `xhigh` / `max`）之间错落分配任务：查检与小改走轻量快档，复杂不变量与审查用更深推理。健康锚点质量门为临期折扣设定绝对 `p_rank` 烧额底线（`L1 0.58`、`L2 0.68`、`L3 0.75`、`L4 0.80`；纯查检 `L0` 单独区分）。显式指定要么跑你点名的 Agent，要么返回准入错误，绝不偷换；受限指定仅给一行事实提示。
- **从你的真实运行里学习，而不是看榜单跑分吹水** —— 贝叶斯 `p_rank` 按真实评级、耗时与超时在线更新，并用 `Established · Provisional · Est.`（`充分实测 · 初步实测 · 估算`）标明证据量；动态延迟校准（`g_role ∈ [1.0, 2.5]`）与 `--dynamic-timeout` 随真实任务时长自适应。
- **评估组合，而不只看单模型** —— 轻装 Harness 跑快活，全套工具啃硬仗，再用图表看清各自止步于何处。同一个模型在不同的 Harness 和角色下表现也不同。YieldFleet 在「主编排 → 执行器 → 审查器」流程中同时评估模型与 Harness 组合，不必因为出了新工具就迁移整套工作流：**Pi** 运行开销低，适合短平快切片；**Claude Code** 与 **Codex** 工具完备、交付扎实，但运行成本更高。4×5 阶梯网格、帕累托前沿、组合散点与 EC 拆解会直接展示每个模型与「模型–Harness」组合的强项与短板。
- **实时榜单为新模型定位锚点（路由权重 `0`）** —— 自动拉取 `Terminal-Bench`、`AA Coding`、`LiveBench 2.0` 免 Key 快照（`24h` TTL / `ETag` 条件刷新、仅匹配未实测模型），配合按需本地 `L0–L4` 微基准与可选前沿 `Lx` 探针交叉参考。
- **热缓存复用、安全写入与 2 轮跨家族审查** —— 24h 粘性会话在 `min(500k, 80%)` 上下文硬顶下复用热 KV-Cache，遇分支切换、报错或锁竞争自动轮换；首轮干净配额错误自动转移一次，涉及文件改动或第 2 轮起退出 `75`（`HANDOFF_REQUIRED`），审查交给不同模型家族（最多 2 轮）。
- **由你掌控的护栏** —— 按池 / 按模型定时时间窗、默认关闭且零 Token 消耗的可选 `/fleet gate` 英文简报门控，以及干净的订阅池生命周期治理（`No enabled agents` / `无可用 Agent` 自动降级、`已停用 / 未续费` 归类清理、`awaiting_clock` 倒计时激活）。
- **离开电脑，也能随时盯着舰队** —— 默认仅监听本机回环地址的 WebUI，扫码 / 输码即可安全配对局域网 / `TUN` 手机端；原生支持 macOS、Linux、Windows 11，零外部依赖。

## 界面预览

完整 16 组中英文双语截图与指标文档请查看 [**文档与截图总索引（`docs/README.md`）**](docs/README.md)。

### 4×5 阶梯网格（`100 × p_safe`）

<a href="docs/images/ladder-desktop-zh.png"><img src="docs/images/ladder-desktop-zh.png" alt="4×5 L1–L4 阶梯网格" width="100%" /></a>

### 分档模型能力卡片（`Fast · L2 · L3 · Review · L4`）

<a href="docs/images/overall-score-zh.png"><img src="docs/images/overall-score-zh.png" alt="分档模型能力卡片" width="100%" /></a>

### 期望成本（EC）拆解

<a href="docs/images/ec-breakdown-zh.png"><img src="docs/images/ec-breakdown-zh.png" alt="五分量期望成本拆解" width="100%" /></a>

### 帕累托前沿（速度 × 质量）

<a href="docs/images/pareto-zh.png"><img src="docs/images/pareto-zh.png" alt="角色 × 专长帕累托前沿" width="100%" /></a>

### 贝叶斯先验 → 后验偏移与 3 轴偏差

<a href="docs/images/insights-bayesian-zh.png"><img src="docs/images/insights-bayesian-zh.png" alt="贝叶斯先验到后验回放与三轴期望偏差" width="100%" /></a>

### 实时运行与动态超时

<a href="docs/images/runs-zh.png"><img src="docs/images/runs-zh.png" alt="实时运行与动态超时" width="100%" /></a>

### 多智能体组合流向图

<a href="docs/images/combos-zh.png"><img src="docs/images/combos-zh.png" alt="多智能体组合流向图" width="100%" /></a>

### 多智能体组合二维帕累托散点

<a href="docs/images/combos-scatter-zh.png"><img src="docs/images/combos-scatter-zh.png" alt="多智能体组合二维帕累托散点" width="100%" /></a>

### 执行可靠性与速度 / 推理深度

<a href="docs/images/insights-reliability-zh.png"><img src="docs/images/insights-reliability-zh.png" alt="执行可靠性与速度及推理深度" width="100%" /></a>

### 16 周多 CLI 用量热力图

<a href="docs/images/heatmap-zh.png"><img src="docs/images/heatmap-zh.png" alt="16 周多 CLI 用量热力图" width="100%" /></a>

### 定时时间窗与英文门控

<a href="docs/images/guardrails-zh.png"><img src="docs/images/guardrails-zh.png" alt="定时时间窗与英文门控" width="100%" /></a>

### 角色化代理登记抽屉

<p align="center">
  <a href="docs/images/agents-drawer-zh.png"><img src="docs/images/agents-drawer-zh.png" alt="角色化代理登记抽屉" width="50%" /></a>
</p>

### 手机端视图（LAN / `TUN`，`390px`）

<p align="center">
  <a href="docs/images/mobile-budget-zh.png"><img src="docs/images/mobile-budget-zh.png" alt="手机端配额视图" width="44%" /></a>
  &nbsp;&nbsp;
  <a href="docs/images/ladder-mobile-zh.png"><img src="docs/images/ladder-mobile-zh.png" alt="手机端阶梯网格" width="44%" /></a>
</p>

> **运行环境与品牌说明：** 截图统一采用浅色模式，由脱敏后的日常实机面板（以 Google Antigravity 为主编排器，左上角显示 `agy-yfleet`，随宿主自动切换为 `pi-yfleet` / `<host>-yfleet` / `YieldFleet`；数据图保留真实历史记录）与「实时运行」静态演示视图组成，确保不泄露任何真实会话 ID、用户名、本机路径或任务提示词。

## 与相关工具对比

YieldFleet、多 CLI 工作台与 API 网关解决的是技术栈里互补的三层问题，YieldFleet 可以无缝搭配其中**任何一种**使用：

| 维度 | YieldFleet | 多 CLI 工作台 | API 网关 |
|---|---|---|---|
| 层级与形态 | 插件级动态经济性调度器 + Python 3.9+ 标准库 CLI 与本地 WebUI（无 Electron、无 pip 依赖） | 桌面与手机多端工作台应用（覆盖 macOS、Windows、Linux 及移动端 / Web） | 本地或托管 HTTP 代理服务（多账号订阅代理或按量计费网关） |
| 回答的核心问题 | *这份任务此刻该派给哪个订阅池、哪个模型？* | *我在哪里并排启动、查看和接管所有 Agent 会话？* | *这个 HTTP 请求该发往哪个账号、Key 或上游服务商？* |
| 模型与配额池分配 | 跨 5h/7d/14d/30d 订阅池在线自动选择（`p_rank` + 实时滚动节奏 `λ` + 质量底线） | 通常由用户按会话 / 工作区指定，可与 Agent CLI 及路由插件搭配使用 | 调用方指定模型，或按网关侧账号池、价格与回退规则路由 |
| 调用路径 | 本机直接调用官方已登录 CLI——零客户端魔改、零 API 中转 | 管理本地 CLI 进程、终端与工作区 / 会话 | 通过代理 Base URL 拦截并转发 HTTP API 流量 |
| 上下文与缓存复用 | 24h 热粘性会话（`min(500k, 80%)` 上限）+ KV-Cache 亲和 | 按 CLI 会话维护历史与工作区连续性 | 依赖上游提示词缓存与网关会话亲和策略 |
| 安全与审查 | 首轮故障转移、`--owns` 路径约束、退出 `75`（`HANDOFF_REQUIRED`）、2 轮跨家族审查 | 交互式审批、终端 / diff 视图与人在回路接管 | 请求重试、超时、限流与 Key / 账号额度管理 |

三者配合很自然：你可以继续用任何顺手的工作台或终端做日常窗口，把 YieldFleet 挂在下面做不碰流量的订阅派活调度，在需要按量计费或 HTTP 转发时再配 API 网关。

## 深度工程参考

<details><summary><b>深入解析：「插件级动态经济性」与路由数学</b></summary>

- **插件级（零入侵挂载）：** 不是 Electron 桌面壳、不是魔改 IDE 分支、也不是 API 代理中转。YieldFleet 直接作为轻量**插件**装进 Google Antigravity（`agy-fleet`）、原生 Pi Package（`yieldfleet`）或独立 CLI（`yf` / `aw`），零外部依赖地调用你本机已登录的官方 CLI——装上即用，卸下不留痕迹。
- **什么叫「动态」（四维在线自适应，告别静态分配表）：**
  1. **能力与质量动态更新（`p_rank`）：** 从合理先验出发，随每次真实运行评级（`clean` / `rework` / `takeover` / `fail`）、耗时与超时率做在线贝叶斯后验修正——表现超预期就自动提权，退化就自动降权。
  2. **经济性与配额成本动态波动（滚动窗口 `λ`）：** 每个订阅池的有效成本不是固定的 API 单价，而是随实时余量连续变化——5h 短时余量从 `50%` 降到 `20%` 时自动收紧护栏，周 / 双周 / 月度盈余临近重置时（`h_equiv` 曲线）自动降价优先消化。
  3. **延迟与超时时间动态校准：** 模型预估耗时与等待成本随真实完成时间持续更新；当某类任务普遍跑得比先验预期更慢时，自动触发只升不降的负载校准（`g_role ∈ [1.0, 2.5]`）修正延迟估计；运行期 `--dynamic-timeout` 随输出和工具进展动态续期、遇静默提前终止。
  4. **模型与 Harness 组合自适应重排：** YieldFleet 不依赖固定搭档表，而是根据本地账本中的真实结果动态重排「主编排 → 执行器 → 审查器」组合（含跨家族审查）。派活前可直接查看组合散点与帕累托前沿，了解各模型与「模型–Harness」组合的实测能力边界。
- **核心设计：固定护栏，自适应调度。** 没有写死的模型链。质量底线与显式指定保障保持不变；调度会随额度、执行速度、实测结果与可用模型变化而调整，为每个任务选择对应的订阅池、模型档位与思考深度（`low` / `medium` / `high` / `xhigh` / `max`）。

### 路由经济性与安全边界

```mermaid
flowchart LR
    A[用户 / 主编排器] --> B[yf plan：5h/7d/30d 节奏 + p_rank]
    B --> C[热粘性会话]
    C --> D[受控 CLI 运行]
    D --> E[跨模型家族审查]
    E --> F[本地账本 + WebUI]
    F -. 在线后验更新 .-> B
```

- **建模 EC 不等于账单：** 期望成本（EC）综合配额等价消耗、等待时间、超时风险、返工/升级与接管假设，是风险调整后的路由估计，不是发票或节省保证。
- **等比例周期缩放（`h_equiv`）：** 周（`168h`）、双周（`336h`）与月（`720h`）窗口统一按 `h_equiv = hours / (window_hours / 168)` 映射至标准 168h 曲线。临期强曲线在等价剩余 **72h–96h**（中点 **84h**）启动，并带温和 **Day 1–3** 超前倾斜；7 天内按日分桶（`0–6`），超过 7 天走分治周级父桶（`6.6 / 6.7 / 6.8`）。
- **连续 5h 混合：** 当 5 小时余量在 **50% → 20%** 区间下降时，周 lambda 连续向保守档混合（不因临近重置免责），并与周 `EXPIRING` 机会独立展示 **`5h 节流` / `5h throttle`** 标识。
- **健康锚点与烧额门槛：** 保守池不得作为锚点排斥健康候选。参与临期折扣须满足绝对 `p_rank` 门槛：`L1 0.58`、`L2 0.68`、`L3 0.75`、`L4 0.80`。
- **共享池原子预留：** 按规范计费身份持有跨进程锁预留估算用量，关联别名共享余量，防止并发 Worker 重复透支已知额度。
- **显式指定提示：** 被接受的保守/突发受限指定仅在新会话首轮向 stderr 输出一行事实说明（JSON、quiet、`/fleet only` 与续接时不输出）；拒绝/冷却直接返回准入错误。

### 详细评估、配额池与护栏说明

- **多维单 Agent 评估（拒绝黑盒单分）：** 在三个二维帕累托平面、分层能力卡片、期望成本（EC）拆解与贝叶斯先验 → 后验偏移视图中透明展示表现，样本量与覆盖率独立呈现。当前类别主分数为未混合的 `100 × p_rank`（考虑不确定性的可靠性），配合 **`充分实测 · 初步实测 · 估算`**（`Established · Provisional · Est.`：8+ 评级 · 1–7 评级 · 0 评级）证据标签。
- **消除冷启动死锁（`p_rank` vs `p_safe`）与跨账号同臂共享：** 新登记零评分模型从合理的角色/层级先验（`p_rank`）出发，不再被误判为 0 分或被保守下界（`p_safe`）卡死。同一模型与推理档位在关联账号间共享经验质量证据，同时保留各 Harness 本地的健康度与耗时适配。
- **7d / 14d / 30d 等比例节奏缩放与分治重置桶：** 周（`168h`）、双周（`336h`）与月度（`720h`）周期按比例归一化到标准 `168h` 等价时钟（`h_equiv`），配合分治重置分桶（7 天内按日分桶 `0–6`，超过 7 天收敛为 `6.6 / 6.7 / 6.8` 周级父桶），避免远期月额度按天无意义跳动。
- **增量 `L0` 查检层级与可选 `yf benchmark`：** 将纯查书、文档检索、日志摘要（`L0`）与编码/审查安全门槛（`L1–L4`）分离；并支持按需运行零后台消耗的确定性微基准探针包（对齐 `agy-fleet-paper` 与滚动基准）。
- **原生支持 Windows 11、macOS 与 Linux：** Windows 端提供 `install.ps1`、`bin/yf.cmd` / `bin/aw.cmd`、Win32 `LockFileEx`、`WinJobObject` / `taskkill /T`、物理/隧道网卡 `ipconfig` 分类及绕过 `cmd.exe` 的原生 Node 调用；POSIX 端支持 `install.sh` 与纯 XDG 独立模式（不创建 `~/.gemini`）。
- **订阅池生命周期管理：** 当某池下可用 Agent 为零时自动降级至末尾（显示 `无可用 Agent`、保留原始遥测、取消 `EXPIRING` 优先）；Discover 自动归类 `已停用 / 未续费` 并提供 `禁用池`、`重新检查已禁用` 与 `重新启用`；未激活倒计时的 Antigravity 池显示 `激活倒计时` 按钮；无额度订阅 CLI 触发 6 小时 `allowance_unavailable` 退避。
- **热 KV-Cache 亲和、写入保护与 500k 上下文硬上限：** 按模块维护粘性会话（`--module` 或从 `--owns` 推断，`--fresh` 可退出），24 小时内复用热缓存，并在 8 轮、**`min(500k, 80% 窗口)` 硬上下文上限**（大窗口模型 120k 软上限）、分支切换、出错或锁竞争时自动轮换。首轮干净配额错误自动故障转移一次；涉及文件改动或第 2 轮起退出 **`75`（`HANDOFF_REQUIRED`）**。
- **跨家族审查、动态超时与无头会话自动归档：** 代码审查分配给不同模型家族且上限 2 轮；`--dynamic-timeout` 随输出与工具进展续期、遇静默提前终止；无头 `agy` Worker 会话自动打标并归档（完整记录保留在 Archive 中），避免刷屏侧边栏。
- **按池 / 按模型定时时间窗：** 在控制页按星期、具体时段与时区为指定配额池或单个模型设置**定时屏蔽**或**仅时段内放行**规则（例如错峰避开高峰期或预留主力模型给白天工作），受限期间配额总览自动显示 **`当前屏蔽`** 标识。
- **可选强制英语智能体间门控（`/fleet gate`）：** 默认关闭；通过 `/fleet gate on` 开启（支持 `ask` / `auto` / `deny` 模式），在本地钩子中以**零模型 Token** 约束 Agent 间任务简报使用自然英文，同时保留你与主编排器之间的中文或任意语言对话。用于降低非 ASCII Token 开销并保持跨英文主导模型指令一致（属人体工学与一致性选项，非厂商策略保证）。

</details>

<details><summary><b>CLI 配额采集矩阵</b></summary>

额度采集按需触发，**无后台轮询、无第三方代理**。凭据绝不转发给任何第三方服务器，也绝不写入运行账本。

| 池 / CLI | 采集方式 | 重置与边缘状态处理 |
|---|---|---|
| `agy` / `agy-3p`（`Antigravity`） | 官方 `agy usage --json` CLI（当前活跃单账号、0 LLM Token） | 未激活倒计时且无重置时间戳时标为 **`awaiting_clock`**，并提供 **`激活倒计时`** 按钮 |
| `claude`（`Claude Code`） | 官方 `claude -p /usage --output-format json --no-session-persistence --model haiku --tools ""` | 支持 `5h` 与周窗口，支持定时时间窗屏蔽/放行 |
| `omp`（`OMP`） | 官方 `omp usage --json --redact` CLI | 保留上游返回的周/双周/月度周期长度 |
| `muse`（`Muse`） | 官方 `muse usage --json` CLI | 结构化 `no_allowance` / `server_sent_no_usage` 标记 **`allowance_unavailable`** 并退避 6 小时 |
| `gpt-pi`（`Pi` / `openai-codex`） | `pi auth print-bearer-token --provider openai-codex` → 本机直连 `wham/usage`（禁用重定向） | 未显式关联时与 `gpt-omp` 独立计费 |
| `codex`（`Codex CLI`） | 本机 `$CODEX_HOME/auth.json`（`~/.codex/auth.json`）`access_token` → 直连 `wham/usage`（禁用重定向） | 自动跳过 `auth_mode == "apikey"` |
| 未知重置 / 无可用 Agent 的池 | 本地状态与 `RESET_UNKNOWN` / `无可用 Agent` 保护 | `RESET_UNKNOWN` 不给临期折扣；零可用池保留数据并排到末尾 |

自动化查询与使用仍须遵守各服务商的服务条款。

</details>

<details><summary><b>能力边界测试（L0–L4、可选 Lx 与实时活榜单）</b></summary>

- **增量 `L0` 查检层级：** 在完全不破坏 `L1–L4` 契约与 `4×5` 调度阶梯的前提下，允许 `scout`（及自定义 `min_tier=1` 角色）显式指定 `--complexity-tier L0`，用于纯查书、检索、摘要任务；在 `fast-task`、`project-coding`、`review` 与 `advisor` 门槛下严格拒绝。
- **按需本地微基准（`yf benchmark` / `yf bench`）：** 零后台 Token 消耗。在隔离临时目录与 `--stateless` 模式下运行 [`defaults/benchmark_probes.json`](defaults/benchmark_probes.json) 中 5 道零网络、确定性自动评分探针（`L0-lookup`、`L1-format`、`L2-bugfix`、`L3-invariant`、`L4-audit`），采用 Worker 优先边界评估，不因缺少 `L4` 惩罚快速 `L0/L1/L2` 模型。
- **低权重衰减先验，绝不永久覆盖实测：** 实测结果写入 `$AGY_BUDGET_DIR/benchmarks.jsonl`（`ev: "micro_bench"`）。仅**同思考档精确匹配的 `micro_bench` 记录**会在模型尚无本地评级（`local_rated_count == 0`）时以钳位权重 `k_bench ∈ [0.5, 3.0]` 微调初始先验（严禁把 `xhigh` 外推到 `low`、严禁旧通用记录兜底，并自动忽略别名漂移后的过期记录与超时档位），保持 **`估算`**（`Est.`）标注；一旦产生真实评级，立即由本地实测主导。
- **免 Key 自动拉榜与相对锚点区间定位（路由有效权重 = `0`）：** 手动点击「自动获取」或运行 `yf benchmark refresh`，从 **`tbench.ai`（Terminal-Bench）**、**Artificial Analysis Coding Agent Index（AA Coding）** 与 **LiveBench 2.0**（`livebench.ai`）拉取最新快照至 `$AGY_BUDGET_DIR/benchmark-cache/<source>/`（原子切换、保留最近 `2` 版、`24h` 缓存 / `ETag`、零 `eval`）。确认保存的 `external_ref` 与手填 `external_hint` **绝不直接修改路由权重**，仅在同快照、同口径下展示相对你本机已注册锚点的高低/并列区间（CI 重叠判并列、Kendall $\tau_b$ 一致度诊断、绝不插值 `L2.7`）。
- **同思考档与多思考档扫测：** 支持一次串行运行最多 3 个思考档位（扫测默认统一 `180s` 探针超时、区分 `✓ / ✕ / ⏱`、按 `arms[]` 并存不覆盖默认思考档基线）。
- **24h 条件刷新与仅未实测模型自动匹配：** 运行 `yf benchmark refresh`（或 WebUI 的「自动获取」按钮）可按 `24h` TTL / `ETag` 条件请求刷新 **`Terminal-Bench`（`tbench.ai`）**、**`AA Coding`（Artificial Analysis Coding Agent Index）** 与 **`LiveBench 2.0`（`livebench.ai`）** 的免 Key 快照（`--source` 可选 `tbench` / `aa` / `livebench` / `all`，`--force` 绕过缓存强制刷新）。刷新成功后仅对**本机未实测模型**（`local_rated_count == 0`）做自动匹配：唯一精确/别名匹配（或可由 `default_thinking` 唯一确定档位的多思考候选）自动关联，模糊或歧义匹配保留 `needs_confirm` 绝不自动绑定——所有外部榜单参考的路由有效权重均为 **`0`**。
- **可选 `Lx` 前沿探针（路由权重 `0`）：** 在 `L0–L4` 之外，[`defaults/frontier/manifest.json`](defaults/frontier/manifest.json)（`frontier-v1`）另提供 3 道开放式、按执行结果评分的前沿校准探针：`Lx-recovery`（事务存储崩溃恢复）、`Lx-schema`（JSON Schema Draft 2020-12 求值器修复）与 `Lx-protocol`（复制状态机协议反例合成与修复）。可用 `yf benchmark frontier-list` 查看、用 `yf benchmark frontier <agent>` 显式运行；它们仅作基准测试（`routing_weight: 0.0`），绝不改动 `L0–L4` 层级、`max_tier`、`benchmarks.jsonl` 或路由先验。

</details>

<details><summary><b>常用命令参考</b></summary>

| 命令 | 说明 |
|---|---|
| `yf run --role project-coding --owns scripts/ -- "..."` | 自动路由并执行限定路径写入任务（含热粘性会话） |
| `yf run --role review -- "..."` | 自动路由跨模型家族只读审查 |
| `yf plan --role scout --complexity-tier L0` | 预览 `L0` 查检/检索层级的路由结果 |
| `yf plan --role project-coding --specialty backend-systems` | 预览决策策略而不启动 Worker |
| `yf budget --brief` | 查看池经济性、周机会与 5h/重置护栏（`--refresh` 拉取最新遥测） |
| `yf benchmark list` / `yf benchmark status` | 查看 `L0–L4` 探针、活基准参考与已记录的能力边界 |
| `yf benchmark run <agent> --tiers L0,L1,L2` | 按需运行能力边界微基准（`--dry-run` 仅预览不落盘） |
| `yf benchmark record-hint <agent> --source "..."` | 记录带版本时间戳的外部基准参考（`--coding-score`、`--tps`、`--ttft-s`） |
| `yf benchmark refresh` | 以 `24h` TTL / `ETag` 条件请求刷新 `Terminal-Bench`、`AA Coding` 与 `LiveBench 2.0` 快照（`--source` 指定来源，`--force` 强制刷新），并自动匹配未实测模型 |
| `yf benchmark compare --thinking <lvl>` | 按同一思考档位（`<lvl>`）横向对比各 Agent 的基准实测结果 |
| `yf benchmark frontier-list` | 列出可选 `frontier-v1` `Lx` 探针（`Lx-recovery`、`Lx-schema`、`Lx-protocol`）；用 `yf benchmark frontier <agent>` 运行（路由权重均为 `0`） |
| `yf discover --json` | 探测已安装 CLI、原生思考档位及已停用/未续费池 |
| `yf inspect <run_id>` / `yf rate <run_id> clean --user` | 查看运行遥测或记录人工评级（`clean` / `rework` / `takeover` / `fail`） |
| `yf workflow status` / `yf workflow done accepted` | 查看审查轮次并关闭工作流 |
| `yf panel` / `yf panel pair` | 打开本地 `http://127.0.0.1:18920` 面板或配对手机局域网 / TUN 访问 |
| `/fleet gate on` / `/fleet gate off` | 开关可选的零 Token 英文智能体间门控 |

</details>

> **提示 — 用户规则与插件规则的区别：** 可将 [`defaults/AGENTS.example.md`](defaults/AGENTS.example.md) 复制到你自己的全局或项目规则文件（如 `~/.gemini/config/GEMINI.md` 或 `<repo>/AGENTS.md`），按需启用语言与审查门禁规则；它独立于自动加载的插件规则 [`rules/AGENTS.md`](rules/AGENTS.md)（后者的 Agent 名单区块由 `scripts/agent-registry.py sync-rules` 自动刷新）。

<details><summary><b>手机与远程访问（LAN 与 TUN）</b></summary>

默认情况下，`yf panel` 严格绑定本机回环地址 `127.0.0.1:18920`。

- **同 Wi-Fi（无需服务器）：** 运行 `/fleet lan`（或 `yf panel --lan && yf panel pair`）。自动识别 macOS/Linux 物理网卡（`en*` / `eth*` / `wlan*`）与 Windows 物理/隧道网卡（`ipconfig`），手机输入 10 分钟有效的 6 位配对码即可（30 天免重输，随时 `--revoke` 撤销）。
- **远程 TUN 访问：** 默认阻断虚拟 TUN 网卡，须通过 `--networks <cidr>` 显式放行私网段：
  - *Tailscale：* `/fleet lan --networks 100.64.0.0/10`
  - *自建 WireGuard / ZeroTier：* `/fleet lan --networks 10.66.0.0/24`（替换为你的内网段）；请勿将 `18920` 直接暴露到公网。
- **临时 SSH 转发：** `ssh -L 18920:127.0.0.1:18920 <host>`。

</details>

## 技术报告与实测笔记

以下来自个人日常 **8 个订阅池、719 次运行** 的记录及 `CodeRouterBench` 离线回放（单一用户负载，非随机对照试验）：

| 指标 | 记录结果 | 来源 |
|---|---|---|
| 滚动窗口回放 | `CodeRouterBench`（3,095 任务，20 配对种子）：临期余量利用率 `7.7% → 85.9%`（`ood176`）、`15.5% → 94.5%`（`id_test`）；`fleet-sim` Utility `71.94` vs `60.51`（价格贪心），单池停滞率 `81.28%` | 离线模拟器 |
| 热缓存亲和 | `91.7%` 热 KV-Cache 命中率中位数 | 会话缓存遥测 |
| 跨模型家族审查 | 自报通过且进入审查的运行中 `22.6%` 被降级（`14 / 62`） | 跨家族审查日志 |
| 动态超时 | 超时率 `20.4% → 1.2%`（`41` 次在超过基础时限后完成） | 个人日志前后对比 |

完整方法、统计边界、消融实验、负结果与复现脚本见 [`kid0114/agy-fleet-paper`](https://github.com/kid0114/agy-fleet-paper) · DOI [10.5281/zenodo.25654099](https://doi.org/10.5281/zenodo.25654099)。

```bash
git clone https://github.com/kid0114/agy-fleet-paper.git
cd agy-fleet-paper
./reproduce.sh --verify-only
```

## 后续方向

- **订阅重叠与冗余分析（规划中）：** 基于历史运行记录，按任务类型与复杂度层级（`L0–L4`）区分重叠覆盖、低频使用与潜在冗余的订阅方案。

## 社区、使用范围与许可证

欢迎加入社区交流安装配置、调度策略与版本动态：QQ 群 1055633829（`QQ Group 1055633829`，入群说明见 [docs/QQ-GROUP.md](docs/QQ-GROUP.md)）。

YieldFleet 直接调用本机已安装的官方 CLI，零 API 中转、零流量转发，并以只读观测模式同步原生 Antigravity 钩子；不修改鉴权请求头，不绕过配额限制。`scripts/fleet-sandbox.sh` 仅用于为可信测试隔离环境变量与临时目录，不是面向不可信代码的操作系统内核沙箱。请仅配合本人合法授权的订阅使用，并遵守各服务商的服务条款。

[MIT License](LICENSE)。
