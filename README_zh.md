# YieldFleet：动态多 Agent 编排路由插件

[English](README.md) | [简体中文](README_zh.md)

[![MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25654099.svg)](https://doi.org/10.5281/zenodo.25654099)
[![Python 3.9+ stdlib](https://img.shields.io/badge/Python-3.9%2B%20stdlib-blue.svg)](#快速开始)
[![macOS & Linux](https://img.shields.io/badge/Platforms-macOS%20%26%20Linux-lightgrey.svg)](#快速开始)
[![Zero External Deps](https://img.shields.io/badge/Dependencies-Zero%20External-brightgreen.svg)](#主要功能)
[![LINUX DO](https://img.shields.io/badge/LINUX-DO-e5a00d?style=flat-square)](https://linux.do)

YieldFleet 是一个本地运行的编程 Agent 路由器与多 Agent 编排工具，支持 Claude Code、OpenAI Codex CLI、Kimi、OMP、Muse、Pi 和 Google Antigravity。它按任务类型持续统计各模型及多 Agent 工作流（编排 → 执行 → 审查）在质量、延迟与成本上的实测表现，并据此动态更新路由——无需手写静态模型分配表，高档模型额度留给真正需要的任务。

同时，它围绕各家订阅的 5 小时与每周滚动用量限额自动调度，让已付费的额度在重置前转化为实际产出，避免无谓消耗高阶池。另外内置热会话复用（保持 KV / 提示词缓存命中）、跨模型代码审查、基于输出进展的动态超时，以及支持电脑和手机浏览器查看的实时本地 WebUI。

可作为 Google Antigravity 插件（`agy-fleet`）、Pi Package（`yieldfleet`）或独立命令行工具（`yf` / `aw`）使用。纯 Python 3.9+ 标准库实现：无 pip 第三方依赖、无 Node 或 Electron 运行时，不做 API 中转或代理，直接调用本机已安装的官方 CLI。

**默认从自动路由开始**（`aw` 与 `yf` 参数一致）：
```bash
aw run --role project-coding --owns scripts/ -- "Implement feature X."
aw run --role review -- "Review the current changes."
aw plan --role project-coding
aw budget --brief
```
`run` 自动选择并执行；`plan` 预览同一决策策略，不启动 Worker。`aw sol -- "Implement feature X."` 等显式指定属于覆盖选项，不是默认入口：保留指定 Agent，或返回准入错误，绝不悄悄换用其他 Agent。只使用你获授权的服务商和项目。

![YieldFleet 多池 5h/7d 配额总览与实时状态面板](docs/images/budget-zh.png)
*本地 WebUI 总览：实时 5 小时与 7 天订阅窗口、临期优先消耗标识、限定池状态与在途 Worker 指标。*

## 命名与帕累托均衡

- **为什么叫 YieldFleet** — **Yield** 取自运筹学中的**收益管理（yield management）**，即针对易逝容量（类似航班座位或酒店房晚）的调度，与金融或 DeFi 理财无关。未使用的订阅周额度在重置时直接归零、无法结转，因此调度的目标是在有效期内将已有订阅容量转化为实际完成的工程产出，而非优化按 Token 计量的单价；**Fleet** 则指本机协同调度的多套编程智能体 CLI。
- **帕累托前沿、边际效用与组合追踪** — YieldFleet 在包月定额订阅之间追踪**动态经济性帕累托（Economic Pareto）**前沿，综合平衡完成质量、延迟、有效订阅配额成本与临期易逝容量，而非按 Token 标价做简单路由，从而让高阶模型保留在边际回报最高的任务上。系统根据本地运行历史在线监测边际质量收益并更新“编排—执行—审查”多智能体组合表现（见 WebUI 的 `Pareto` 与 `Combos` 视图）；当较轻量或临近过期的订阅池表现相当时，会自动将任务分流过去以节省高阶模型用量。

## 主要功能

- **多维单 Agent 评估与组合追踪（拒绝单一黑盒分数）**
  YieldFleet 的单 Agent 评估是**显式的多维评估，而非一个不透明的综合黑盒分数**。系统不把质量、速度与成本之间的取舍压缩进一个数字里，而是并列提供可逐项核查的观测视图：耗时与干净完成率的帕累托关系、期望成本构成、分层能力画像，以及相对先验的贝叶斯偏移；同时追踪本地账本中的“编排器—执行者—审查者”组合表现（对应 WebUI 的 `Control`、`Insights`、`Pareto` 与 `Combos` 视图）。
  所有模型均可按三个可切换的二维帕累托平面和五个能力支柱分别查看，实测样本量与覆盖率独立展示。当前所选任务类别的主分数为未混合的 `100 × p_rank`（考虑不确定性的可靠性），不再以覆盖率加权合成。保守初始先验从第 1 次运行起生效，随本地证据更新；自动探索奖励已禁用。

  ![角色 × 专长多维帕累托前沿：三轴可切换散点平面与时限截断线](docs/images/pareto-zh.png)
  *多维「角色 × 专长」帕累托散点图（当前展示 Speed × Quality 速度 × 质量平面）：Project Coding 与 Review 的实测样本门槛（`n≥5`）前沿曲线与 `1.0×` 有效截止时限线，可一键切换 Speed × Quality、Cost × Quality、Cost × Speed 三种平面。*

  ![五支柱仅实测综合评分卡：分层得分、排名、样本量与覆盖率](docs/images/overall-score-zh.png)
  *五支柱综合评分卡（Observed-only 仅实测视图）：按 Fast / L2 Code / L3 Code / Review / L4 Top 五个层级拆解模型能力，逐柱展示得分与名次、实测样本量（`n`）、证据密度标记及单元格覆盖率（如 `7/11` 格、`80%`），而非只看右上角总分。*

  <details>
  <summary>展开查看贝叶斯先验 → 后验曲线与三轴期望偏移（Expectation Delta）</summary>

  ![贝叶斯先验到后验演化曲线与三轴多维期望偏移](docs/images/insights-bayesian-zh.png)
  *贝叶斯能力与期望偏移（Bayesian Capability & Expectation Δ）：可交互的先验 → 后验成功率曲线（Prior 92% → Posterior 98.9%，含 90% 置信区间）与逐次运行回放（Step replay），并对比各模型在执行（Execution）、时效（Timeliness）和质量（Quality）三个维度相对先验期望的零中心偏移（含 90% 可信须线与效率倍率）。*

  </details>

  ![多智能体工作流三阶段分支流向图](docs/images/combos-zh.png)
  *基于本地运行历史在线追踪的「主编排 → 执行器 → 审查器」三阶段组合流向图。*

  <details>
  <summary>展开查看多智能体组合 2D 帕累托散点图与 95% 可信区间</summary>

  ![多智能体组合 2D 帕累托散点图](docs/images/combos-scatter-zh.png)

  </details>

  <details>
  <summary>展开查看主编排器记分卡（Workflow Engineering Utility 与会话杠杆）</summary>

  ![主编排器记分卡：工程效用 v2 散点图与独立会话杠杆指标](docs/images/insights-main-zh.png)
  *主编排器（Main Orchestrator）分析视图：工程效用 v2（Workflow Engineering Utility v2）相对已闭环工作流数的散点与 95% 置信区间，以及独立会话记分卡（编排占比、Worker 杠杆中位数与已知成本）。*

  </details>

- **滚动 5h/7d 额度窗口调度（`yf plan`）**
  跟踪各池的 5 小时短时余量、7 天到期额度、重置信用额度及共享账号别名，优先消化临近重置的周期余量，并在接近 5 小时冷却上限前跨池分流。

  ![4×5 L1–L4 调度阶梯：能力下限门控、实时烧额折扣、近似平局标签与证据来源标记](docs/images/control-zh.png)
  *L1–L4 四个层级 × 五类角色的调度阶梯（Dispatch Ladder）：能力下限门控（Floor L1–L3）、实时烧额折扣（划线原价与火焰折扣标记）、近似平局（Near tie）标签，以及实测 / 稀疏 / 先验（Observed / Sparse / Prior）证据来源标记与手动锁定状态。*

  <details>
  <summary>展开查看五分量期望成本（EC）拆解与 #1 胜出原因</summary>

  ![单 Agent 五分量期望成本拆解条形图](docs/images/ec-breakdown-zh.png)
  *期望成本（Expected Cost）拆解：将 project-coding 等角色下的候选模型成本逐项分解为配额等价成本（Quota eq.）、等待时间（Wait time）、超时截断（Timeout clip）、返工/升级（Rework / Esc.）和接管兜底（Takeover）五个分量，并用一行通俗结论解释第 1 名为何优于第 2 名。*

  </details>

- **定时时间窗与可选的智能体间英文门控**
  定时时间窗（Scheduled time windows）支持按星期、具体时段与时区对指定配额池或 Agent 设置“时段内禁止”或“仅时段内允许”调度。可选的零 Token 智能体间英文门控（`/fleet gate on|off`，默认关闭）让你与主对话保持偏好的自然语言，同时将 Agent 间任务简报切换为自然英文——贴合以英文为主的推理链（CoT）、技术文档与论文语料，提升指令遵循保真度并降低非 ASCII Token 开销。

  ![定时时间窗、优先消耗池与英文门控策略面板](docs/images/guardrails-zh.png)
  *护栏与控制面板：按星期/时段/时区配置配额池或 Agent 的定时时间窗规则、优先消耗池聚焦、英文门控开关与 `--allow-cjk` 策略，以及运行中检查节奏设置。*

- **多服务商协作（不绑定单一厂商或客户端）**
  多数工具默认假定单一服务商、单一模型与单一客户端。YieldFleet 允许日常保留 Google Antigravity / Gemini 用于对话与任务规划，同时将编码和审查任务分派给 Claude Code、OpenAI Codex CLI、Kimi、OMP、Muse 与 Pi，使日常用量在已有订阅之间保持均衡。
  **使用环境与品牌标识说明：** YieldFleet 主要在 Google Antigravity 作为主编排线程的环境中构建并长期实测（将编码与审查子任务委派给 Claude Code、Codex CLI、Kimi、Pi、OMP 和 Muse），因此本文实时截图左上角显示 `agy-yfleet` 品牌、编排视图中出现 Gemini 模型。WebUI 左上角品牌会随你的运行宿主自动适配：Antigravity 下为 `agy-yfleet`，Pi 下为 `pi-yfleet`，设置 `FLEET_HOST` 时为 `<host>-yfleet`，独立 CLI 模式下则显示 `YieldFleet`。

- **轻量无依赖、实时状态同步与原生 Antigravity 集成**
  与独立的 Electron 或桌面工作树应用（如 Orca、T3 Code）不同，YieldFleet 不额外引入桌面外壳或外部运行时依赖；相比通常需要按智能体或工作树手动配置固定模型的工具（如 `omp`、T3 Code 以及大部分场景下的 Orca），它无需静态手动绑定模型即可自动调整候选池。
  该项目主要在 Google Antigravity 的开发、测试与日常使用中演进，会将在途 Worker 的运行状态、心跳、只读观测的原生 `invoke_subagent` 与 `/swarm` 遥测以及 5h/7d 额度窗口实时同步至本地账本与 WebUI（同时提供零 Token `/fleet` 钩子、不创建 `~/.gemini` 的纯 XDG 独立 CLI 与原生 Pi Package 支持）。

- **热 KV-Cache 亲和与写入安全保护（`--owns`、退出码 `75`）**
  在条件允许时复用已有热缓存的池与会话（个人记录中热缓存命中率中位数为 91.7%）；`yf run` 会自动复用按模块划分的粘性会话（`--module` 或从 `--owns` 推断，传 `--fresh` 可退出复用），在 24 小时内复用热语义上下文与 KV-Cache，并在达到 8 轮、100k 上下文、切换分支、发生错误或并发锁竞争时自动轮换会话。支持通过 `--owns PATH` 限定写入任务在仓库中的路径范围；自动派发在首轮未改动文件时遇到配额错误会换池重试一次，若文件已修改或运行已超过第 1 轮，则以退出码 `75`（`HANDOFF_REQUIRED`）停止并等待交接。显式指定和续接身份绝不自动换用其他 Agent。

- **跨模型家族审查与 2 轮上限**
  将代码审查分配给与执行者不同的模型家族，并将“审查—修复”循环限制在 2 轮以内（个人运行记录中，自报通过且进入审查的运行有 22.6% 被另一模型家族降级）。

- **基于输出进展的动态超时（`--dynamic-timeout`）**
  作为运行期辅助保障，当流式输出或工具调用持续推进时延长超时时间，并在长时间静默无响应时比固定长超时更早结束进程（在个人运行记录中，超时率由 20.4% 降至 1.2%，共有 41 次运行在超过初始基础时限后正常完成）。

  ![在途 Worker 实时步骤流、动态超时续期与按会话分组的运行账本](docs/images/runs-zh.png)
  *实时同步的 Worker 步骤流、动态超时续期状态、按会话分组的历史运行记录、热缓存命中率与结果评分。*

  ![按模型与推理档位统计的执行可靠性与速度/思考深度面板](docs/images/insights-reliability-zh.png)
  *按模型与推理档位拆分的执行可靠性（Execution Reliability：按时完成 vs 超时续期后成功 vs 运行中超时或停滞超时）与速度及推理深度（Speed & Reasoning Depth：净输出 TPS p50、首 Token 延迟 TTFT p50、思考占比中位数）。*

- **本地 WebUI 与可选钩子（`yf panel`、`/fleet gate`）**
  内置纯标准库实现的本地状态面板（`http://127.0.0.1:18920`，含 `Pareto` 前沿、`Combos` 组合、实时预算与运行账本视图），支持可选的手机局域网配对（`yf panel pair`）、原生推理档位探测（`yf discover`），以及默认关闭的零 Token 智能体间英文提示词门控（`/fleet gate on|off`）。

  ![16 周多 CLI Token 与折算成本用量热力图](docs/images/heatmap-zh.png)
  *跨 Antigravity、Claude Code、Codex CLI、Kimi 与 Pi 的用量热力图，支持按天查看模型占比、CLI 来源与缓存命中率。*

## 快速开始

需要 Python 3.9+（macOS 或 Linux），以及已安装并登录个人订阅账号的受支持编程智能体 CLI。

```bash
git clone https://github.com/kid0114/yieldfleet.git
cd yieldfleet
```

### 方式 A：Google Antigravity 插件

```bash
./install.sh --mode agy-plugin --dry-run
./install.sh --mode agy-plugin
```

在 Antigravity 中运行 `/fleet` 打开本地面板，或运行 `/fleet budget` 查看各池余量。原生 `invoke_subagent` 与 `/swarm` 遥测以只读观测模式自动同步；桥接层不会启动或终止 Worker，也不保存提示词、模型回复或代码 diff。

### 方式 B：独立 CLI（`yf` / `aw`）

```bash
./install.sh --mode standalone --dry-run
./install.sh --mode standalone
yf budget --brief
```

请将 `~/.local/bin` 加入 `PATH`（`aw` 会作为 `yf` 的简短别名一并安装）。独立模式使用 XDG 目录（`~/.config/yieldfleet`），不会创建 `~/.gemini`。

YieldFleet 可 100% 独立运行、零外部依赖：任务执行直接调用本机已安装的官方 CLI，不经任何 API 中转或流量转发。额度采集在官方提供查询命令时优先使用官方 CLI（例如通过 `agy usage --json` 按需读取 Antigravity 5h/7d 额度进度条：仅限当前登录的单个活跃账号、零 LLM Token 消耗、无后台轮询、无需额外配套工具）；对于没有官方额度子命令的服务商（如 Codex/Pi），仅在本机读取其 CLI 已保存的本地凭据（Codex `auth.json` 中的访问令牌或通过 `pi auth` 获取的 Bearer 令牌），并严格用于从本机直接向该服务商官方用量接口发起查询——凭据绝不转发给任何第三方服务器，也绝不写入运行账本。自动化查询与使用须遵守各服务商的服务条款。

可选的容器环境检查（在断网 Docker 容器中验证离线命令、XDG 路径隔离与卸载流程）：

```bash
bash scripts/test-clean-docker.sh
```

卸载命令：`./install.sh --mode standalone --uninstall`（加 `--purge` 可同时删除安装器初始化的配置文件）。

### 方式 C：原生 Pi Package

```bash
pi -e .
pi install https://github.com/kid0114/yieldfleet.git
```

只需 `python3` 在 `PATH` 中，无第三方 npm 运行时依赖。在 Pi 中可用 `/fleet` 控制本地面板与订阅池，用 `/yf` 查询命令行状态，用 `/skill:yieldfleet` 加载任务派发说明。

**初始配置：** 运行 `yf discover --json` 探测本机已安装的 CLI 与原生推理档位，再将 `agents.json` 精简为你实际持有的订阅池。
保守初始先验从第 1 次运行起生效，并随本地记录的运行结果逐步更新，不启用自动探索覆盖。

![角色化六宫格外部代理登记抽屉与预期基线预览](docs/images/agents-drawer-zh.png)
*角色化代理登记抽屉（自动 / 轻量 / 开发 / 资深 / 审查顾问 / 自定义），自动预览 Prior S0 预期基线并与 CLI 探测联动。*

## 常用命令

`yf` 与别名 `aw` 参数一致；未传 `--refresh` 时，状态查询读取本地记录。

| 命令 | 说明 |
|---|---|
| `yf run --role project-coding --owns scripts/ -- "Implement feature X."` | 自动选择并执行限定路径的写入任务，保留符合条件的热粘性会话 |
| `yf run --role review -- "Review the current changes."` | 自动路由只读审查任务 |
| `yf plan --role project-coding --specialty backend-systems` | 预览同一自动决策策略，不启动运行 |
| `yf budget --brief` | 查看有效池经济性、每周机会与独立护栏（加 `--refresh` 拉取遥测） |
| `yf run --role scout -- "Summarize the test layout."` | 自动路由只读探查任务 |
| `yf sol --dynamic-timeout -- "Review recent changes in adapters/."` | 显式指定 / 覆盖选项；保持指定 Agent，或返回可用性错误 |
| `yf inspect <run_id>` | 查看耗时、退出分类、缓存统计与运行结果记录 |
| `yf rate <run_id> clean --user` | 记录人工评分（`clean`、`rework`、`takeover` 或 `fail`） |
| `yf workflow status` / `yf workflow done accepted` | 查看审查工作流状态，或将已审查流程标记完成 |
| `yf panel` / `yf panel pair` | 打开本地 `http://127.0.0.1:18920` 面板，或配对手机局域网访问 |
| `yf discover --json` | 探测已安装的智能体 CLI 及其支持的原生推理档位 |
| `/fleet gate on` / `/fleet gate off` | 开关可选的智能体间英文提示词门控 |

内置角色：`scout`（只读）、`fast-task` 与 `project-coding`（写入）、`review`（只读）、`advisor`（无工具）。

### 手机与远程访问面板（局域网与 TUN 组网）

默认情况下，`yf panel` 仅绑定本机回环地址 `127.0.0.1:18920`。

- **在家同 Wi-Fi（零配置、无需服务器）：** 运行 `/fleet lan`（或独立 CLI `yf panel --lan && yf panel pair`）。面板会自动识别物理局域网网卡（`en*` / `eth*` / `wlan*`），手机浏览器打开输出的局域网地址并输入 10 分钟有效的 6 位一次性配对码即可（已配对设备 30 天内免重输，随时可用 `--revoke` 撤销所有设备）。
- **出门在外远程查看（有无自建服务器均可）：** 出于安全考虑，面板默认不放行虚拟 TUN 网卡，需通过 `--networks <cidr>` 显式放行私网段：
  - **无自建服务器 / 公网 IP：** 在电脑和手机安装 **Tailscale**（个人免费），放行其内网段即可：`/fleet lan --networks 100.64.0.0/10`（或 `yf panel --lan --networks 100.64.0.0/10 && yf panel pair`）。
  - **已有 WireGuard / ZeroTier TUN 组网：** 同理放行你自己的内网段（例如 `--networks 10.66.0.0/24`），无需也不建议将 `18920` 端口直接暴露到公网。
- **仅临时远程查看（不装组网工具）：** 保持默认本机回环监听，通过 `ssh -L 18920:127.0.0.1:18920 <host>` 转发端口即可。

![手机端通过局域网或 TUN 访问面板：实时多池 5h/7d 配额与五维实测评分卡](docs/images/mobile-zh.png)
*通过同 Wi-Fi 局域网或 Tailscale / WireGuard TUN 配对的双手机端视图：实时多池 5h/7d 配额进度条（含优先消耗与重置标识，左）与五维仅实测（Observed-only）模型评分卡（右）。*

## 工作原理

```mermaid
flowchart LR
    A[用户 / 编排器] --> B[yf plan：5h/7d 窗口 + Pareto/组合匹配]
    B --> C[热缓存池 / 会话]
    C --> D[受控 CLI 运行]
    D --> E[跨模型家族审查]
    E --> F[本地账本 + WebUI Pareto/Combos]
    F -. 在线先验与组合统计 .-> B
```

- **检查额度窗口与可用条件** — 排除处于冷却期、5h/7d 余量不足、缺少所需工具能力或受共享账号别名限制的订阅池。
- **按风险调整后的期望成本（EC）排序** — 先确认授权、执行安全与任务适配，再使用考虑不确定性的 `p_rank` 最小化建模 EC。帕累托视图与 Expected Loss 用于诊断，不是另一套自动排序器。
- **运行过程监测** — 优先复用热会话，仅在流式输出或工具事件持续推进时延长超时；首轮无文件改动时遇到配额错误可换池重试一次，涉及文件改动或多轮状态后以退出码 `75`（`HANDOFF_REQUIRED`）停止。
- **跨家族审查与在线更新** — 交由不同模型家族执行最多 2 轮审查，并将结果与人工评分写入本地账本，持续更新 Pareto 排序与 WebUI `Combos` 组合视图。

### v1.0 路由经济性与安全边界

- **建模成本不等于账单：** EC（$）综合配额等价消耗、时间、超时风险、返工/升级与接管假设，是风险调整后的路由估计，不是服务商实际计费、发票或节省保证。订阅费与按量费用仍以服务商规则为准。
- **自适应周节奏：** 较强的临期曲线按有效盈余在剩余 **72h–96h** 开始（**84h 中点**），并在 **Day 1–3（第 1–3 天）** 对超前于使用进度的余量施加温和倾斜，而非周初突变。临近重置时安全余量逐步收窄；重置时间未知时不给临期折扣，仍保护低余额。
- **连续 5h 混合：** 当 5 小时余量从 50% 降至 20% 时，将周 lambda 连续混合至保守水平，不因即将重置而解除保护。`budget --brief` 按池 lambda（两位小数）、重置紧迫度、剩余小时、有效周余额降序及池 ID 排序，不可用池置后。`EXPIRING` 每周机会与 `BURST_GUARDED` / `CONSERVE` 护栏独立显示，并明确标注 `RESET_UNKNOWN`、`COOLDOWN`。池 lambda 仅描述经济性，不代表所有任务都有资格使用折扣。
- **健康锚点质量门槛：** 折扣不能绕过任务适配。存在健康且非保守候选时，以其建立质量参考；不能让保守池仅凭参考分数排除健康替代项。折扣还须满足绝对 `p_rank` 门槛：L1 0.58、L2 0.68、L3 0.75、L4 0.80。
- **保留热粘性会话：** 不因微小价格差丢弃符合条件的热上下文，保留显式工作区和 `-s` 续接语义；`--fresh` 可退出复用。安全、健康与额度准入仍然有效。
- **共享池原子预留：** Worker 在执行前按规范计费身份持有跨进程锁，预留预计用量；别名共享余量。租约和完成后的遥测核对避免多个 Worker 同时花费同一份已知额度；未知用量按保守并发上限处理，不视为无限容量。
- **显式指定提示：** 被接受的保守或突发受限指定，仅在新会话首轮执行前向 stderr 输出一行事实通知。JSON、quiet、`/fleet only` 和续接场景不输出；被拒绝或冷却中的指定返回准入错误，不建议重新派发，也不声称任务已完成。

## 与相关工具的对比

| 维度 | YieldFleet | API 网关（LiteLLM / OpenRouter） | 工作树 GUI（T3 Code / Orca） |
|---|---|---|---|
| 运行依赖与形态 | Python 3.9+ 标准库 CLI + 本地 WebUI（无 Electron、Node 或 pip 依赖） | 本地或托管 HTTP 代理服务 | Electron / 桌面 GUI 应用程序 |
| 主要职责 | 在线追踪 Pareto/组合表现并均衡调度 5h/7d 包月订阅池 | 路由按量计费的 HTTP API 请求 | 管理 Git 工作树与交互式编程会话 |
| 模型分配与状态同步 | 在线自动选池（无需静态手动绑定）；实时同步在途 Worker 心跳、原生 `/swarm` 与子智能体状态及 5h/7d 窗口 | 由调用方指定模型 ID 或按静态规则回退 | 主要按会话、智能体或工作树手动指定模型（如 T3 Code、Orca，以及 `omp` 等 CLI 工具） |
| 预算单位 | 滚动 5h/7d 窗口、周期余量与重置额度 | 按 Token 计费的 API 支出 | 侧重会话与工作区组织 |
| 上下文复用 | 热池与会话级 KV-Cache 亲和 | 服务商侧提示词缓存 | 分支与工作树目录状态持久化 |
| 运行控制 | 首轮配额故障转移（`--owns`、退出码 `75`）与动态超时续期 | 请求级超时与重试 | 界面内的会话交互控制 |
| 代码审查 | 跨模型家族审查（最多 2 轮） | 由上层应用自行提供 | 人工检视 diff 与应用内流程 |

这几类工具位于不同层级，可以配合使用：API 网关负责按量接口转发，桌面 GUI 负责工作区与工作树管理，YieldFleet 负责在多份包月订阅之间追踪模型与工作流组合、均衡额度窗口并协调代码审查。

## 运行记录与技术报告

以下为个人日常使用中 8 个订阅池、719 次运行的统计汇总，以及在 CodeRouterBench 上的离线回放结果：

| 指标 | 记录结果 | 来源 |
|---|---|---|
| 滚动窗口与离线回放 | CodeRouterBench（3,095 个任务，20 组配对种子，无实时 API 调用）：临近过期余量利用率 7.7% → 85.9%（`ood176`）、15.5% → 94.5%（`id_test`）；`fleet-sim` 综合效用（Utility）71.94 vs 60.51（价格贪心基线），单池停滞率 81.28% | 离线模拟器与公开基准数据集 |
| 热缓存亲和 | 热 KV-Cache 命中率中位数 91.7% | 会话缓存遥测记录 |
| 跨模型家族审查 | 自报通过且进入审查的运行中 22.6% 被降级（14 / 62） | 跨家族审查日志 |
| 动态超时 | 超时率 20.4% → 1.2%（41 次运行在超过基础时限后完成） | 个人运行日志切换前后对比 |

上述生产日志来自单一使用者日常工作负载的记录，并非随机对照试验；审查降级率反映不同模型家族之间的审查分歧，不等同于独立测试集测得的缺陷率。这些个人日志与文中实时 WebUI 截图均来自同一个以 Google Antigravity 为主编排环境的日常使用场景：由 Antigravity（Gemini 模型）承担主编排线程，并将编码与审查切片委派给 Claude Code、Codex CLI、Kimi、Pi、OMP 与 Muse——因此截图左上角品牌为 `agy-yfleet`、编排视图中包含 Gemini 模型；而在你自己的宿主环境中，面板品牌会自动适配（`agy-yfleet` / `pi-yfleet` / `<host>-yfleet` / `YieldFleet`）。具体方法、统计边界、消融实验、负结果与离线验证脚本见 [`kid0114/agy-fleet-paper`](https://github.com/kid0114/agy-fleet-paper) (DOI: [10.5281/zenodo.25654099](https://doi.org/10.5281/zenodo.25654099))：

```bash
git clone https://github.com/kid0114/agy-fleet-paper.git
cd agy-fleet-paper
./reproduce.sh --verify-only
```

## 使用范围、本地运行方式与许可证

YieldFleet 在本地直接调用你已安装的官方 CLI（零 API 中转、零流量转发），并以只读观测模式读取原生 Antigravity 钩子状态；它不修改鉴权请求头，也不绕过配额限制。额度采集在官方提供查询命令时优先使用官方 CLI 用量命令（如 `agy usage --json`）；对于没有官方额度子命令的服务商（如 Codex/Pi），仅在本机读取该 CLI 已保存的凭据，并严格用于从本机直接向该服务商的用量接口查询用量——凭据绝不转发给任何第三方服务器，也绝不持久化到运行账本。请仅将其用于你本人合法付费并获授权使用的订阅账号，遵守各服务商的速率限制与冷却规则；自动化使用须遵守各服务商的服务条款。

`scripts/fleet-sandbox.sh` 仅用于为可信测试隔离环境变量与临时目录，不是面向不可信代码的操作系统内核沙箱。

[MIT License](LICENSE)。
