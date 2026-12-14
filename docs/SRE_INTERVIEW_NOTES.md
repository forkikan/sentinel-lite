# SRE 面试与简历沉淀（sentinel-lite）

> 基于 **macOS 工作站**（Python 3.9.6 / 3.10.19）与 **ARM64 OpenWrt 边缘 NAS 真机**（RK3328 aarch64 / musl 1.2.5 / Python 3.10.7 / 987 MB RAM）双平台实测数据整理。所有数据均可由 `python3 -m unittest discover -s tests -t . -v` 与 `python3 sentinel.py chaos --json` 一键复现。

---

## 1. 实测基准速查（双平台）

| 指标 / 混沌实验场景 | macOS 工作站实测 | ARM64 OpenWrt NAS（987 MB RAM）真机实测 |
|---|---|---|
| 核心运行时代码规模 | `sentinel_core/` 4 个核心模块，约 979 行，**零第三方依赖**（纯 Python 标准库） | 同左，免编译 / 无 gcc / 无 pip 依赖直接运行 |
| 单元测试覆盖 | `unittest` **11/11 PASS** | `unittest` **11/11 PASS**（10.869s） |
| 控制面常驻内存（RSS） | **27.09 MB**（预算 `< 40 MB`） | **24.98 MB**（仅占 987 MB 整机内存 **2.5%**） |
| 场景 1：HTTP 500 语义假死 → Tier 1 自愈 | Wall MTTR **1.409s** / Incident MTTR **0.78s**，2/2 探针验证通过，自动生成 RCA | Wall MTTR **2.887s** / Incident MTTR **2.16s**，2/2 探针验证通过，自动生成 RCA |
| 场景 2：跨节点 5 服务级联故障 | **1** 条根因告警触发、**4** 条下游抑制（**80.0% 降噪**），休眠工作站零误报 | **1** 条根因告警触发、**4** 条下游抑制（**80.0% 降噪**），休眠工作站零误报 |
| 场景 3：日志膨胀（0.568 MB > 0.5 MB）+ 尾部 `ERROR` | Tier 0 只读告警触发，原日志文件 **0 字节修改** | Tier 0 只读告警触发，原日志文件 **0 字节修改** |
| 场景 4：连续自愈失败 → 断路器防风暴 | 第 **3** 次失败自动熔断为 `OPEN`，拦截后续 **3** 轮重试风暴 | 第 **3** 次失败自动熔断为 `OPEN`，拦截后续 **3** 轮重试风暴 |

---

## 2. 简历 Bullet（可直接复用）

### 中文版（SRE / 运维开发 / 基础设施岗位）

- **边缘轻量级 SRE 自治控制面（sentinel-lite）**：面向 987 MB 内存 ARM64 OpenWrt 边缘节点与 macOS 异构环境，基于纯 Python 标准库设计与实现零依赖可观测与自愈控制面（`sentinel_core/` < 1,000 行）；通过做减法复用 OS 原生能力（`procd`/`launchd`、`logrotate`）并采用 SQLite WAL + 7 天 TTL + 有界 `RingBuffer`，将 ARM64 真机常驻 RSS 控制在 **24.98 MB**（< 40 MB 预算）。
- **多窗口 SLO 告警与拓扑根因降噪**：实现 5m/60m 双窗口 Error Budget Burn-Rate + Hysteresis 滞回评估，并构建跨节点依赖 DAG 与 `always_on` / `ephemeral_workstation` 双角色模型；在 5 服务级联故障混沌实测中将告警量压降 **80.0%**（5 → 1），彻底消除笔记本休眠引发的误报。
- **护栏式分级自愈与双模 RCA**：落地 Tier 0（只读巡检）/ Tier 1（自动重启 + 2/2 探针复验）/ Tier 2（仅建议人工介入）分级闭环与 3 次连续失败熔断断路器（防重启风暴）；ARM64 真机 HTTP 500 语义假死场景实现 **2.89s**（macOS **1.41s**）端到端 MTTR，并自动产出离线确定性 + 可选 LLM 增强的 Markdown RCA 报告。

### English Version (SRE / Platform Engineering)

- **sentinel-lite (Zero-Dependency Edge SRE Control Plane)**: Architected a lean, stdlib-only observability, SLO topology-suppression, and guardrailed self-healing control plane (< 1,000 LOC) for heterogeneous macOS and 987 MB RAM ARM64 OpenWrt edge nodes; eliminated redundant OS/TSDB layers to achieve **24.98 MB RSS** on ARM64 hardware while exposing headless JSON APIs and Prometheus `/metrics`.
- **SLO Burn-Rate & Topology Noise Reduction**: Implemented multi-window (5m/60m) burn-rate evaluation with hysteresis and a cross-node dependency DAG separating `always_on` vs `ephemeral_workstation` liveness—achieving **80.0% alert noise reduction** (5 -> 1) in automated 5-service cascade chaos benchmarks with zero laptop-sleep false pages.
- **Guardrailed Remediation & Dual-Mode RCA**: Built Tier 0/1/2 remediation workflows with 2/2 post-action probe verification and a 3-strike circuit breaker preventing restart storms; measured **1.41s** (macOS) / **2.89s** (ARM64 NAS) wall-clock MTTR on HTTP 500 semantic hangs with deterministic offline + optional LLM-augmented RCA generation.

---

## 3. 高频面试深挖 Q&A

### Q1：为什么不自己实现进程守护、日志轮转或时序数据库（TSDB）？是不是功能太简陋？

**核心思路：架构减法是边缘 SRE 的核心工程能力，而不是妥协。**

1. **不重复造 `launchd` / `procd` / `systemd` 轮子**：
   - OS 原生 init 系统已经把进程拉起、cgroup/oom 调度、开机自启做得极其稳定；在用户态再写 `pgrep`/PID 保活不仅冗余，还会和 `procd`/`launchd` 争抢进程生命周期。
   - `sentinel-lite` 专注 OS 守护进程**看不见的盲区**——**语义假死（Semantic Hang）**：进程 PID 活着，但 HTTP 持续返回 500、连接池耗尽或请求超时。因此我们在配置层甚至显式拒绝 `kind="process"` 探针，把检测面严格收敛到 HTTP/TCP 语义探针。
2. **不重复造 `logrotate` 与日志采集管线（Filebeat/Vector）**：
   - 在 987 MB 内存的 OpenWrt 路由器上维护 inode/offset 状态库、日志指纹库和轮转压缩逻辑，既吃内存又容易引发 eMMC 写放大。
   - `sentinel-lite` 的 `log_watch` 坚持 **Tier 0 只读边界**：只做 `stat` 体积检查 + 尾部固定行数的错误关键词扫描，告警提示由宿主机 `logrotate` 处理，绝不截断、改写或移动业务日志文件（混沌场景 3 实测验证原文件 0 修改）。
3. **不自研 TSDB / `metrics_1m` Rollup 引擎**：
   - 边缘侧只需要短周期窗口（7 天）支撑 5m/60m Burn-Rate 计算和 RCA 现场取证。我们用 SQLite WAL 模式 + 按小时自动 TTL 裁剪满足本地闭环，同时提供标准 Prometheus `0.0.4` 格式的 `/metrics` 端点——需要长期聚合与大盘时直接由外部 Prometheus/Grafana 拉取。
4. **量化收益**：这套减法让核心代码保持在 4 个模块 ~979 行、零第三方依赖，ARM64 OpenWrt 真机实测 RSS 仅 **24.98 MB**，且不阻塞同机运行的旁路由与核心业务。

---

### Q2：如何解决“上游一挂，下游几十条告警刷屏”以及“个人电脑休眠误报”？

**两层机制协同：角色感知活性（Role-Aware Liveness）+ 拓扑 DAG 根因抑制（Topology Suppression）。**

1. **节点双角色模型**：
   - `always_on`（如 7×24 运行的边缘 NAS）：心跳超时即判定节点 `offline`，触发根因告警，并抑制其下挂服务与子节点的派生告警。
   - `ephemeral_workstation`（如会合盖休眠的 macOS 开发机）：心跳超时仅静默标记为 `ephemeral_offline`，**绝不触发告警**，从源头消除夜间/休眠期告警疲劳。
2. **DAG 依赖传播与根因收敛**：
   - 服务与节点之间通过 `depends_on` 和 `parent_node` 构成有向无环图。
   - 评估周期先计算每个服务的 5m/60m Burn-Rate 原始健康状态，再做拓扑归因：如果某个服务的上游节点离线或任意上游依赖处于 `firing`/`suppressed` 状态，该服务状态会被降级为 `suppressed` 并记录 `suppressed_by`，只保留最顶层的根因告警处于 `firing`。
   - 实测效果：5 服务跨节点级联故障场景下，仅触发 1 条根因告警，4 条下游告警被自动抑制（**80.0% 降噪**），且根因 RCA 报告会自动列出被抑制的下游爆炸半径（Blast Radius）。

---

### Q3：自动自愈（Self-Healing）在生产中非常危险，你们怎么防止“重启风暴”和“误杀核心业务”？

**四道硬护栏（Guardrails）：分级授权 + 冷却窗口 + 断路器熔断 + 2/2 二次探针验真。**

1. **Tier 0 / 1 / 2 分级策略**：
   - **Tier 0（只读巡检）**：仅告警，不执行任何变更命令（如日志体积/尾部错误监控）。
   - **Tier 1（无状态可自愈服务）**：允许执行预配置的重启命令，但必须走完整冷却 + 断路器 + 探针验证闭环。
   - **Tier 2（有状态 / 关键业务保护）**：只读探测 + 仅输出人工处理建议（advisory），**绝不自动重启**，也严禁写入业务数据库（例如联调中对外部交易 Web 层严格锁定 Tier 2，零触碰策略进程与业务 `.db`）。
2. **冷却期（Cooldown）与 3 次连续失败熔断（Circuit Breaker）**：
   - 每次重启后强制进入冷却窗口，避免探针尚未收敛就重复拉起。
   - 若连续 **3 次**自愈尝试后服务仍未恢复，断路器立即跳转为 `OPEN` 状态，拦截后续所有自动重启尝试并升级为人工告警（混沌场景 4 实测验证成功拦截后续 3 轮重试风暴），需人工排查后通过 `POST /api/breaker/reset` 显式复位。
3. **2/2 Post-Action Verify（二次探针验真）**：
   - 重启命令返回退出码 `0` **不等于**业务恢复；控制面要求重启后连续 **2 次**语义探针全部通过才将事件标记为 `resolved` 并计算真实 MTTR。

---

### Q4：为什么采用“离线确定性 RCA + 可选 LLM”双模设计，而不是纯 LLM Agent 排查？

1. **确定性基线（0 幻觉、断网可用）**：
   - 边缘故障往往伴随着外网抖动或 API 不可达。确定性引擎直接从本地 SQLite WAL 与宿主机组装结构化证据：故障时间窗、实测 MTTR、拓扑抑制的下游爆炸半径、探针可用率与延迟、宿主机内存/负载、错误日志尾部命中、自愈动作时间线以及最近 `git log` 变更。
2. **可选 LLM 增强与优雅降级**：
   - 当配置了 OpenAI 兼容接口与 `SENTINEL_LLM_API_KEY` 时，将脱敏后的确定性证据喂给模型追加“根因假设与预防建议”；一旦网络超时、鉴权失败或返回异常，立即无缝降级回纯确定性 Markdown 报告，保证 SRE 值班永远有据可查。

---

### Q5：如何保障边缘 Agent 断网时不丢数据也不把 987 MB 设备撑爆 OOM？

- **有界环形缓冲（Bounded `RingBuffer`）**：Agent 内存队列硬上限默认 `1000` 条指标；当控制面不可达导致 `POST /api/ingest` 失败时，通过 `requeue_front` 回灌队首并在超限时按 FIFO 淘汰最旧数据，同时暴露 `agent_buffer_dropped_total` 指标用于可观测自监控——**宁可丢弃最旧样本，绝不无限增长触发 OOM Killer**。
- **双端限流与 TTL 落盘**：控制面采用 SQLite WAL 提升并发读写性能，每小时自动执行 `prune_expired` 清理超过 7 天的明细记录，确保磁盘与内存占用长期平稳。

---

### Q6：开源发布与生产安全边界是怎么做的？

- **模板与私有配置物理隔离**：仓库仅提交脱敏模板 `configs/local_example.json`（占位符 `<NAS_LAN_IP>`、`<BRIDGE_PORT>`）；真实内网配置写入 `configs/local.json` 并由 `.gitignore` 强拦截，同时忽略所有 `*.db`、`.sentinel_state/` 和 `*.log`。
- **只读最小权限**：对外接真实业务（如 Web 状态接口与宿主机日志）默认采用 Tier 2/Tier 0 只读探测，不持有业务写凭证、不修改业务库表与日志文件。
