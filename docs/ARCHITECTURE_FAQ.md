# 架构设计复盘与工程 FAQ（Architecture & Design FAQ）

> 本文档记录 `sentinel-lite` 在低内存边缘节点（如 987 MB RAM ARM64 OpenWrt NAS / Python 3.10.7）与 macOS 工作站（Python 3.9.6）异构环境下的核心架构取舍、韧性验证方法与演进边界。所有基准数据均可通过 `python3 -m unittest discover -s tests -t . -v`（20/20）与 `python3 sentinel.py chaos --json` 一键复现。

---

## 1. 为什么刻意裁剪进程守护、日志轮转与自研 TSDB？

**核心原则：在 1 GB 以内的边缘设备上，“架构减法”比“大而全”更难、也更关键。**

1. **不重复造 `procd` / `systemd` / `launchd` 轮子**：
   - 操作系统原生 init 守护进程在进程拉起、资源限额（如 `systemd` 的 `MemoryMax=80M`、`procd` respawn）与开机自启方面已经极其成熟；在用户态再写 `pgrep`/PID 保活不仅冗余，还会和 init 系统争抢生命周期控制权。
   - `sentinel-lite` 专注捕获 init 系统**看不见的盲区——语义假死（Semantic Hang）**：进程 PID 依然存活，但 HTTP 持续返回 500、连接池耗尽或请求超时。配置校验层甚至显式拒绝 `kind="process"` 探针，将检测面严格收敛到 HTTP/TCP 语义探针。
2. **不重复造 `logrotate` 与重型日志管线（Filebeat / Vector）**：
   - 在嵌入式闪存（eMMC/SD）与低内存设备上维护 inode/offset 状态库、日志指纹和压缩轮转，既消耗内存又容易造成写放大。
   - `LogWatch` 坚持 **Tier 0 只读边界**：仅执行 `stat` 文件体积检测与末尾固定行数（带 `errors="replace"` 容错处理非 UTF-8 字节）的错误关键字匹配，绝不截断、移动或改写原始日志文件（混沌场景 3 与 `test_resilience.py` 均验证原文件 0 字节修改）。
3. **不自研 TSDB 引擎，仅做 SQLite 轻量分桶降采样**：
   - 边缘侧本地只需要短周期窗口（7 天）支撑 5m/60m Burn-Rate 计算和现场 RCA 取证。控制面采用 **SQLite WAL 模式 + 按小时自动 TTL 裁剪**满足本地闭环，并通过 SQLite `GROUP BY` 分桶聚合（`query_series`）直接产出趋势数据，绝不把原始明细全量加载进 Python 内存；同时提供标准 Prometheus `0.0.4` 文本格式的 `/metrics` 端点——需要长期存储、MetricsQL 查询与可视化大盘时，按“三层可观测性阶梯”选择 VictoriaMetrics 或 Prometheus + Grafana 接管。
4. **量化收益**：
   - 核心运行时仅 `sentinel_core/` 4 个模块（~1,208 行）+ `sentinel.py`（175 行）+ 单文件状态页（167 行），**零第三方依赖**，免编译/免 pip 直接运行；ARM64 OpenWrt 真机常驻 RSS 实测 **24.98 MB**（仅占 987 MB 整机内存约 2.5%）。

---

## 2. 如何解决“上游一挂，下游刷屏”与“笔记本休眠误报”？

**两层机制协同：角色感知活性（Role-Aware Liveness）+ 拓扑 DAG 根因抑制（Topology Suppression）。**

- **节点双角色模型**：
  - `always_on`（如 7×24 运行的边缘 NAS / 服务器）：心跳超时即判定节点 `offline`，触发根因告警，并抑制其下挂服务与子节点的派生告警。
  - `ephemeral_workstation`（如会合盖休眠的开发机）：心跳超时后静默标记为 `ephemeral_offline`，**不触发告警也不触发自愈**，从源头消除夜间/休眠期的告警疲劳。
- **DAG 依赖传播与根因收敛**：
  - 服务与节点通过 `depends_on` 和 `parent_node` 构成有向无环图。
  - 每个评估周期先计算单服务的 5m/60m 双窗口 Error Budget Burn-Rate 与滞回（Hysteresis）状态，再做拓扑归因：一旦上游节点离线或任意上游依赖处于 `firing`/`suppressed` 状态，下游服务即降级为 `suppressed` 并记录 `suppressed_by`，仅保留最顶层根因处于 `firing`。
  - 实测效果：5 服务跨节点级联故障场景下，仅触发 **1** 条根因告警，**4** 条下游告警被抑制（**80.0% 降噪**），且根因 RCA 报告自动列出被抑制的下游爆炸半径（Blast Radius）。

---

## 3. 自动自愈（Self-Healing）如何防止“重启风暴”与“误杀核心业务”？

**四道硬护栏（Guardrails）：分级授权 + 冷却窗口 + 3 次连续失败熔断 + 2/2 二次探针验真。**

1. **Tier 0 / 1 / 2 分级策略**：
   - **Tier 0（只读巡检）**：仅观测告警，不执行任何变更命令（如日志体积/错误巡检）。
   - **Tier 1（无状态可自愈服务）**：允许执行预配置重启命令，但必须受冷却、断路器与二次验真约束。
   - **Tier 2（有状态 / 关键业务保护）**：只读探测 + 仅输出人工处理建议（advisory），**绝不执行重启命令**，也绝不写入外部业务数据库。在生产边缘节点首次上线阶段，建议全部真实业务先以 Tier 2 / Tier 0 灰度观察，验证探针信噪比后再按需对无状态组件放开 Tier 1。
2. **冷却期（Cooldown）与断路器（Circuit Breaker）**：
   - 每次重启后进入冷却期，避免探针尚未收敛就重复触发。
   - 连续 **3 次**自愈尝试均未恢复时，断路器自动跳变至 `OPEN` 状态，拦截后续所有自动重启并升级告警（混沌场景 4 验证拦截后续 3 轮风暴），需人工排查后通过 `POST /api/breaker/reset` 或 Web 状态页显式复位。
3. **2/2 Post-Action Verify**：
   - 重启命令返回退出码 `0` 并不代表服务恢复；控制面要求连续 **2 次**语义探针全部通过才将 Incident 标记为 `resolved` 并结算真实 MTTR。

---

## 4. 为什么采用“离线确定性 RCA + 可选 LLM”双模设计？

- **确定性基线（零幻觉、断网可用）**：边缘故障常伴随外网抖动或上游 API 不可达。确定性引擎直接从本地 SQLite WAL 与宿主机收集结构化现场证据：故障时间窗、实测 MTTR、被抑制的下游爆炸半径、探针可用率/延迟、宿主机内存/负载、错误日志尾部命中、自愈时间线与近期 `git log`。
- **可选 LLM 增强与优雅降级**：配置 OpenAI 兼容端点与 `SENTINEL_LLM_API_KEY` 后，可将脱敏证据交由模型追加根因假设与预防建议；一旦遇到超时、鉴权失败或响应异常，自动无损回退至纯确定性 Markdown 报告。

---

## 5. 断网与高并发场景下如何保证不 OOM、不锁死？

- **边缘侧有界环形缓冲（`RingBuffer`）**：Agent 内存缓冲硬上限默认 `1000` 条；当控制面不可达导致 `POST /api/ingest` 失败时，批次通过 `requeue_front` 回灌队首并在超限时按 FIFO 淘汰最旧样本，同时暴露 `agent_buffer_dropped_total` 自监控指标——**宁可丢弃最旧样本，绝不无限增长触发 OOM Killer**。
- **控制面 SQLite WAL 并发控制**：启用 `PRAGMA journal_mode=WAL` 与 `busy_timeout`，配合线程锁与读写分离，在 `tests/test_resilience.py` 的 **4 写 + 2 读并发压测**下无 `database is locked` 异常；后台每小时执行 `prune_expired` 清理 7 天前历史记录，保持文件体积平稳。
- **双前端零冲突策略**：内置单文件 `sentinel_core/static/index.html`（无构建链、零外部 JS/CSS CDN）用于内网断网急救与快速复位熔断器；需要长周期趋势图与多维聚合时，通过标准 `/metrics` 对接 Prometheus + Grafana。

---

## 6. 持续验证与质量门禁

- **多版本矩阵 CI（`.github/workflows/ci.yml`）**：每次推送与 PR 自动在 **Python 3.9 / 3.10 / 3.12** 上运行全部 **20 项单元测试**（含并发、断连重连、畸形 HTTP 400/404、非 UTF-8 日志、飞书/Lark Webhook 格式化、SQLite 分桶降采样与 SVG 看板校验）。
- **自动化混沌基准门禁**：CI 直接执行 `python3 sentinel.py chaos --json`，对 RSS 占用（`< 40 MB`）、语义假死自愈、80% 告警降噪、日志零修改、断路器防风暴逐项断言，防止后续迭代引入内存膨胀或逻辑退化。
- **配置与权限隔离**：公开仓库仅保留脱敏模板 `configs/local_example.json`；真实内网配置 `configs/local.json`、`*.db` 与 `.sentinel_state/` 均由 `.gitignore` 强拦截，并在 `docs/RUNBOOK.md` 中沉淀了标准值班 SOP。

---

## 7. 三层可观测性阶梯（Three-Tier Observability Ladder）

按资源预算与查询需求逐级选择，三层共用同一 `/metrics` 端点，不需要改造采集侧：

| 层级 | 技术栈 | 运行期内存（RSS） | 适用场景 |
|---|---|---|---|
| **1. 内置零依赖** | `sentinel-lite` SQLite 分桶降采样 + 单文件内联 SVG 趋势看板（`GET /`，1h/6h/24h） | 实测约 25 MB（ARM64 OpenWrt NAS 24.98 MB） | 1 GB 级边缘节点、断网内网、值班现场快速排障 |
| **2. 轻量级** | `deploy/docker-compose.vm.yml`：VictoriaMetrics 单节点 + `vmui`（15s 抓取、7 天留存、30% 内存上限） | 约 40 MB | 单节点 NAS/家庭实验室，需要 MetricsQL 与更灵活趋势查询，同时保持极简运维 |
| **3. 企业级** | 根目录 `docker-compose.yml`（保持不变）：Prometheus + Grafana 预置面板 | 数百 MB 以上 | 多节点生产环境、长期存储、已有 Grafana/Alertmanager 体系 |

```bash
# 第二层轻量 VictoriaMetrics 快速启动
docker compose -f deploy/docker-compose.vm.yml up -d
# Sentinel 看板: http://127.0.0.1:8799/
# vmui:          http://127.0.0.1:8428/vmui
```

- 第一层内置看板通过 `GET /api/metrics/series?window=1h|6h|24h` 在 SQLite 侧完成 `GROUP BY` 分桶求均值并按序列截断至最近 120 个桶，纯内联 SVG `polyline` 渲染，零 CDN/JS 依赖，空库时展示友好空态。
- 第二层编排在 `deploy/` 目录下独立维护，根目录企业级参考编排保持原样；如需更强查询能力可无缝升级到第三层。
