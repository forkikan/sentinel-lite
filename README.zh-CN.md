# sentinel-lite

English: [README.md](README.md) | **简体中文**

> 面向低内存边缘节点（如 987 MB 内存 ARM64 OpenWrt NAS / Python 3.10.7 与 macOS 工作站 / Python 3.9.6）的极简、零外部依赖 SRE 可观测性、跨节点 SLO 拓扑告警抑制与分级自愈控制平面。

## 架构设计

`sentinel-lite` 刻意收口在 **5 个核心模块**（`sentinel_core/`）加统一入口 CLI（`sentinel.py`），**纯 Python 标准库实现，零第三方依赖**。

```mermaid
flowchart LR
    A["边缘 Agent (零依赖, RingBuffer)"] -->|"POST /api/ingest"| CP["控制平面 (JSON API + /metrics)"]
    CP --> DB["SQLite WAL (7天 TTL)"]
    CP --> SLO["SLO 引擎 (Burn-Rate + 拓扑 DAG)"]
    SLO -->|"根因触发告警"| REM["Tier 0/1/2 自愈器 (熔断器 + 2/2 校验)"]
    SLO -->|"下游级联抑制"| AL["告警与事件存储"]
    REM -->|"已恢复 / 已升级"| RCA["双模 RCA (时间线 + 可选 LLM)"]
```

### 核心目录
- `sentinel_core/model.py` — 配置模型、OOM 安全的有界 `RingBuffer`、带 7 天 TTL 自动清理的 SQLite WAL 存储。
- `sentinel_core/engine.py` — 多窗口 SLO Burn-Rate 与迟滞判定、`always_on` vs `ephemeral_workstation` 节点存活策略、DAG 根因拓扑抑制、带熔断器的 Tier 0/1/2 自愈器、确定性 + 可选 LLM 双模 RCA。
- `sentinel_core/runtime.py` — 主机/HTTP/TCP/日志尾部采集器、`SentinelAgent`、无头 JSON API + Prometheus `/metrics` + 单文件状态页的 `ControlPlane`。
- `sentinel_core/chaos.py` — 4 个端到端自动化混沌压测场景，真实测量 MTTR、告警降噪率与 RSS 内存占用。
- `sentinel.py` — 统一命令行入口（`server` / `agent` / `demo` / `chaos` / `rca`）。

## 边缘克制与取舍（Edge Design Trade-offs）

刻意不重造操作系统原生或重型中间件的轮子，使运行期总 RSS 稳定控制在 **40 MB 以内**（实测 ARM64 OpenWrt NAS 仅 **24.98 MB**，macOS 仅 **27.09 MB**）：

| 关注点 | 主动裁剪的部分 | `sentinel-lite` 专注解决的问题 |
|---|---|---|
| **时序数据库** | 不自研 `metrics_1m` 聚合引擎或 TSDB | 轻量 SQLite WAL + 7 天 TTL 清理 + 暴露 `/metrics` 对接外部 Prometheus |
| **日志采集链** | 不把全量日志灌入数据库、不自研全文检索（FTS）引擎、不写 inode/offset 追踪器 | 只读 `LogWatch` 体积/错误告警 + 白名单有界 `/api/logs/tail`（仅读末尾 64 KB）+ 暗色日志查看器；日志轮转交给宿主机 `logrotate` |
| **进程保活** | 不做 PID/`pgrep` 进程守护 | 进程拉起交给 `launchd`/`procd`/`systemd`；专注捕获 **PID 存活但 HTTP 500/超时的语义假死** |
| **Web 前端** | 不引入 React/Node 构建链或重型图表引擎 | 内置零依赖单文件状态页（`GET /`），内置 SQLite 桶降采样 + 内联 SVG 趋势图，同时提供开箱即用的 Prometheus + Grafana 编排 |
| **工作站误报** | 笔记本休眠时不发误报噪声 | `ephemeral_workstation` 心跳超时后静默置为 `ephemeral_offline`；仅 `always_on` 节点触发告警与下游抑制 |

## 三层可观测性阶梯（Three-Tier Observability Ladder）

按留存周期与可视化需求选择最轻的一层即可；三层共用同一标准 `/metrics` 端点承载指标，并按同一阶梯配套日志方案（第一层内置只读日志尾部，第二层 VictoriaLogs + Fluent Bit，第三层 ELK/Loki）：

| 层级 | 指标 + 日志技术栈 | 运行期内存（RSS） | 适用场景 |
|---|---|---|---|
| **1. 内置零依赖** | **指标：** `sentinel-lite` SQLite 分桶降采样 + 单文件内联 SVG 趋势看板（`GET /`，1h/6h/24h）；**日志：** 白名单只读日志尾部 API（`/api/logs/tail`，仅读末尾 64 KB）+ 页内日志查看器 | 实测约 25 MB（ARM64 OpenWrt NAS 为 24.98 MB） | 1 GB 级边缘节点、断网内网、无需全量日志入库的现场快速定位 |
| **2. 轻量级（`deploy/docker-compose.vm.yml`）** | **指标：** VictoriaMetrics 单节点 + `vmui`（15s 抓取、7 天留存、30% 内存上限）；**日志：** VictoriaLogs（`v1.15.0`，7 天留存、30% 内存上限）+ Fluent Bit 边缘采集（`fluent-bit.conf`，SQLite inode/offset 状态库、10MB 背压保护） | 合计约 100 MB | 单节点 NAS/家庭实验室，需要 MetricsQL 与集中日志检索且运维极简 |
| **3. 企业级（根目录 `docker-compose.yml`，保持不变）** | **指标：** Prometheus + Grafana（预置面板）；**日志：** ELK 或 Loki 栈，支持长期全文日志检索 | 数百 MB 以上 | 多节点生产环境、长期存储、已有 Grafana/Alertmanager/ELK 体系 |

```bash
# 第二层轻量 VictoriaMetrics + VictoriaLogs + Fluent Bit 快速启动
docker compose -f deploy/docker-compose.vm.yml up -d
# Sentinel 看板: http://127.0.0.1:8799/
# vmui:          http://127.0.0.1:8428/vmui
# VictoriaLogs:  http://127.0.0.1:9428/
```

## 快速开始

仅需 **Python 3.9.6+** 或 **Python 3.10.7+**，**无需安装任何第三方包**。

```bash
# 1. 一键本地演练（拉起 mock_target + 控制平面 + Agent，注入 HTTP 500 并自动自愈）
python3 sentinel.py demo --port 8799 --duration 3

# 2. 运行 4 场景自动化混沌基准测试
python3 sentinel.py chaos --json

# 3. 启动控制平面（JSON API + 状态页 + Prometheus /metrics）
python3 sentinel.py server --config config.example.json

# 4. 启动边缘节点 Agent
python3 sentinel.py agent --config config.example.json --node-id edge-node-01

# 5. 为指定服务生成 Markdown RCA 复盘报告
python3 sentinel.py rca --config config.example.json --service api-gateway --no-llm
```

## HTTP API 与 Prometheus `/metrics`

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 零依赖单文件实时 SRE 状态看板，含 1h/6h/24h 内联 SVG 趋势图与只读日志尾部查看器（轮询 `/api/status`、`/api/metrics/series`、`/api/logs/tail`） |
| `GET /health` | 控制平面存活探针（JSON） |
| `GET /api/status` | 节点列表、最新 SLO 评估、熔断器状态与近期自愈记录 |
| `GET /api/alerts?active=1` | 当前触发中的告警（去掉 `active=1` 返回全部历史告警） |
| `GET /api/incidents` | 进行中/已恢复的事件列表，含实测 MTTR 与 RCA Markdown |
| `GET /api/metrics/series?window=1h\|6h\|24h` | SQLite 分桶降采样的趋势序列（主机内存/负载、探针延迟、服务可用率；非法窗口回退 `1h`） |
| `GET /api/logs/tail?watch_id=<id>&q=<text>&level=<ALL\|ERROR\|WARN\|INFO>&limit=<1..500>` | 白名单只读日志尾部（仅读末尾 64 KB，绝不返回服务器文件路径；未知 `watch_id` 返回 `404 {"error":"unknown watch_id"}`；本地文件缺失时回退返回最新日志指标摘要） |
| `GET /metrics` | Prometheus 文本指标暴露（`0.0.4`） |
| `POST /api/ingest` | Agent 遥测数据上报入口 |
| `POST /api/rca/generate` | 按需生成 RCA Markdown 报告（`{"service_id": "..."}`） |
| `POST /api/breaker/reset` | 手动重置处于 `OPEN` 状态的熔断器（`{"service_id": "..."}`） |

`/metrics` 输出示例：
```text
# HELP sentinel_probe_up Service semantic probe availability (1=up, 0=down)
# TYPE sentinel_probe_up gauge
sentinel_probe_up{node_id="edge-nas",service_id="payment-api"} 1.0
# HELP sentinel_alerts_firing Currently firing alerts
# TYPE sentinel_alerts_firing gauge
sentinel_alerts_firing 0
# HELP sentinel_alerts_suppressed Alerts suppressed by topology dependency
# TYPE sentinel_alerts_suppressed gauge
sentinel_alerts_suppressed 0
# HELP sentinel_circuit_breaker_open Circuit breaker state (1=OPEN, 0=CLOSED)
# TYPE sentinel_circuit_breaker_open gauge
sentinel_circuit_breaker_open{service_id="payment-api"} 0
```

## 双模 RCA（根因分析）

1. **确定性离线模式（默认）**：自动汇聚故障时间窗、实测 MTTR、被抑制的下游影响面、探测可用率/延迟、宿主机内存、近期错误日志尾部、自愈执行时间线以及最近的 `git log` 变更记录。
2. **可选 LLM 增强模式**：配置 `llm_api_base` + `llm_model` 并设置环境变量 `SENTINEL_LLM_API_KEY`（兼容 OpenAI `/chat/completions` 接口），自动追加根因假设与改进建议；任何网络/接口异常均平滑降级回确定性报告。

## 云原生与边缘部署

### 1. Docker Compose（控制平面 + Agent + Prometheus + Grafana）
```bash
docker compose up --build
# 状态看板:   http://127.0.0.1:8799/
# Prometheus: http://127.0.0.1:9090/
# Grafana:    http://127.0.0.1:3000/ （已开启匿名只读预览，并预置 Sentinel-Lite 面板）
```

### 2. 边缘常驻守护（OpenWrt `procd` / Linux `systemd`）
- **OpenWrt NAS**：参见 [`deploy/openwrt/sentinel-lite.init`](deploy/openwrt/sentinel-lite.init)（`procd` 异常拉起 + 开机自启）。
- **Linux (`systemd`)**：参见 [`deploy/systemd/sentinel-lite.service`](deploy/systemd/sentinel-lite.service)（内置 `MemoryMax=80M` 内存硬限制）。
- **Webhook 通知**：`webhook_url` 自动识别 **飞书 / Lark**（`open.feishu.cn` / `open.larksuite.com`）与通用 Slack 风格 `{"text": ...}` 载荷格式。
- **值班手册（Runbook）**：参见 [`docs/RUNBOOK.md`](docs/RUNBOOK.md)，包含熔断器复位、级联故障排查、日志巡检与 SQLite 备份 SOP。
- **架构设计复盘与 FAQ**：参见 [`docs/ARCHITECTURE_FAQ.md`](docs/ARCHITECTURE_FAQ.md)，详解边缘架构减法、DAG 拓扑降噪、护栏式自愈与并发韧性验证。
- **领域术语表与架构决策记录（ADR）**：参见 [`GLOSSARY.md`](GLOSSARY.md) 与 [`docs/adr/`](docs/adr/)，明确规范术语（如 `Remediation Level`（自愈等级，配置字段 `tier`）与 `Observability Profile`（可观测性配置档）、`Node Status` 等）及关键架构取舍。

## 实测混沌基准结果

已在 **macOS 工作站**（Python 3.9.6 & 3.10.19）与 **真实 ARM64 OpenWrt NAS**（RK3328 aarch64，musl 1.2.5，Python 3.10.7，987 MB RAM）双环境完成验证：`python3 -m unittest discover -s tests -t . -v`（**30/30 全部通过**，覆盖 SQLite WAL 并发、断连重连、畸形 HTTP、SQLite 时序降采样、SVG 趋势看板、只读日志尾部过滤/白名单/有界读取/前端校验与飞书 Webhook 韧性测试；GitHub Actions CI 跑 Python 3.9 / 3.10 / 3.12 矩阵）及 `python3 sentinel.py chaos --json`：

| 基准测试场景 | macOS 实测结果 | ARM64 OpenWrt NAS (987 MB RAM) 实测结果 | 状态 |
|---|---|---|---|
| **控制平面常驻内存（RSS）** | **27.09 MB**（预算 `< 40 MB`） | **24.98 MB**（预算 `< 40 MB`，约占总内存 2.5%） | PASS |
| **1. HTTP 500 语义假死 -> Tier 1 自愈** | 墙钟 MTTR **1.409s**（事件 MTTR **0.78s**），2/2 探针验证通过，RCA 已生成 | 墙钟 MTTR **2.887s**（事件 MTTR **2.16s**），2/2 探针验证通过，RCA 已生成 | PASS |
| **2. 跨节点上游故障级联（5 个服务）** | **1** 条根因告警触发，**4** 条下游抑制（**降噪率 80.0%**），工作站静默 | **1** 条根因告警触发，**4** 条下游抑制（**降噪率 80.0%**），工作站静默 | PASS |
| **3. 日志膨胀（0.568 MB > 0.5 MB）+ 尾部 `ERROR`** | Tier 0 只读告警触发；原始日志文件 **零修改** | Tier 0 只读告警触发；原始日志文件 **零修改** | PASS |
| **4. 连续自愈失败 -> 重启风暴防护** | 连续失败 **3** 次后熔断器跳至 **OPEN**；拦截后续 **3** 轮重试 | 连续失败 **3** 次后熔断器跳至 **OPEN**；拦截后续 **3** 轮重试 | PASS |

## 安全与只读边界

- `configs/local_example.json` 是脱敏配置模板，演示 **Tier 2 只读建议型监控**（如只读探测本地 Web 服务与日志巡检）。
- 部署前请复制为 `configs/local.json`（已加入 `.gitignore`）后再填入真实内网 IP 或路径。严禁将密钥、真实内网地址提交到仓库，也不得写入外部业务数据库。
- `/api/logs/tail` 仅允许访问 `config.log_watches` 白名单中的 `watch_id`，以二进制模式最多读取末尾 64 KB，`limit` 限制在 `1..500`，且响应中绝不暴露配置文件路径。

## 开源协议

[MIT](LICENSE)
