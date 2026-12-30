# TrendRadar 金融早晚报（GitHub Actions + Cloudflare Workers）

本仓库基于 `TrendRadar-Google-Cloud` 迁移包适配 GitHub Actions 运行，通过 `app-sha256.json` 对 `app/`（91 个核心文件）进行完整性校验，维持每天北京时间 **08:00**（早报）与 **20:00**（晚报）业务规则及双路 Bark 并发推送。

## 程序流程图

> 维护约定：凡是修改触发方式、工作流、槽位锁、采集/去重/AI 分析流程、Bark 投递或 `state` 分支持久化逻辑，须同步更新下方 Mermaid 流程图（见 `AGENTS.md`）。

```mermaid
flowchart TD
    subgraph S1["阶段 1 · 定时触发与保活"]
        cf["Cloudflare Workers Cron (错峰北京 08:02 / 20:02 -> POST dispatches)"]
        manual["手动 workflow_dispatch (status / verify / scheduled / run-now / arm / disarm)"]
        keepalive["keepalive.yml (每月 1/15 日更新 .github/keepalive.txt, 零 Secrets)"]
    end

    subgraph S2["阶段 2 · GitHub Actions Runner 初始化与权限隔离"]
        setup["trendradar.yml: 串行排队 + 30m 超时 + Python 3.12 + 100 哈希依赖 + 91 文件清单验真"]
        statemgmt["无密钥状态管理 (status / arm / disarm, 不注入 TR_* Secrets)"]
    end

    subgraph S3["阶段 3 · 槽位解析与 Git CAS 原子锁 (gha_runner.py)"]
        slot["resolve_slot: 08:00-11:59->08 / 20:00-23:59->20 (run-now 用独立 manual 槽)"]
        skip["安全跳过退出 exit 0 (0 次 AI 调用, 0 条 Bark 推送)"]
        sync["同步 state 分支 + 校验 active=true + git push 抢占 slots/YYYY-MM-DD/HH.json"]
        verify["verify: FRED PAYEMS + 采集 + AI 1 条 + 双路测试推送 -> checks/latest.json"]
    end

    subgraph S4["阶段 4 · 金融采集、去重与 DeepSeek 分析 (app/markets.py)"]
        collect["collect: 7 线程并发抓取 (FRED->BLS->批量 + 10 财经源 + 35 全球直连 -> 11 类)"]
        dedup["本地写入 SQLite/HTML/TXT + 24h SHA-256 标题去重 + FRED 变更检测 (0 新增则停发)"]
        ai["DeepSeek deepseek-flash 三段式: 11 类归类 -> 逐条点评 -> 45/30/20/5 配额综合分析"]
        err["异常兜底: 向双路 Bark 发脱敏告警「金融简报 · 任务异常」 (exit 1)"]
    end

    subgraph S5["阶段 5 · 推送前快照、双路 Bark 投递与持久化 (state 分支)"]
        presend["packetize (<=2850B 分包) + before_send 先推送完整报告快照至 state 分支"]
        bark["deliver_bark: TR_BARK1 & TR_BARK2 并发倒序推送 (补充->重点->综合->信源, 单包重试 3 次)"]
        settle["投递结算: 双路全成 exit 0 / 单路全成 exit 3 (均更新缓存) / 双路未全成 exit 3 (不推缓存)"]
        partial["部分或全失败保护: 保留槽位锁不整批重推, 逐包回执落 archive/ai-bark/*.json"]
        flush["finally -> store.flush: 冲突合并 state.json (保中途 disarm) + 写归档与结果 + 30天清理 -> push state"]
    end

    cf -->|"mode=scheduled"| setup
    manual -->|"inputs.mode"| setup
    setup -->|"status / arm / disarm"| statemgmt
    setup -->|"verify"| verify
    setup -->|"scheduled / run-now"| slot

    slot -->|"超出窗口"| skip
    slot --> sync
    sync -->|"未激活 / 抢锁冲突"| skip
    sync -->|"抢锁成功"| collect

    collect --> dedup
    dedup -->|"有新增金融事件"| ai
    ai -->|"流程异常"| err
    ai --> presend

    presend --> bark
    bark --> settle
    settle -->|"exit 3"| partial
    settle -->|"exit 0"| flush
    partial --> flush
    err --> flush
```

## 运行机制

- **定时调度**：`.github/workflows/trendradar.yml` 仅保留 `workflow_dispatch` 触发，由外部 **Cloudflare Workers Cron** 在每天 UTC `00:02`（北京时间 `08:02`）与 `12:02`（北京时间 `20:02`）错峰调用 `mode=scheduled`（避开整点 UTC 队列拥堵，仍映射至规范槽位 `YYYY-MM-DD/08` 与 `YYYY-MM-DD/20`），已移除延迟严重的 GitHub 原生 `on: schedule`。
- **内容权重配额**：证券 `45%`（美股 12 / 美债 8 / 大陆股票 9 / 大陆债券 6 / 全球股票 6 / 全球债券 4）、宏观 `30%`（美国 12 / 大陆 12 / 其他 6）、行业热点 `20%`、其他金融 `5%`。
- **延迟容忍窗口（可配置）**：通过仓库变量 `TR_SLOT_WINDOW_MINUTES` 配置，代码默认 `60` 分钟，线上推荐设为 `239` 分钟（允许延迟至 `11:59` / `23:59`），合法范围为 `1`～`239` 分钟。
- **持久化与原子防重**：状态、槽位锁和滚动归档保存在独立 orphan 分支 `state` 上（与代码分支 `main` 完全隔离）：
  - `runtime/state.json`：`active` 总开关、24h 新闻去重 `finance-sent.cache`、FRED 去重 `fred-sent.cache`
  - `slots/YYYY-MM-DD/08.json` & `slots/YYYY-MM-DD/20.json`：执行前先 `git push` 抢占，利用非快进冲突防止重复或并发重复推送
  - `archive/`、`results/`、`checks/latest.json`：自动按 `TR_ARCHIVE_KEEP_DAYS`（默认 `30` 天）清理过期归档（永不删除 `runtime/state.json` 和 `checks/latest.json`）
- **防 60 天不活跃休眠**：`.github/workflows/keepalive.yml` 在每月 1 日与 15 日 UTC `02:00`（北京时间 `10:00`）运行；若 `main` 分支距上次提交满 25 天，自动以 `github-actions[bot]` 更新 `.github/keepalive.txt`（零业务 Secrets，仅在 `trendradar.yml` 被系统标记为 `disabled_inactivity` 时自动重新启用）。

## 所需 GitHub Repository Secrets

在仓库 `Settings → Secrets and variables → Actions → Repository secrets` 中手动配置以下 4 项（切勿提交到任何文件）：

| Secret 名称 | 说明 |
| --- | --- |
| `TR_DEEPSEEK` | DeepSeek API Key（`deepseek/deepseek-flash`） |
| `TR_FRED` | FRED 官方 API Key（32 位小写字母数字） |
| `TR_BARK1` | 第一台设备的完整 Bark HTTPS URL（如 `https://api.day.app/<设备Key>`） |
| `TR_BARK2` | 第二台设备的完整 Bark HTTPS URL（需与主设备不同） |

## 可选 GitHub Repository Variables

| Variable 名称 | 默认值 | 说明 |
| --- | --- | --- |
| `TR_SLOT_WINDOW_MINUTES` | `60` | 定时触发延迟容忍窗口（分钟，范围 `1`～`239`；当前线上配置为 `239`） |
| `TR_ARCHIVE_KEEP_DAYS` | `30` | `state` 分支历史归档、结果与锁文件保留天数 |

## 常用手动运维操作（`workflow_dispatch`）

在 Actions 页面的 **TrendRadar Finance Brief** 点击 **Run workflow** 选择 `mode`：
- `status`（默认）：只读查看当前 `active` 状态、去重计数、验证回执与最近结果（不注入 Secrets、不发推送）。
- `verify`：抽样验证 FRED、全量信源、DeepSeek 单条点评与双路 Bark 连通性（不发整版早晚报）。
- `run-now`：在非窗口时段立即发一版完整简报（使用独立槽位 `YYYY-MM-DD/manual-HHMMSS`，不占用 `08`/`20` 槽位锁，同时更新 24h 去重缓存）。
- `arm` / `disarm`：启用或紧急暂停自动任务（将 `state` 分支 `runtime/state.json` 中的 `active` 置为 `true` / `false`）。

## 本地离线测试

```bash
python -B gha_runner.py check-manifest
python -B test_gha_runner.py
```
