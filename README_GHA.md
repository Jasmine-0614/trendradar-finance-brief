# TrendRadar 金融早晚报（GitHub Actions 私有仓库版）

本仓库基于 `TrendRadar-Google-Cloud` 迁移包适配 GitHub Actions 定时运行，保持 `app/`（91 个受 `app-sha256.json` 校验的文件）零改动，维持每天北京时间 **08:00**（早报）与 **20:00**（晚报）业务规则及双路 Bark 并发推送。

## 运行机制

- **定时调度**：`.github/workflows/trendradar.yml` 注册主备双 UTC cron（避开整点 `:00` 全球队列高峰，并由原子槽位锁保证每班最多推送一次）：
  - 早报：`3 0 * * *`（北京时间 08:03）+ 备用 `37 0 * * *`（北京时间 08:37）→ 规范槽位 `YYYY-MM-DD/08`
  - 晚报：`3 12 * * *`（北京时间 20:03）+ 备用 `37 12 * * *`（北京时间 20:37）→ 规范槽位 `YYYY-MM-DD/20`
- **延迟容忍窗口（可配置）**：通过仓库变量 `TR_SLOT_WINDOW_MINUTES` 配置，默认 **`60`** 分钟（与原 `app/runner.py` 的 `08:00–08:59` / `20:00–20:59` 完全一致），合法范围为 `1`～`239` 分钟。
- **持久化与原子防重**：状态、槽位锁和滚动归档保存在同一**私有仓库**的独立 orphan 分支 `state` 上：
  - `runtime/state.json`：`active` 总开关、24h 新闻去重 `finance-sent.cache`、FRED 去重 `fred-sent.cache`
  - `slots/YYYY-MM-DD/08.json` & `slots/YYYY-MM-DD/20.json`：执行前先 `git push` 抢占，利用非快进冲突防止重复或并发重复推送
  - `archive/`、`results/`、`checks/latest.json`：自动按 `TR_ARCHIVE_KEEP_DAYS`（默认 `30` 天）清理过期归档

## 所需 GitHub Repository Secrets

在私有仓库 `Settings → Secrets and variables → Actions → Repository secrets` 中手动配置以下 4 项（不要提交到任何文件）：

| Secret 名称 | 说明 |
| --- | --- |
| `TR_DEEPSEEK` | DeepSeek API Key（`deepseek/deepseek-flash`） |
| `TR_FRED` | FRED 官方 API Key（32 位小写字母数字） |
| `TR_BARK1` | 第一台设备的完整 Bark HTTPS URL |
| `TR_BARK2` | 第二台设备的完整 Bark HTTPS URL（需与主设备不同） |

## 可选 GitHub Repository Variables

| Variable 名称 | 默认值 | 说明 |
| --- | --- | --- |
| `TR_SLOT_WINDOW_MINUTES` | `60` | 定时触发延迟容忍窗口（分钟，范围 `1`～`239`；如遇整点排队超时可按需调为 `120`） |
| `TR_ARCHIVE_KEEP_DAYS` | `30` | `state` 分支历史归档、结果与锁文件保留天数 |

## 上线与交接顺序

1. 新建 **Private** 仓库，推送 `main` 分支（包含 `app/`、`app-sha256.json`、`gha_runner.py`、`test_gha_runner.py`、`.github/workflows/trendradar.yml`、`.gitignore`、`README_GHA.md`）。
2. 在仓库 `Settings → Actions → General → Workflow permissions` 确认允许 `GITHUB_TOKEN` 读写内容（`Read and write permissions` 或尊重 workflow 级 `contents: write`），且 `state` 分支不设 PR 保护。
3. 手动配置上述 4 个 Repository Secrets。
4. 在 Actions 页面使用 `workflow_dispatch` 选择 `mode: verify` 实测 GitHub Actions 出网可达性、FRED、DeepSeek 及双路 Bark，并在两台手机核对收到测试推送。
5. 避开北京时间 `07:45–09:05` 与 `19:45–21:05`：
   - 停用 Mac 原两项 LaunchAgent（避免双边重复推送）；
   - 将 Mac 最新 `finance-sent.cache` 与 `fred-sent.cache` 导入 `state` 分支（或直接运行 `workflow_dispatch` 选择 `mode: arm` 从空缓存启用）；
   - 通过 `mode: status` 确认 `active: true`，观察首个自动班次。
6. 如需紧急停用：运行 `workflow_dispatch` 选择 `mode: disarm`（将 `state.json` 中 `active` 置为 `false`）。
7. 如需在非窗口时段手动立即发一版完整简报：运行 `workflow_dispatch` 选择 `mode: run-now`（使用独立槽位 `YYYY-MM-DD/manual-HHMMSS`，不占用 `08`/`20` 槽位锁，同时更新 24h 去重缓存，避免下一班次重复推送）。
8. **防 60 天不活跃自动暂停**：`.github/workflows/keepalive.yml` 在每月 1 日与 15 日 UTC `02:00`（北京时间 `10:00`）运行；若 `main` 分支距上次提交满 25 天，自动以 `github-actions[bot]` 更新 `.github/keepalive.txt` 保持仓库活跃（不接触任何业务 Secrets，且仅当主工作流为 `disabled_inactivity` 时自动重新启用）。

## 本地离线测试

```bash
python -B test_gha_runner.py
```
