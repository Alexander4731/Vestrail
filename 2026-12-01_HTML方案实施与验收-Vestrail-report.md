# HTML 方案实施与验收

后续复核与修复记录见 [HTML 复核问题修复验收](docs/2026-12-01_HTML复核问题修复-Vestrail-report.md)。本报告下文保留首轮实施记录；后续报告覆盖任务级求助竞态、配置历史截断、凭据容量、无主密钥明文回退及锁内数据库访问的修复结果。

已在 `D:\Code\Vestrail-latest` 落实桌面 `vestrail.html` 列出的三项能力，并复用已存在的安全修复。原始 tracked 源码保存在交付目录 `baseline.zip`，用户原有八份未跟踪报告保持原样。

## 使用前提

- 保存求助卡片、LLM、MCP 或通知中的敏感配置需要加密主密钥。程序正常启动时优先使用 `VESTRAIL_CONFIG_MASTER_KEY`（Base64 编码的 32 字节密钥）；未显式配置时生成并复用数据目录中的 `.private/config-master.key`。底层数据库接口无密钥时仍拒绝写入敏感配置。已有加密部署继续使用原密钥，备份须同时保留数据库和密钥。
- 数据库迁移在正常打开数据库时执行，包括求助、意图绑定、加密配置表，以及任务暂停原因。没有连接或修改现有运行库；测试使用独立临时 PostgreSQL。
- Planner 默认无 Bash/WebFetch/LS/Glob/Grep，只能使用协调工具和当前任务目录内的 Read。HTML 要求的 `VESTRAIL_PLANNER_ALLOW_DIRECT_PROBE=1` 显式开启 Bash/WebFetch 调试回退；正常运行保持未设置。
- 20 秒是内存巡检间隔，90 秒是同意图异常唤醒冷却。Planner 调用排队及模型响应耗时会影响实际处理时间。默认心跳 180 秒、下限 60 秒；已有显式配置保留。

## 已实施功能

| HTML 要求 | 最终实现 | 验证 |
| --- | --- | --- |
| 主对话、独立对话实时插话 | `activeTurn` 统一队列，上限 16；PreToolUse/Stop 注入；收尾阶段的输入由下一回合接力；不同分段拒绝串入；显式停止仍独立取消 | 真 ChatAgent + 模拟 Provider、16 条并发投递、结束接力、跨分段、停止测试 |
| 附件与落库 | 复用上传验证及附件路径；activity 标注 `detail.interjection`；ready 屏障确保完成持久化后才注入 | 独立会话持久化标记及 Worker 落盘等待测试；既有上传测试全量通过 |
| Worker 直接引导 | 新增 `POST /api/tasks/{id}/intents/{iid}/steer`；队列与 closing/settling 共用 workMu；落盘等待不持锁 | Stop 与 closing 测试、持久化等待测试、浏览器模拟接口 |
| 主动巡检 | `HealthSnapshot` 包含工具预算、写入、证据批次、停滞、连错、最近错误；20 秒纯 Go ticker；90 秒冷却；patrol_alert 绕过饱和冷却；注入每个 Worker 摘要 | 阈值/冷却/写入恢复测试、冷启动实际 add_intent 派单测试 |
| Planner 预算 | 默认 PlannerMaxTurns=8；开局拆 1–3 个并行意图的提示；移除默认直接探测能力 | 实际模型请求工具列表断言，并成功创建 open 意图 |
| 主动求助 | Planner/Worker `ask_operator`，不消耗探测工具预算；同主机连续三次网络故障或无凭据 401/登录跳转自动触发 | 实际 Worker 执行 ask_operator、网络异常、401 三种场景 |
| 分级挂起与恢复 | blocking_intent 只暂停关联意图，绑定表承接同一去重请求的多个 Worker；多阻塞原因全部解除才重开；blocking_task 暂停任务；advisory 不暂停 | 五并发去重、兄弟 Worker 保持运行、多个阻塞原因、HTTP resolve 后 open |
| 重启连续性 | 任务 pause_reason 持久化并在重新加载恢复；人工暂停会清除自动求助原因，避免误自动恢复 | 重新读取与人工暂停覆盖测试；归档恢复同时保留该字段 |
| 配置与凭据 | AES-256-GCM 加密所有提交值，resolution 仅存 vault_ref；账号密码转主机绑定 Basic、Token/Cookie 转认证头；代理供后续 Worker 执行上下文使用 | DB 密文、AAD/任务隔离、缺密钥拒保存测试；前端 Cookie 密码输入框 |
| 通知 | 新增 operator_input_required，复用浏览器、钉钉、飞书、企微、Telegram、邮件已有渠道；求助绕过漏洞过滤及 digest 等待窗，仍受任务过滤、限流、租约、重试约束 | 浏览器事件与过滤测试；汇总窗口绕过、租约防重测试；未向真实外部渠道发送消息 |
| 归档恢复 | 三张求助相关表的快照、删除、回插及请求序列推进；恢复时禁用历史触发器 | 真实 PostgreSQL 归档/压缩/恢复及不重放通知测试 |
| 前端 | 运行中输入保持可用；独立发送和停止按钮；任务页求助卡片、处理后刷新；新建任务默认 3 分钟/最小 1 分钟 | TypeScript、静态导出；1440px/390px 浏览器检查 |

## 已有安全底座核对

下列要求在起始版本已落地，本轮保留并随全仓回归验证：

| 分组 | 源码证据 |
| --- | --- |
| 更新验签、降级、锁与下载上限 | selfupdate/signature.go、stage.go、install_lock.go；签名/安装锁相关测试 |
| 模板及解释器参数、Windows 端口、外链协议 | server/customtool.go、agent/runscript.go、packaging/windows、前端 safeExternalUrl；html_hardening 与 planner_hardening 测试 |
| 旧凭据目标约束及通知 SSRF | server/credential_targets.go、server/server_mgmt.go、server/sync_scopesentry.go、notify/http.go |
| 根目录及符号链接约束、执行拦截 | internal/rootio、guard/script_inspect.go、agent/delivery.go、intercept、traffic/risk_gate.go |
| 归档触发器/序列、物理咨询锁、执行恢复 | db/task_archives_restore.go、trigger_queue.sql、runtime_lock.go、execution_recovery.go |
| Worker slot 与热预算、上传、判空、通知初始化 | server/engine_workers.go、engine_budget.go、scheduler.go、chatupload.go、auth.go、server.go |
| 配置加密、日志脱敏、DSL 与前端状态 | db/config_secrets.go、config/config.go、db/exploration.go、db/asset_dsl.go、use-side-questions.ts |

HTML 宣称 68 项问题，但没有给出 68 条独立问题清单。本报告覆盖其中可见的分组及明确列出的行为，不能把这一数字当作逐项 68/68 验收证据。

## 验证结果与边界

- 在隔离 PostgreSQL 下运行 `go test -race -count=1 -p 1 ./...`：23 个有测试包通过，2 个包没有测试文件，未出现 race 报警。
- `go vet ./...`、`npm run typecheck`、`npm run build:static`、正常 Git 换行配置下的 `git diff --check` 均通过。
- 新功能测试覆盖真实数据库和实际 Agent/Hook 执行链；Provider 使用确定性本地替身，没有调用外部模型或探测真实目标。
- 浏览器求助卡片在 1440×1050、390×844 检查；窄屏卡片 scrollWidth=clientWidth=343；Cookie 类型为 password；提交处理后卡片移除。主 Agent、Worker、独立会话的运行中输入和请求路径采用本地模拟接口验证。
- 浏览器模拟环境最初缺少 SSE MIME 和 Next 静态预取路径，出现模拟服务错误；后续补足 SSE 模拟。部分指针点击受自动化浏览器环境影响，改用 DOM click 验证真实组件事件处理；桌面系统弹窗、提示音播放和真实 IM/邮件收件未实测。
- 初次基线测试因测试 runner 未设置 VESTRAIL_TEST_PG_DSN 失败，修正 runner 后五个必跑包基线均通过。期间的新测试暴露 NULL resolution 扫描及测试密钥隔离问题，已修复并重跑通过；失败日志保留。
- 同一心跳验收输入：BASELINE 失败（旧版下限 600 秒），MODIFIED 通过（默认 180/下限 60），ROLLBACK 恢复旧版行为；具体退出码与原始输出见 VERIFICATION.txt。回滚针对源文件，不能倒退业务数据库或替换运行中的程序。

## 交付文件

目录：`D:\Code\outputs\vestrail-complete-20261201`。

- `MODIFIED_FILE.zip`：完整修改后源码快照（tracked 源码与本次新增文件，不含依赖缓存、已有私有运行目录或旧未跟踪报告）。
- `DIFF_FILE.patch`：由基线重建本次源码改动；已在保留原生换行的基线副本用 `git -c core.autocrlf=false apply` 重建，1222 个文件哈希全部一致。
- `VERIFICATION.txt`：命令、输入、stdout/stderr、退出码、原始/修改/回滚哈希及状态变化。
- `ROLLBACK.sh`：接受目标源码副本路径，先验证基线包及目标当前哈希，再恢复原始字节；拒绝覆盖与本次记录不符的后续修改。依赖 sibling baseline.zip、manifest.json 和 Python 3。

Windows Git Bash 回滚副本命令（先解压到一个新目录）：

```powershell
Expand-Archive -LiteralPath 'D:\Code\outputs\vestrail-complete-20261201\MODIFIED_FILE.zip' -DestinationPath 'D:\Code\outputs\vestrail-complete-20261201\rollback-review'
& 'C:\Program Files\Git\bin\bash.exe' 'D:/Code/outputs/vestrail-complete-20261201/ROLLBACK.sh' 'D:/Code/outputs/vestrail-complete-20261201/rollback-review'
```

测试、截图和字节校验均保留在同一交付目录。未提交 Git、未发布部署、未对真实外部通知渠道发信。
