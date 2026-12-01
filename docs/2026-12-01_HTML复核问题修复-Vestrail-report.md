# HTML 复核问题修复验收

本轮修复上次复核确认的四个运行问题与锁内数据库访问缺口。对象为 `D:\Code\Vestrail-latest`，依据为 `C:\Users\Ken\Desktop\vestrail.html`。修改在本地源码中完成，未部署、未修改现有运行库。

## 使用前提

`VESTRAIL_CONFIG_MASTER_KEY` 现在是保存非空敏感配置的必要条件，覆盖 LLM API Key、MCP 环境配置、通知渠道配置和操作员求助。格式为 Base64 编码的 32 字节密钥。空字符串与空 JSON 容器仍可用于初始配置；没有密钥时不再写入明文。已经存在保护配置的数据库必须带原密钥启动；旧明文配置只在提供密钥后执行事务迁移，失败保留原始数据。

已有部署沿用原密钥。测试工作流与独立 PostgreSQL runner 使用公开测试密钥，该密钥仅用于一次性测试库，不用于部署。

## 修复内容

| 问题 | 修复行为 | 验证 |
| --- | --- | --- |
| 任务级求助在 HTTP resolve 成功之后才暂停 | 创建、暂停交接、解除及配置导入按任务串行执行；等待期间不占用状态互斥锁。删除屏障同时登记在途操作 | 真实 PostgreSQL 锁阻塞 activity INSERT，再并发调用真实 resolve handler；最终 resolved、无 open 阻塞项、任务未暂停且暂停原因清空 |
| 界面最近 200 条限制误用于运行配置 | 新增仅宿主使用的 ResolvedOperatorConfigs，读取已解决且存在密文的记录；界面列表仍保留 200 条限制 | 200 条无关历史后代理仍生效；按处理时间排序及任务隔离测试 |
| 每次凭据更新生成新角色、挤满 128 条 Vault | 同一主机使用稳定操作员角色，只导入最新会话；首次导入清理该任务和主机的旧操作员角色，保留手工角色与其他主机 | 129 次更新不再阻断上下文；已满旧 Vault 升级后连续更新至 260 次，手工角色及第二主机会话保留 |
| 无主密钥时静默明文落库 | 统一文本/JSON 加密入口拒绝非空明文回退；迁移也执行同一规则 | LLM、MCP、通知缺密钥写入被拒且不留下记录；现有密文/AAD/归档测试保留 |
| activityMu 与上层生命周期锁跨数据库调用 | 用独立 I/O 执行顺序协调活动、留言、任务准入/状态提交、公司关联及巡检持久化；状态快照的互斥锁仅保护内存更新。任务删除仍等待在途操作 | 32 路并发活动广播 ID 严格递增；取消等待不丢执行权；原有删除屏障、任务准入、状态并发测试继续运行 |

这里的串行执行是有意保留的业务顺序，不表示同一任务的数据库写入改为无序并发。既有手工凭据角色与不同主机的有效角色仍受 128 个活动角色的容量约束，更新同一主机不会继续消耗名额。

## 验证记录

新增回归测试：`server/operator_regression_test.go`、`server/activity_sequence_test.go`、`agent/operator_vault_test.go`、`db/operator_regression_test.go`。复现均使用本地假配置、真实临时 PostgreSQL；未调用外部模型或发送真实 IM/邮件。

本轮先在修复前源码副本运行同一组四个反例，再在修改后运行定向回归。命令、原始输出、退出码和回滚对照统一保存在 `D:\Code\outputs\vestrail-complete-20261201\VERIFICATION.txt` 以及 `fix-followup/` 目录。最终全量与打包结果以该记录为准。

最终 `go test -race -count=1 -p 1 ./...` 退出 0：23 个有测试包通过，另 2 个包没有测试文件，无 race 报警。`go vet ./...` 与 `git diff --check` 均退出 0。通知汇总测试在第二次全仓回归中也通过；首次条数异常的具体来源尚未定位，不能据重跑通过宣称它从未发生。

全仓通过后进一步收紧 Vault 清理条件：只有自动生成的操作员角色才被替换，手工角色即使 source 引用相同请求也保留；对最后这处变动定向重跑 agent 包与操作员相关回归。基线/修改/回滚行为对照已实跑：四个新增反例为退出 1 → 0 → 1；回滚核对 1222 个上一版文件及 1203 个最初基线文件哈希，原始心跳下限恢复为 600 秒。

第一轮定向回归暴露旧测试在初始化前清空主密钥，导致启动校验先失败；已调整为先初始化再测试无密钥写入。第一轮全仓回归发现跨包测试密钥环境不一致，并出现一次通知汇总条数断言失败。测试密钥已在 CI/runner 层统一；通知汇总独立复测三次通过，其首次失败保留，未据此改动通知投递业务逻辑。

前端本轮未改变，TypeScript、静态构建及模拟 API 浏览器验证沿用上一轮结果。真实模型服务、系统桌面通知、声音和真实 IM/邮件收件仍未验证。HTML 没有附完整的 68 项独立清单，因此不声称完成虚构的 68/68 逐项验收。

## 交付与回滚

四个角色路径继续使用：

- `D:\Code\outputs\vestrail-complete-20261201\MODIFIED_FILE.zip`
- `D:\Code\outputs\vestrail-complete-20261201\DIFF_FILE.patch`
- `D:\Code\outputs\vestrail-complete-20261201\VERIFICATION.txt`
- `D:\Code\outputs\vestrail-complete-20261201\ROLLBACK.sh`

上一轮交付保存在 `fix-followup/prior-delivery/`。补丁仍从最初基线重建完整修改版。回滚脚本先核对完整修改版哈希，拒绝覆盖未记录的后续修改；仅用于源码副本，不回滚业务数据库。

```powershell
# 解压最新交付到新目录后，回到本轮修复前版本：
Expand-Archive -LiteralPath 'D:\Code\outputs\vestrail-complete-20261201\MODIFIED_FILE.zip' -DestinationPath 'D:\Code\outputs\vestrail-complete-20261201\review-copy'
& 'C:\Program Files\Git\bin\bash.exe' 'D:/Code/outputs/vestrail-complete-20261201/ROLLBACK.sh' 'D:/Code/outputs/vestrail-complete-20261201/review-copy' --previous
```

在另一个新解压副本上省略 `--previous`，则恢复最初的 1203 个源码文件。运行环境需要 Python 3、Git Bash，以及交付目录内的 baseline.zip、manifest.json 和 prior-delivery 源码包。所有回滚都保留完整性校验，工作目录不会被验收流程回滚。
