# 离线查看交付摘要

这个独立脚本只读取已导出的 `finding-summary/v1` JSON，在终端按列显示文件中的声明。不启动 Vestrail，不接数据库、模型、插件或远程服务，不接受原件 ZIP、完整报告或其他格式。输出不是独立证据核验：不证明文件来源、选取范围、漏洞事实或当前状态。没有批准的摘要文件时，不用原始资料代替。

## 运行

使用可信位置中的 Python 3 和此脚本，在隔离环境中选择一份内容不再变化的本地文件。以下命令以仓库根目录中的 `summary.json` 为示例；把固定路径换成实际的可信本地路径。通过系统重定向预先打开普通文件，脚本不接受路径参数，也拒绝终端、管道和设备作为输入。不要通过 `Get-Content |`、网络共享、远程挂载或未核实的链接提供输入。

**Windows PowerShell**（本例使用固定位置的 CPython 3.11）：

```powershell
& "$env:SystemRoot/System32/cmd.exe" --% /d /s /c ""C:\Program Files\Python311\python.exe" -I -S -B "scripts\finding_summary_review\review.py" < "summary.json""
```

`--%` 将固定命令尾交给 `cmd.exe`，由它打开文件。不要将不受信文本拼进命令或文件名。PowerShell 不能直接使用 `<`；常见的 `Get-Content |` 会提供管道而被拒绝。

**POSIX shell**（使用管理方认可的解释器）：

```sh
/usr/bin/python3 -I -S -B scripts/finding_summary_review/review.py < summary.json
```

脚本检查隔离、跳过 `site` 和不写字节码的启动标志。**这不是操作系统沙箱。** 账户权限、干净启动环境、禁网、本地路径及快照冻结必须由调用方保证。`fstat` 检查打开的句柄类型，不能判断该文件是否来自网络挂载、能否被其他进程修改或是否来自可信发布者。脚本只读取检查过的同一句柄，用同一份有界字节解析和显示。

## 接收规则

- 严格 UTF-8，无 BOM；一个 JSON 对象，只有 `format` 和 `findings`；`format` 必须是 `finding-summary/v1`。数组可为空。上限为 4 MiB 和 10,000 条，不截断；检查文件大小至多读上限加一个字节。
- 每条记录必须含 `finding_id`、`severity`、`manual_status`、`verification_state`、`assurance`、`evidence_version`、`verification_evidence_version`、`stale`。未知字段、重复键或编号、尾随对象、超限、非法值或类型不合格均拒绝；明确的枚举值 `unknown` 有效。
- 编号为规范十进制的有符号 64 位整数**字符串**，两个版本为精确的 64 位整数，`0` 与 `-1` 保留，`null` 不接受。`stale` 只接受布尔值并按原样显示，不从版本号推断。异常符号的编号或版本保留原样并附提醒。
- 仅在完成整份校验后向 stdout 写 UTF-8 纯文本。无效输入时退出码为 2，stdout 为空，stderr 只给固定简短原因；不回显输入或尝试其他格式。

## 本地回归测试

Windows（PowerShell）：

```powershell
& 'C:/Program Files/Python311/python.exe' -I -S -B scripts/finding_summary_review/test_review.py
```

POSIX shell：

```sh
/usr/bin/python3 -I -S -B scripts/finding_summary_review/test_review.py
```

测试脚本只用合成文件和这个独立入口，不安装依赖，不启动旧应用或服务。运行程序仅需 `review.py`；部署查看件无需带测试脚本、原项目或应用配置。
