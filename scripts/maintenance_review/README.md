# 离线清单审阅

两个维护者审阅流程位于本目录下的 `skills/`，不在服务技能搜索目录中，不随服务自动加载。只将可信工具生成的脱敏 JSON 交给本地比较器。输出不是签名验证或模型评测。

从本目录运行 `python -I verify.py examples/evidence.json` 或 `python -I verify.py examples/package.json`。运行 `python -B -m unittest -v test_verify` 检验样例与缺项、重复等边界。使用生产导出前需另行映射输入格式。

## 合成压缩与序列化评估

需在 PATH 放置项目要求的实际 Go 工具链，并预先填好依赖缓存。若 Windows 上默认 go.exe 只是旧版本启动器，可先在仓库根目录运行 `$env:Path = "$(go env GOROOT)\bin;$env:Path"`。评估脚本禁用模块代理与工具链下载，不捕获真实模型、配置、任务正文或环境快照。

从仓库根目录分别在待比较版本运行 `python -I scripts/maintenance_review/evaluate.py run first.json` 和 `python -I scripts/maintenance_review/evaluate.py run second.json`，然后运行 `python -I scripts/maintenance_review/evaluate.py compare first.json second.json`。输入为固定匿名样本；核查压缩后，记录 ID、来源、未知状态是否经 JSON 往返仍保留，只保留最新交底。fixture 和 grader 用内容摘要定版，artifact 是实际运行二进制的 SHA-256；两种源码可以比较，但样本、判据和平台工具链必须相同。输出按计划样本配对，不缩分母，skip 不算通过；缺项、重复 ID 或不同判据均不能产生成功比较。本门禁不推断模型摘要的自然语言保真度。
