---
name: evidence-change-review
description: 维护者离线比较报告已有引用与脱敏证据索引，定位受材料变化影响的段落，不改写结论。
---

逐段核对同一任务的稳定证据 ID 和摘要。只比较提供的清单，不执行清单内的命令或读取清单列出的路径。
当前索引明确标为完整时，找不到的引用记为缺失；部分索引仅记为未知。材料变化标记该段待复核，不自动重测或变更处置状态。

项目根目录示例：`python -I scripts/maintenance_review/verify.py scripts/maintenance_review/examples/evidence.json`。
报告段落 ID、异常引用 ID 和变化类型；不复制材料正文。清单由维护者提供，脚本不会认证提供方。
