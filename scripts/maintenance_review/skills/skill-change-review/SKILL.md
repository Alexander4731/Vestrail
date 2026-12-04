---
name: skill-change-review
description: 维护者离线比较两份脱敏技能包清单，识别文件与能力声明变化，不加载或执行待审包。
---

要求两份清单来自同一包且明确声明完整。按相对路径与 SHA-256 区分增加、删除和内容变化；再单列能力名的增删。说明没改不代表附件没改。
清单相同只表示两份声明一致，不证明来源、授权或签名有效。输入缺失时记为无法比较，不读取路径指向的文件。

项目根目录示例：`python -I scripts/maintenance_review/verify.py scripts/maintenance_review/examples/package.json`。
把变化清单交维护者，不修改现有可见性或审批状态。
