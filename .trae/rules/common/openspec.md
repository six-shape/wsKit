---
alwaysApply: true
scene: exec_openspec_cli
---
# OpenSpec CLI 调用约束

本项目使用 pnpm 管理依赖，`@fission-ai/openspec` 安装在项目 devDependencies。

**所有执行 openspec 命令，必须等价于 `pnpm exec openspec`，不能调用全局 openspec，禁止使用 `npx openspec`。**

执行 openspec 相关 cli 时，前置使用 `pnpm exec` 调用项目本地二进制，锁定项目 lockfile 版本。