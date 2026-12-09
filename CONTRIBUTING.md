# Contributing to PulseFeed

感谢你对 **PulseFeed** 的关注与贡献！欢迎通过 Issue 反馈问题、提出优化建议，或直接提交 Pull Request。

## 本地开发流程

1. Fork 本仓库并创建特性分支（例如 `feat/feed-local-cache` 或 `fix/mq-ack-retry`）。
2. 启动基础中间件与本地开发环境：
   ```bash
   cd apps
   cp .env.example .env
   docker compose -f docker-compose.yml -f docker-compose.local.yml up -d mysql redis rabbitmq
   docker compose -f docker-compose.yml -f docker-compose.local.yml run --rm migrate
   ```
3. 提交前务必在本地运行全部自动化校验：
   ```bash
   # Go 后端格式化、静态检查与竞态测试
   cd apps/api
   gofmt -l .
   go vet ./...
   go test -race -count=1 ./...

   # Web 前端测试与生产构建
   cd ../web
   node --test src/*.test.js
   npm run build
   ```

## 提交信息规范

本项目遵循 [Conventional Commits](https://www.conventionalcommits.org/)：

- `feat`: 新增功能特性
- `fix`: 修复缺陷
- `perf`: 性能优化（附压测对比数据更佳）
- `refactor`: 代码重构（不改变外部行为）
- `test`: 补充或修正自动化测试
- `docs`: 文档与架构图更新
- `chore`: 构建、CI 或依赖维护

## Pull Request 要求

- 保持单一 PR 聚焦一个清晰目标，避免无关的大规模改动。
- 涉及缓存一致性、异步消息或数据库查询变更时，请补充对应的单元测试并说明降级/边界策略。
- 确保 GitHub Actions CI 全部绿灯通过。
