# Changelog

All notable changes to **PulseFeed** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-09

### Added
- **Go 后端核心架构**：采用 DDD 分层架构实现账户鉴权（JWT）、视频发布、多场景 Feed 分发（Timeline / Hot / Following）、社交互动（点赞/收藏/评论）、关注关系与站内消息中心。
- **高并发缓存优化**：
  - 实现 Following Feed 大 V 作者集合 Redis Cache Aside 缓存 + 空集合防穿透 + `singleflight` 并发回源合并 + 主动失效与 30s TTL 兜底，60 VU QPS 提升 45.5%。
  - 实现用户点赞/收藏状态 Redis Hash 缓存，采用 `HSET` 写覆盖与 `HSETNX` 仅补缺失字段策略解决异步落库读后写一致性，60 VU 累计 QPS 达 6,669.18（较基线 +133.1%），MySQL `Com_select` 降低 99.7%。
- **RabbitMQ 异步削峰**：独立 Worker 进程消费视频发布扇出、互动落库与曝光行为事件，保障主链路低延迟响应。
- **可观测性与压测套件**：内置 Prometheus `/metrics` 埋点、Grafana 总览仪表盘与 k6 隔离压测脚本（`scripts/perf/`）。
- **Web 演示端**：基于 React 18 + Vite 构建的 Apple 高对比毛玻璃风格桌面端界面，支持 16:9 悬浮视频舞台、评论抽屉、消息中心与创作者主页。
- **CI 流水线**：配置 GitHub Actions 自动化检查 Go 代码格式、静态分析、竞态单元测试、编译构建及 Web 单元测试与打包验证。
