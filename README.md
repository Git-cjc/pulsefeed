# PulseFeed

<p align="center">
  <strong>面向高并发场景的 Go 分布式内容流（Feed）分发与异步互动引擎</strong>
</p>

<p align="center">
  <a href="https://github.com/Git-cjc/pulsefeed/actions/workflows/ci.yml"><img src="https://github.com/Git-cjc/pulsefeed/actions/workflows/ci.yml/badge.svg" alt="CI Status" /></a>
  <img src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white" alt="Go 1.26" />
  <img src="https://img.shields.io/badge/React-18%20%2B%20Vite-61DAFB?logo=react&logoColor=black" alt="React 18 + Vite" />
  <img src="https://img.shields.io/badge/Cache-Redis%209-DC382D?logo=redis&logoColor=white" alt="Redis" />
  <img src="https://img.shields.io/badge/MQ-RabbitMQ-FF6600?logo=rabbitmq&logoColor=white" alt="RabbitMQ" />
  <img src="https://img.shields.io/badge/Tests-111%20Passed-16A34A" alt="111 Tests Passed" />
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="MIT License" /></a>
</p>

---

**PulseFeed** 是一个基于 **Go (Gin + GORM) + MySQL + Redis + RabbitMQ + Prometheus/Grafana** 构建的通用高性能内容流分发引擎，内置开箱即用的短视频 Feed 业务场景与现代 Apple 高对比毛玻璃 Web 客户端。项目围绕**多级缓存加速、高并发读路径回源治理、异步削峰与最终一致性、全链路可观测性**展开工程实践，并附带完整可复现的 **k6 压力测试套件**。

## 界面预览

![PulseFeed Desktop Studio](docs/images/feed-studio.png)

## 30 秒看懂核心工程亮点

以下数据均来自本仓库 `scripts/perf/` 实测压测报告（MacBook Pro M1 Pro / Docker Desktop / k6 60 VU 持续 15s / HTTP 错误率 **0%**），详见 [性能基线](docs/performance-baseline.md)、[大 V 作者缓存优化](docs/following-feed-cache-optimization.md) 与 [用户互动状态缓存优化](docs/following-feed-action-state-cache-optimization.md)：

| 核心工程场景 | 优化前（基线 / 上轮） | 优化后（实测） | 核心收益 | 关键技术手段 |
| :--- | ---: | ---: | :--- | :--- |
| **Following Feed 吞吐量 (60 VU)** | 2,860.97 QPS | **6,669.18 QPS** | **+133.1%** | 两轮多级 Redis 缓存 + `singleflight` 合并回源 |
| **Following Feed P95 延迟 (60 VU)** | 42.43 ms | **16.25 ms** | **-61.7%** | 消除大 V 列表与互动状态高频重复 SQL |
| **Following Feed MySQL 查询量** | 63,016 `Com_select` | **164 `Com_select`** | **-99.7%** | Redis Hash 缓存用户点赞/收藏态（命中率 99.985%） |
| **Following Feed MySQL CPU 峰值** | 221.00% | **2.55%** | **-98.8%** | 读流量卸载至 Redis，MySQL 退守权威数据源 |
| **Timeline / Hot 热缓存 (60 VU)** | 冷缓存 452 / 513 QPS | **8,467 / 7,883 QPS** | **P95 < 14 ms** | 页缓存 + 卡片缓存 + 滑动窗口热榜 |
| **异步互动与写读一致性** | 同步落库易锁表 | **Redis 先写 + MQ 异步落库** | **0% 读后写脏读** | `HSET` 写覆盖 + `HSETNX` 回填防旧数据覆盖 |

## 系统总体架构

后端严格采用 **DDD 分层架构（Interfaces → Application → Domain ← Infrastructure）**，读写链路与异步治理清晰解耦：

```mermaid
flowchart TB
    Client["Web 客户端 (React 18 + Vite)"] -->|HTTP / REST| Gateway["Gin HTTP 接口层 & JWT / 指标中间件"]

    subgraph API["PulseFeed API 服务 (Go)"]
        Gateway --> App["应用编排层 (Feed / Video / Interaction / Relation / Message)"]
        App --> Domain["领域模型与仓储接口层 (Domain)"]
        App --> Cache["多级缓存与 singleflight 防击穿 (Redis)"]
        App --> MQPub["异步事件发布 (RabbitMQ Producer)"]
        Domain --> Repo["MySQL 持久化层 (GORM)"]
    end

    subgraph Async["PulseFeed Worker 异步消费者"]
        MQPub -->|Publish / Like / Favorite / Exposure| Broker["RabbitMQ Exchange & Queues"]
        Broker --> Worker["独立 Worker 进程 (幂等消费 + 死信兜底)"]
        Worker --> Repo
        Worker --> Cache
    end

    subgraph Obs["可观测性与压测"]
        API -.->|/metrics| Prom["Prometheus"]
        Worker -.->|/metrics| Prom
        Prom --> Graf["Grafana 监控看板"]
        K6["k6 压测套件 (scripts/perf)"] -->|20 / 60 VU| Gateway
    end
```

## 核心高并发读/写一致性链路

针对 Following Feed 高并发读与点赞/收藏异步写的并发冲突（如“Redis 已写入、RabbitMQ 消费者尚未落库”的读后写场景），系统通过 **`HSET` 写优先 + `HSETNX` 回填 + `singleflight` 合并回源** 保障最终一致性与高命中率：

```mermaid
sequenceDiagram
    participant U as 客户端
    participant API as PulseFeed API
    participant R as Redis Cache
    participant MQ as RabbitMQ
    participant W as Worker
    participant DB as MySQL

    Note over U,DB: 1. 异步互动写路径（点赞 / 收藏）
    U->>API: POST /api/videos/:id/likes
    API->>R: HSET feed:viewer-action:v1:{uid}:{vid} like=1 (TTL 30s)
    API->>MQ: Publish LikeEvent (异步削峰)
    API-->>U: 200 OK (低延迟返回)
    MQ->>W: 消费事件（幂等去重）
    W->>DB: 持久化点赞记录与计数

    Note over U,DB: 2. Following Feed 高并发读路径
    U->>API: GET /api/feed-items?scene=following
    API->>R: MGET 大 V 集合 / Inbox / 卡片 / 互动状态 Hash
    alt 缓存完整命中 (99.985%)
        R-->>API: 直接返回聚合结果
    else 局部缺失 / 冷启动
        API->>API: singleflight 合并同 Key 并发回源
        API->>DB: 批量查询缺失数据
        API->>R: HSETNX 仅补缺失字段 (绝不覆盖新写入状态)
    end
    API-->>U: 返回最终 Feed 列表
```

## 快速上手（开箱即用）

### 方式一：Docker Compose 一键启动（推荐）

前置要求：Docker 与 Docker Compose。

```bash
git clone https://github.com/Git-cjc/pulsefeed.git
cd pulsefeed/apps
cp .env.example .env
# 按需修改 apps/.env 中的本地密码与密钥
docker compose up -d --build
```

Compose 会先自动执行一次性 `migrate` 数据库迁移任务，迁移成功后自动启动 `api`、`worker`、`web`、`prometheus` 与 `grafana`。

| 服务 | 默认访问地址 | 说明 |
| :--- | :--- | :--- |
| Web 客户端 | `http://127.0.0.1:5173` | React + Vite 前端界面 |
| API 健康检查 | `http://127.0.0.1:8080/health` | Go API 存活探针 |
| Prometheus 指标 | `http://127.0.0.1:8080/metrics` | 缓存命中率、请求延迟与 MQ 指标 |
| RabbitMQ 管理台 | `http://127.0.0.1:15672` | 队列积压与消费速率监控 |
| Grafana 看板 | `http://127.0.0.1:3000/d/pulsefeed-overview/pulsefeed-overview` | 预置系统总览监控面板 |

### 方式二：本地源码开发

先用 Docker 启动基础中间件并执行一次迁移，再一键拉起 API、Worker 与 Web：

```bash
cd apps
cp .env.example .env
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d mysql redis rabbitmq
docker compose -f docker-compose.yml -f docker-compose.local.yml run --rm migrate
cd ..
./scripts/start.sh
```

## 测试与压测复现

### 1. 离线自动化测试（零外部依赖）

```bash
# Go 后端全量测试 + 竞态检测（99 项用例）
cd apps/api
go test -race -count=1 ./...

# Web 前端单元测试与生产构建（12 项用例）
cd ../web
node --test src/*.test.js
npm run build
```

### 2. k6 性能压测复现

仓库内置了完全数据隔离的 API 造数脚本与 k6 压测脚本（自动采集 k6 延迟分位、API `/metrics` 缓存命中率与 Docker 容器 CPU/内存峰值）：

```bash
export PERF_PREFIX="baseline$(date +%Y%m%d%H%M%S)"
export PERF_PASSWORD="$(openssl rand -hex 16)"
export PERF_ACCOUNT="${PERF_PREFIX}-viewer"

# 1. 通过公开 API 构造隔离压测样本
VIDEOS_PER_AUTHOR=15 PERF_OUTPUT=/tmp/pulsefeed-perf-data.json \
  scripts/perf/seed_feed_baseline.sh

# 2. 运行 60 VU Following Feed 压测（可切换 SCENE=timeline / hot / following）
RESULT_DIR=/tmp/pulsefeed-perf-results TEST_NAME=following-60vu \
  SCENE=following VUS=60 ITERATIONS=0 DURATION=15s \
  scripts/perf/run_feed_baseline.sh
```

## 项目目录结构

```text
pulsefeed/
├── apps/
│   ├── api/                        # Go 后端（API 服务 + 独立 Worker + 迁移命令）
│   │   ├── cmd/                    # feed / worker / migrate 入口
│   │   ├── configs/                # 运行配置模板
│   │   ├── internal/
│   │   │   ├── domain/             # 领域实体与仓储接口（account/feed/video/interaction/relation/message）
│   │   │   ├── application/        # 业务用例编排与多策略 Feed 聚合
│   │   │   ├── infra/              # MySQL(GORM)、Redis 缓存、RabbitMQ、JWT、Prometheus 指标
│   │   │   └── interfaces/http/    # Gin 路由、Handler 与中间件
│   │   └── test/                   # 离线流程测试与集成测试
│   ├── web/                        # React 18 + Vite 现代 Apple 毛玻璃演示端
│   ├── monitoring/                 # Prometheus 抓取配置与 Grafana 仪表盘 JSON
│   ├── docker-compose.yml          # 全栈一键编排（含 migrate / api / worker / web / 监控）
│   ├── docker-compose.local.yml    # 本地开发端口映射覆写
│   └── .env.example                # 环境变量模板
├── docs/                           # 架构设计、压测基线与两轮性能优化专题报告
├── scripts/
│   ├── start.sh                    # 本地一键启动脚本
│   └── perf/                       # k6 压测与隔离造数脚本
└── .github/workflows/ci.yml        # GitHub Actions 自动化 Lint、测试与构建流水线
```

## Roadmap

- **v1.0.0（当前版本）**
  - 完成 DDD 分层 Go 单体 API + 独立 RabbitMQ Worker 架构
  - 完成 Timeline / Hot / Following 多场景 Feed 分发、两轮多级缓存与 `singleflight` 并发回源治理
  - 集成 Prometheus + Grafana 可观测性与 k6 自动化压测基线
  - 交付新版高对比毛玻璃 Web 客户端与全绿 CI 流水线
- **v1.1.0（规划中）**
  - 引入基于令牌桶的细粒度接口限流与热点视频本地二级缓存（L1 Local Cache）
  - 完善 RabbitMQ 死信队列（DLQ）可视化重放与告警规则闭环
- **v1.2.0（规划中）**
  - 扩展内容审核工作台与多路召回排序策略插件化配置

## Acknowledgements

本项目的初始业务原型参考了开源社区中的短视频 Feed 工程实践（[LeoninCS/GCFeed](https://github.com/LeoninCS/GCFeed)），在此基础上独立完成了多级缓存性能剖析与两轮压测优化、异步读写一致性治理、可观测性闭环与全新前端视觉重构。

## License

本项目基于 [MIT License](./LICENSE) 开源。
