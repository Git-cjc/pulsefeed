# PulseFeed Feed 性能基线（P0-0）

> 测试日期：2026-11-02；代码版本：`1a0c25d`。本报告只记录本次实际执行的结果，不包含 `docs/performance-testing.md` 中的历史示例数字。

## 目标与范围

为后续 Feed 缓存优化建立可复现实验基线。测试覆盖 Timeline、Hot、Following 三个场景的首次访问（冷缓存）与热缓存下的 20/60 VU 负载。

不在本次任务中修改 Feed 查询、缓存或 MQ 业务逻辑。

## 环境

| 项目 | 实际值 |
| --- | --- |
| 主机 | MacBook Pro M1 Pro（arm64） |
| Go | `go1.26.5 darwin/arm64` |
| Docker Engine | `29.2.1 linux/arm64` |
| Docker Compose | `v5.1.0` |
| 压测工具 | `grafana/k6@sha256:3e4186…893d9a5e` 容器镜像 |
| 服务 | API、Worker、MySQL、Redis、RabbitMQ、Prometheus、Grafana 均运行 |
| Prometheus | API 与 Worker target 均为 `up` |

## 数据隔离与场景

通过 [seed_feed_baseline.sh](../scripts/perf/seed_feed_baseline.sh) 调用公开 API 创建一组唯一前缀数据：1 位 Following 读者、3 位作者、45 条已发布视频、3 条关注关系和 12 次点赞。脚本不直接连接 MySQL/Redis，不删除任何数据或 Volume。

冷缓存使用刚创建的数据集的首次查询：10 VU、共 10 次请求。热缓存先经过该场景的首次访问，再分别运行：

- 20 VU，15 秒，`THINK_TIME=0`；
- 60 VU，15 秒，`THINK_TIME=0`。

Following 场景在 k6 `setup` 中登录独立账户；三个场景均请求 `GET /api/feed-items`。

## 结果

延迟单位为毫秒；QPS 是 k6 `http_reqs.rate`。全部场景 HTTP 错误率和业务检查错误率均为 **0%**。

### Timeline

| 场景 | QPS | P50 | P95 | P99 | 页缓存命中率 | 卡片缓存命中率 | 计数缓存命中率 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 冷缓存，10 VU / 10 次 | 452.24 | 15.08 | 16.07 | 16.37 | 0.00%（0/11） | 0.00%（0/100） | 0.00%（0/100） |
| 热缓存，20 VU / 15 秒 | 6594.48 | 2.68 | 4.57 | 6.90 | 99.96%（98894/98934） | 100.00%（989310/989310） | 99.98%（989126/989310） |
| 热缓存，60 VU / 15 秒 | 8467.80 | 6.09 | 12.38 | 17.61 | 99.91%（126957/127075） | 100.00%（1270710/1270710） | 99.97%（1270330/1270710） |

### Hot

| 场景 | QPS | P50 | P95 | P99 | 卡片缓存命中率 | 计数缓存命中率 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 冷缓存，10 VU / 10 次 | 513.64 | 12.24 | 12.86 | 12.87 | 0.00%（0/100） | 0.00%（0/100） |
| 热缓存，20 VU / 15 秒 | 6420.30 | 2.75 | 4.56 | 6.56 | 100.00%（963220/963220） | 99.98%（963025/963220） |
| 热缓存，60 VU / 15 秒 | 7883.33 | 6.52 | 13.55 | 20.23 | 100.00%（1183140/1183140） | 99.96%（1182721/1183140） |

Hot 场景直接使用 Redis 热榜窗口，不使用 Timeline 的 Feed 页缓存，因此没有“页缓存命中率”指标。

### Following

| 场景 | QPS | P50 | P95 | P99 | 卡片缓存命中率 | 计数缓存命中率 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 冷缓存，10 VU / 10 次 | 113.89 | 13.88 | 45.09 | 69.90 | 100.00%（100/100） | 1.00%（1/100） |
| 热缓存，20 VU / 15 秒 | 3204.40 | 5.56 | 9.65 | 13.80 | 100.00%（483120/483120） | 99.97%（482992/483120） |
| 热缓存，60 VU / 15 秒 | 2860.97 | 17.80 | 42.43 | 59.05 | 100.00%（431780/431780） | 99.95%（431572/431780） |

Following 使用 Redis inbox/author outbox 索引，而不是 Feed 页缓存；首次查询的卡片已被视频发布 fanout 预热，因此卡片命中率为 100%。

## MySQL 与 Redis 负载

以下是 k6 运行期间以 `docker stats --no-stream` 轮询得到的最大观测 CPU；内存是同一轮询中的峰值。它们反映本机 Docker 环境的容器负载，不能外推为服务器容量。

| 热缓存场景 | MySQL 峰值 CPU / 内存 | Redis 峰值 CPU / 内存 |
| --- | ---: | ---: |
| Timeline 20 VU | 1.21% / 538.8 MiB | 35.90% / 14.0 MiB |
| Timeline 60 VU | 2.67% / 538.8 MiB | 36.55% / 14.5 MiB |
| Hot 20 VU | 3.41% / 538.8 MiB | 41.10% / 14.3 MiB |
| Hot 60 VU | 4.40% / 538.8 MiB | 43.40% / 14.5 MiB |
| Following 20 VU | 233.12% / 539.5 MiB | 25.41% / 13.9 MiB |
| Following 60 VU | 221.00% / 540.0 MiB | 29.12% / 13.8 MiB |

缓存命中率由 API 的即时 `/metrics` 前后快照计算；同时保存 Prometheus 快照。这样避免了 Prometheus 默认 15 秒抓取周期遗漏秒级冷缓存请求。

## 发现

1. **Timeline 与 Hot 的热缓存收益显著。** 两者在 20 VU 时 P95 均低于 5ms，且缓存命中率接近 100%。
2. **Following 是当前最明显的高并发瓶颈。** 60 VU 时 QPS 反而低于 20 VU，P95 从 9.65ms 增至 42.43ms，MySQL 峰值超过 220% CPU。结合 `FollowingStrategy.listFollowingItems` 和 `assembleFeedItems`，该路径仍会读取关注索引、批量状态以及当前用户行为，值得在后续压测分析中细化 SQL 与 Redis 调用。
3. **Hot 场景 Redis CPU 高于 MySQL。** 这是分钟桶/滑动窗口及缓存读的预期表现；本次未观察到错误或明显 P99 失控。是否需要处理热榜窗口并发重建，须以专门的冷启动并发实验验证，不能仅凭本报告下结论。

## 复现

```bash
cd .

# 生成每次唯一的数据集；不要复用已经使用过的 prefix。
export PERF_PREFIX="feedbaseline$(date +%Y%m%d%H%M%S)"
export PERF_PASSWORD="use-a-local-random-value"
export PERF_ACCOUNT="${PERF_PREFIX}-viewer"
PERF_PREFIX="$PERF_PREFIX" PERF_PASSWORD="$PERF_PASSWORD" \
  VIDEOS_PER_AUTHOR=15 \
  PERF_OUTPUT=/private/tmp/pulsefeed-feed-baseline-data.json \
  scripts/perf/seed_feed_baseline.sh

# 冷缓存：以下命令按 scene 替换 timeline、hot、following。
RESULT_DIR=/private/tmp/pulsefeed-feed-baseline-results \
  TEST_NAME=timeline-cold SCENE=timeline VUS=10 ITERATIONS=10 DURATION=1s \
  scripts/perf/run_feed_baseline.sh

# 热缓存：20 VU 与 60 VU。
RESULT_DIR=/private/tmp/pulsefeed-feed-baseline-results \
  TEST_NAME=timeline-hot-20vu SCENE=timeline VUS=20 ITERATIONS=0 DURATION=15s \
  scripts/perf/run_feed_baseline.sh
RESULT_DIR=/private/tmp/pulsefeed-feed-baseline-results \
  TEST_NAME=timeline-hot-60vu SCENE=timeline VUS=60 ITERATIONS=0 DURATION=15s \
  scripts/perf/run_feed_baseline.sh
```

Following 场景额外导出 `PERF_ACCOUNT`、`PERF_PASSWORD`；`run_feed_baseline.sh` 会把 k6 汇总、API 即时指标、Prometheus 快照和 Docker 容器采样写入 `RESULT_DIR`。不要将包含账号密码的环境文件提交到 Git。

## 文件

- [seed_feed_baseline.sh](../scripts/perf/seed_feed_baseline.sh)：通过 API 创建隔离数据。
- [feed_baseline.js](../scripts/perf/feed_baseline.js)：Timeline、Hot、Following 共用 k6 场景。
- [run_feed_baseline.sh](../scripts/perf/run_feed_baseline.sh)：执行 k6 并采集监控快照。
