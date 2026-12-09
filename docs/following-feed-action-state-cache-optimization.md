# Following Feed 用户互动状态缓存优化报告

## 范围

本次只优化 Following Feed 渲染时的当前用户点赞/收藏状态读取；不改变 Feed 分页、视频卡片、互动数据库 schema 或 RabbitMQ 配置。

缓存使用 Redis Hash：

```text
feed:viewer-action:v1:{viewerID}:{videoID}
like=0|1
favorite=0|1
```

缓存值的 TTL 为 30 秒。数据库回源用 `HSETNX` 只补缺失字段；点赞或收藏的异步写路径使用 `HSET` 直接更新对应字段。因此旧的 MySQL 回源结果不能覆盖先到的 Redis 写入状态。

## 一致性边界

1. Feed 读取时，两个字段都存在才算完整命中；缺少任一字段均批量回源 MySQL。
2. 回源结果与已有 Redis 字段合并，已知 Redis 字段优先。这覆盖“Redis 写成功、RabbitMQ 消费者尚未落库”的读后写场景。
3. 回填使用 `HSETNX`，写路径使用 `HSET`。若写请求与旧回源并发，先后顺序均以写路径值为准。
4. Redis 读取或写入失败时，Feed 保留 `BatchGetViewerActionStates` 的 MySQL 兜底；Redis 不是业务真相源。
5. Redis 重启、淘汰和任何绕过 API 的数据库修改会导致缓存不完整或过期；前者自动回源，后者最长 30 秒收敛。正常点赞/收藏 API 会同步更新缓存，不能只依赖 TTL。

## 验证

```bash
cd ./apps/api
go test ./...
go test -race ./...
```

两项命令均通过。新增测试覆盖：

- 完整缓存命中跳过 MySQL；
- 空点赞/收藏状态缓存；
- 部分缓存命中后批量回源；
- 异步互动已写 Redis、尚未持久化到 MySQL 时 Redis 状态优先；
- Redis 读取故障时 MySQL 兜底；
- 同一 viewer 并发冷读的 `singleflight` 合并回源；
- 30 秒 TTL。

还通过真实 API 创建隔离用户、作者和视频，依次执行关注、发布、点赞、取消点赞、收藏、取消收藏；每步后读取 Following Feed，实际验证了 `liked/favorited` 状态分别为 `true/false`、`false/false`、`false/true`、`false/false`。执行时密码只存在于命令环境变量，未写入仓库或报告。

## 压测条件

- MacBook Pro M1 Pro、Docker Desktop、linux/arm64 容器。
- 每次压测使用新建的 1 个 viewer、3 个作者、45 个视频和 12 个点赞。
- Following Feed，`limit=10`，20 或 60 VU，持续 15 秒，think time 为 0。
- MySQL `Com_select` 是压测前后的 `SHOW GLOBAL STATUS` 差值；容器 CPU 是每秒 Docker 采样的峰值。

## 实测结果

下表中的“优化前”指已合入大 V 作者列表缓存、尚未加入本次用户互动状态缓存的上一轮 Following 压测。

| 场景 | QPS | P50 | P95 | P99 | 错误率 | MySQL `Com_select` 增量 | MySQL CPU 峰值 | Redis CPU 峰值 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 优化前 20 VU | 3497.51 | 4.95 ms | 9.19 ms | 13.90 ms | 0% | 52,851 | 131.94% | 32.17% |
| 优化后 20 VU | 4473.93 | 3.70 ms | 7.43 ms | 14.44 ms | 0% | 95 | 3.18% | 42.27% |
| 优化前 60 VU | 4162.01 | 11.89 ms | 28.51 ms | 41.23 ms | 0% | 63,016 | 147.94% | 35.79% |
| 优化后 60 VU | 6669.18 | 7.71 ms | 16.25 ms | 24.51 ms | 0% | 164 | 2.55% | 53.30% |

缓存指标按视频状态 Hash 计数，而不是按 HTTP 请求计数：

| 场景 | 完整命中 | 不完整/缺失 | 命中率 |
| --- | ---: | ---: | ---: |
| 20 VU | 674,750 | 40 | 99.994% |
| 60 VU | 1,005,680 | 150 | 99.985% |

结果表明：

- 20 VU QPS 提升约 27.9%，P95 降约 19.1%；P99 有 0.54 ms 波动，不能宣称改善。
- 60 VU QPS 提升约 60.2%，P95 降约 43.0%，P99 降约 40.6%。
- `Com_select` 分别下降约 99.8% 与 99.7%，MySQL CPU 峰值显著下降；Redis CPU 上升，符合将读取负载转移到 Redis 的预期。

使用了同一机器、脚本、数据规模和持续时间，但数据集为新建隔离样本，结果用于本机可重复的方向性比较，不应作为跨环境容量结论。

## 复现

```bash
cd .

export PERF_PREFIX="vieweractioncache$(date +%Y%m%d%H%M%S)"
export PERF_PASSWORD="$(openssl rand -hex 18)"
export PERF_ACCOUNT="${PERF_PREFIX}-viewer"
PERF_PREFIX="$PERF_PREFIX" PERF_PASSWORD="$PERF_PASSWORD" \
  VIDEOS_PER_AUTHOR=15 \
  PERF_OUTPUT=/private/tmp/pulsefeed-viewer-action-cache-data.json \
  scripts/perf/seed_feed_baseline.sh

RESULT_DIR=/private/tmp/pulsefeed-viewer-action-cache-results \
  TEST_NAME=following-action-cache-20vu SCENE=following VUS=20 DURATION=15s ITERATIONS=0 \
  scripts/perf/run_feed_baseline.sh
```

原始 k6 汇总、API/Prometheus 指标快照、Docker 采样和 MySQL 状态快照保存在 `/private/tmp/pulsefeed-viewer-action-cache-results`，不纳入 Git，且不含压测密码。
