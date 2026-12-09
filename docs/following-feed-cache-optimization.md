# Following Feed 大 V 作者列表缓存优化报告

## 范围

本次只优化 `FollowingStrategy` 每次请求读取大 V 作者 ID 列表的路径；未改动 Feed 分页、卡片/互动状态批量查询、RabbitMQ 或数据库 schema。

缓存键为 `feed:following:pull-authors:v1:{viewerID}`，值为 JSON `[]int64`。空数组 `[]` 是有效命中；TTL 为 30 秒。缓存未命中由进程内 `singleflight` 合并回源，同一 API 实例同一 viewer 同时只执行一次仓储查询。

Follow/Unfollow 的 MySQL 事务成功后会 best-effort 删除该 viewer 的键。删除失败不会回滚已提交关系或向客户端返回失败，30 秒 TTL 是此时的最终一致性上界。Redis 读/写失败时请求降级到 MySQL；写回失败不影响已返回的 Feed。

## 验证环境与命令

- MacBook Pro M1 Pro、Docker Desktop、linux/arm64 容器。
- API 为本次代码重新构建的 `pulsefeed-api` 容器；MySQL/Redis 数据卷未删除。
- 每次压测使用新建的 1 个 viewer、3 个作者、45 个视频和 12 个点赞；账号密码仅存在于执行时环境变量，未写入仓库或本报告。
- k6 条件与 P0-0 保持一致：Following、`limit=10`、20 或 60 VU、15 秒、无 think time。

```bash
cd .
cd apps && docker compose -p pulsefeed -f docker-compose.yml -f docker-compose.local.yml up -d --no-deps api

# 使用一个只在当前 shell 存在的随机密码；然后由已有脚本创建隔离数据。
PERF_PREFIX="followingcache$(date +%Y%m%d%H%M%S)"
PERF_PASSWORD="$(openssl rand -hex 18)"
PERF_ACCOUNT="${PERF_PREFIX}-viewer"
export PERF_PREFIX PERF_PASSWORD PERF_ACCOUNT
VIDEOS_PER_AUTHOR=15 scripts/perf/seed_feed_baseline.sh

RESULT_DIR=/private/tmp/pulsefeed-following-cache-results \
  TEST_NAME=following-hot-20vu SCENE=following VUS=20 DURATION=15s ITERATIONS=0 \
  scripts/perf/run_feed_baseline.sh
```

## 实测结果

| 场景 | QPS | P50 | P95 | P99 | 错误率 | 作者列表缓存命中率 | MySQL `Com_select` 增量 | MySQL CPU 峰值 | Redis CPU 峰值 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| P0-0 优化前 20 VU | 3204.40 | 5.56 ms | 9.65 ms | 13.80 ms | 0% | N/A | 未采集 | 233.12% | 25.41% |
| 本次优化后 20 VU | 3497.51 | 4.95 ms | 9.19 ms | 13.90 ms | 0% | 99.985% (52,796 / 52,804) | 52,851 | 131.94% | 32.17% |
| P0-0 优化前 60 VU | 2860.97 | 17.80 ms | 42.43 ms | 59.05 ms | 0% | N/A | 未采集 | 221.00% | 29.12% |
| 本次优化后 60 VU | 4162.01 | 11.89 ms | 28.51 ms | 41.23 ms | 0% | 99.920% (62,831 / 62,881) | 63,016 | 147.94% | 35.79% |

MySQL 计数来自压测前后 `SHOW GLOBAL STATUS` 的差值：20 VU 的 `Questions` 增量为 58,993，60 VU 为 88,163。它是实例级聚合指标，期间没有已知的并发业务压测，但不应被解读为单条 SQL 的精确逐请求追踪。

P0-0 没有保存 MySQL `Com_select` 初始值，因此**无法诚实给出“优化前实际 `Com_select`”的绝对数字**。优化前代码路径可以由 `FollowingStrategy.listFollowingItems` 的每请求 `ListFollowingPullAuthorIDs` 调用核实；优化后实时指标显示大部分请求命中缓存，且本次 `Com_select` 约为每个 Following 请求一次，剩余主要来自已登录用户的 `BatchGetViewerActionStates`。因此 QPS、延迟和 CPU 对比是实测的；MySQL 查询次数只能报告优化后的实测值和优化前调用链，不能伪造历史计数。

## 结果与剩余瓶颈

- 20 VU：QPS 提升约 9.1%，P95 降约 4.8%，MySQL CPU 峰值降约 43.4%。
- 60 VU：QPS 提升约 45.5%，P95 降约 32.8%，P99 降约 30.2%，MySQL CPU 峰值降约 33.1%。
- 本次样本数据和压测脚本与 P0-0 同规模、同机器且同持续时间，但使用了新的隔离账号；结果适合方向性对比，不应视作跨环境基准。
- 大 V 作者列表已不再是热路径的主要 MySQL 来源。下一项应优先单独审计并优化 `BatchGetViewerActionStates` 的索引/缓存策略，而不是扩大本次改动。

## 原始证据

原始 k6 汇总、Prometheus/API 指标前后快照、Docker 容器采样和 MySQL 计数保存在本机临时目录 `/private/tmp/pulsefeed-following-cache-results`。该目录不纳入 Git，且不含压测密码。

执行中曾有两次压测编排在 k6 启动前因结果目录环境变量错误而停止；它们各自只新增了隔离测试数据，没有生成压测结果。为遵守不删除数据的约束，这些数据被保留；表中的结果仅来自最后一次完整运行。
