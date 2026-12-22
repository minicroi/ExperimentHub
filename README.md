# ExperimentHub

A Spring Boot task scheduler with transactional messaging, shared worker quotas and lease-based recovery.

面向耗时模拟实验的异步调度服务。客户端提交随机种子和采样次数后获得任务 ID，可查询、取消任务和读取结果。内置实验估计随机游走从 5 出发先到 10 而非 0 的概率，理论值为 0.5，便于验证重算结果。

**Java 21 · Spring Boot · MySQL · RabbitMQ · Redis · Caffeine · Docker Compose**

## 快速开始

**单机模式**　安装 JDK 21、Maven 3.9，使用 H2 文件数据库和本地线程池。

```sh
mvn clean package
java -jar target/experiment-hub-1.0.jar
```

**多实例模式**　使用 Docker Compose 启动依赖和应用。首次部署生成密码，重新启动已有数据卷时沿用原密码。两种模式默认使用相同端口。

```sh
export HUB_PASSWORD="$(openssl rand -hex 24)"
docker compose --profile full up --build -d
```

服务就绪后提交任务，用响应中的 id 查询结果。

```sh
curl -H 'Content-Type: application/json' \
  -d '{"key":"walk-42","trials":1000000,"seed":42}' \
  http://127.0.0.1:8091/jobs
curl http://127.0.0.1:8091/jobs
```

| 接口 | 行为 |
|---|---|
| POST /jobs | 新任务返回 202，重复请求返回 200，同键异参返回 409 |
| GET /jobs/{id} | 返回状态、执行轮次、结果和失败信息 |
| GET /jobs | 查询最近 50 条任务 |
| POST /jobs/{id}/cancel | 取消等待中或运行中的任务 |

## 调度与恢复

```mermaid
flowchart LR
    A[提交] --> B[MySQL 同一事务]
    B --> J[(jobs)]
    B --> O[(outbox)]
    O --> P[发布器]
    P --> Q[RabbitMQ]
    Q --> W[消费者]
    W --> L[Redis Lua 申请槽位]
    L --> C[条件领取与续租]
    C --> R[按轮次写回并确认消费]
    R --> J
    J --> F[过期扫描]
    F --> O
```

| 设计问题 | 实现 |
|---|---|
| 请求超时后重试 | [唯一索引](src/main/resources/schema.sql) 仲裁重复请求，[提交接口](src/main/java/hub/Jobs.java) 校验原始参数 |
| 数据已入库、队列暂时离线 | [Outbox 发布器](src/main/java/hub/Delivery.java) 等待发布确认，未确认的记录到期重投 |
| 多实例共享计算配额 | [Lua 脚本](src/main/java/hub/Slots.java) 原子清理过期令牌、检查容量、申请或续租 |
| 旧进程恢复后迟到写入 | [Worker](src/main/java/hub/Worker.java) 同时校验 RUNNING 状态、执行轮次和租约，过期任务最多领取三次 |
| 频繁读取已完成结果 | [两级缓存](src/main/java/hub/ResultCache.java) 只缓存终态，先查 Caffeine，再查 Redis，最后回源 MySQL |

任务可能重投或重算，数据库条件更新保护最终结果。接口供本机演示，未配置用户鉴权。Redis 不可用时新任务无法取得槽位。

## 实测

本机 Java 进程连接 Docker 中的 MySQL 8.4、Redis 7 与 RabbitMQ 4。

- [并发与热点查询](docs/results/bench-4fe986725941.json)　200 个同键 HTTP 请求仅创建 1 条任务。32 个客户端反复读取同一终态结果，每条路径每轮 32,000 次，共 3 轮。下表取三轮中位数。
- [消息故障](docs/results/fault-016b5d1c3465.json)　队列停机时提交，恢复后自动补发。再次投递同一任务，最终执行轮次仍为 1。
- [进程接管](docs/results/takeover-dfcd2851728a.json)　千万次采样中断后另一实例从头重算成功。双实例共享两个槽位，40 个独立任务全部完成，85 次采样观察到的并行峰值为 2。

| 热点读取路径 | 请求/秒 | P95 |
|---|---:|---:|
| MySQL 直查 | 10,718 | 6.114 ms |
| Redis 命中 | 11,960 | 5.649 ms |
| Caffeine 命中 | 16,772 | 4.161 ms |

## 复现

运行 `mvn test` 执行 [H2 集成测试](src/test/java/hub/HubTest.java)。下列测试需要 Python 3、JDK 21、打包好的 JAR 和专用的 Compose 环境。在空闲环境中沿用上方 HUB_PASSWORD。

```sh
docker compose up -d --wait db redis mq
java -jar target/experiment-hub-1.0.jar --spring.profiles.active=cluster --hub.benchmark=true --server.port=18091
```

在另一个终端执行 `python3 scripts/bench.py`。可选的 `python3 scripts/fault_test.py` 会短暂停止本项目的 RabbitMQ 容器。停止 Java 服务后，在已设置 HUB_PASSWORD 的终端运行 `python3 scripts/takeover_test.py`，脚本启动并终止测试进程。结束后执行 `docker compose --profile full stop`。
