# riverstream

[English](README.md) · [简体中文](README_ZH.md)

Riverstream 是一个以 SQLite 为存储、兼容 Kafka 协议的消息代理，为测试和本地数据湖
sidecar 而设计：一个静态二进制、嵌入式 SQLite 存储，直接复用应用已有的 Kafka 客户端。

```sh
go run ./cmd/riverstream serve                 # 监听 127.0.0.1:9092，数据存入 riverstream.db
go run ./cmd/riverstream topic create orders   # 通过 Kafka 协议
printf 'a=1\nb=2\n' | go run ./cmd/riverstream cat produce orders --key-separator =
go run ./cmd/riverstream cat consume orders
```

任何 Kafka 客户端都可以直接连 `127.0.0.1:9092`：

```sh
kcat -b 127.0.0.1:9092 -C -t orders -o earliest
```

## 为什么是这个形态

- **一个二进制、嵌入式 SQLite。** 不需要 JVM、集群或 ZooKeeper。`sqlite:PATH`
  将元数据存入 `PATH`，每个 topic 的日志独立存放在 `PATH.streams/<uuid>.db`（删除
  topic 时直接删文件、立刻归还磁盘空间；备份时需停机后同时拷贝 `PATH` 与
  `PATH.streams/`）；`memory://` 则是一个不保留任何数据的代理。URL 选项支持
  `busy_timeout`、`synchronous`、`max_open_conns`、`max_open_streams`（默认 `128`）
  和 `stream_idle_timeout`（默认 `5m`）。
- **线协议兼容，而不是模拟。** 以 Kafka 3.9 broker 的版本应答 Kafka 协议，并且
  向下兼容到 Kafka 0.8 至 0.10.2 的 message set 老格式，支持真实的消费者组再均
  衡、幂等生产者，以及基于 TLS 的 SASL。详见
  [docs/compatibility.md](docs/compatibility.md)。
- **首先是一个库。** 可以嵌入测试二进制，几行代码就能在内存后端上启动一个代理。
- **小到可以通读。** 领域层、存储层、引擎层、协议层各自位于端口之后，依赖向内指
  向，只有组合根知道所有适配器。设计理由见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 运行

```
riverstream serve [-config FILE] [-storage URL] [-addr HOST:PORT]
                   [-admin-addr HOST:PORT] [-admin-token TOKEN]
                   [-cluster-id ID] [-log-level LEVEL]
```

每个命令行开关都有对应的环境变量（`-addr` 对应 `RIVERSTREAM_ADDR`，以此类推），
所有配置也都可以写在 YAML 文件里。默认值、配置文件、环境变量、命令行按此顺序生效，
后者覆盖前者。未指定文件时，会读取工作目录下的 `riverstream.yaml`。

也可以在本仓库里 `docker compose up`，连同
[Redpanda Console](https://github.com/redpanda-data/console) 的管理界面一起跑：
Kafka 协议在 `127.0.0.1:9092`，界面在 `http://127.0.0.1:8080`
（[docker-compose.yml](docker-compose.yml)）。

```yaml
storage:
  url: sqlite:/var/lib/riverstream/db
cluster_id: my-cluster
node_id: 1
engine:
  coordinator:
    empty_group_ttl: 168h     # 一周后遗忘被弃用的消费者组
    max_rebalance_timeout: 5m # 客户端不能把再均衡拖得更久
listeners:
  - name: clients
    addr: 0.0.0.0:9092
    advertised: broker:9092      # 位于代理之后时，告知客户端的地址
    max_connections: 1000      # 默认值；0 为不限
    tls:
      cert: /etc/riverstream/tls.crt
      key: /etc/riverstream/tls.key
    auth:
      mechanisms: [SCRAM-SHA-256, SCRAM-SHA-512]
    admin_principals: [alice]    # 谁可以通过协议管理 SCRAM 用户
  - name: local                 # 明文，且对本机所有人开放
    addr: 127.0.0.1:9093
kafka:
  # 0.8 起的所有客户端都能应答。抬高下限可拒绝 record batch 之前的版本，
  # 与 Kafka 3.9 一致（3 和 4）：
  # min_produce_version: 3
  # min_fetch_version: 4
  default_partitions: 3
  auto_create_topics: true
  auto_create_on_produce: false # 发消息时也创建不存在的 topic；非 Kafka 行为
  max_message_bytes: 1048576     # 单条记录批次上限，对应 Kafka 的 message.max.bytes；写 0 取默认值
  retention: 168h                # 消息保留时长，对应 Kafka 的 log.retention.ms；-1s 表示永久保留，0s 取默认值（一周）
  timestamp_type: CreateTime       # 对应 Kafka 的 log.message.timestamp.type，作用于未自行设置的 topic；LogAppendTime 表示由 broker 打时间戳
  max_timestamp_skew: -1s          # 对应 Kafka 的 log.message.timestamp.after.max.ms，限制未自行设置的 topic 上记录时间戳超前 broker 时钟的幅度
  max_timestamp_lag: -1s           # 对应 Kafka 的 log.message.timestamp.before.max.ms，限制落后 broker 时钟的幅度；两者写 0s 或负数均表示不限制
admin:
  addr: 127.0.0.1:9100
  token: change-me             # 可选；设置后每个请求都要带
log:
  level: info
```

存储可以是 `sqlite:PATH`（WAL 模式，单写入者，适用于单个代理进程）、`pebble:DIR`
（适合超出单个文件容纳范围的日志），也可以是 `memory://`（不保留任何数据）。存储
会记住首次启动时的集群 id；若配置指定了不同的 id，则拒绝启动。

在配置文件里，存储有两种写法：写成 URL，后端的选项放在查询串里；或者写后端的名
字，它的选项放在以它命名的键下，这样比查询串易读：

```yaml
storage:
  backend: pebble
  pebble:
    dir: /var/lib/riverstream/stream
    sync: true               # 每次提交都落盘
    cache: 64MiB             # 块缓存，默认 8MiB
    memtable: 16MiB          # 内存表，默认 4MiB
```

```yaml
storage:
  backend: sqlite
  sqlite:
    path: /var/lib/riverstream/db
    busy_timeout: 5s         # 写入等待另一个进程的锁多久
    synchronous: normal      # off、normal 或 full
    max_open_conns: 8        # 同时服务一个数据库读的连接数
    max_open_streams: 128    # 同时打开多少个流的日志文件
    stream_idle_timeout: 5m  # 流的文件闲置多久后关闭；0s 表示一直保持打开
```

一份文件只能用其中一种写法，不能两者都写。`-storage` 和 `RIVERSTREAM_STORAGE`
始终接受 URL，给出的 URL 就是存储的全部，覆盖文件里的设定。

`pebble:DIR` 在一个目录里保存日志结构的存储。在日志的任意深度读取代价相同，被
删除日志占用的空间会随存储压实而回收，小写入的吞吐也高于 SQLite。目录由打开它
的那个进程独占，因此 `user` 命令要在代理停止时运行。

### 安全

- **TLS**：为监听器提供 `tls.cert` 和 `tls.key`（PEM）。握手在协议读取任何字节之
  前完成；最低支持 TLS 1.2。
- **SASL**：支持 PLAIN、SCRAM-SHA-256 和 SCRAM-SHA-512，由监听器的
  `auth.mechanisms` 决定。凭据以盐值和 PBKDF2 派生密钥的形式存储在代理的存储中，
  迭代次数不少于 4096；PLAIN 校验的也是加盐密钥，因此绝不保存明文密码。请仅在
  TLS 之上使用 PLAIN。

  ```sh
  riverstream user add alice                      # 所有机制；会提示输入密码
  riverstream user add bob -mechanism PLAIN -storage sqlite:/var/lib/riverstream/db
  riverstream user list
  riverstream user delete alice -mechanism SCRAM-SHA-512
  ```

  `user` 命令访问的是代理配置所指定的存储：`-config` 或 `RIVERSTREAM_CONFIG` 指向
  的文件、工作目录下的 `riverstream.yaml`；若给出 `-storage` 或
  `RIVERSTREAM_STORAGE`，则其 URL 覆盖以上两者。

  代理运行期间创建的用户即刻生效。Kafka 管理客户端也可以通过
  `AlterUserScramCredentials` 和 `DescribeUserScramCredentials` 接口在线管理
  SCRAM 凭据。在开启认证的监听器上，这些接口只对 `admin_principals` 中列出的
  主体开放：认证不等于授权，普通客户端不能创建或删除用户。未开启认证的监听器
  没有这条边界。
- **运维端点**：设置 `admin.token` 后，`/healthz`、`/stats`、`/metrics`、
  `/vacuum` 的每个请求都要携带 bearer token 或 `X-Admin-Token`。绑定在非
  loopback 地址且没有 token 时，启动会记录一条警告。

**协议层没有通用 ACL。** 监听器放行的客户端可以生产和消费；管理 SCRAM 用户的
接口由 `admin_principals` 限定。需要更细粒度授权的部署仍应把 broker 放在可信
网络边界内。

### 运维端点

设置 `admin.addr` 后，代理提供：

| 路径       | 内容                                                        |
|------------|-------------------------------------------------------------|
| `/livez`   | 进程存活时返回 `ok`                                          |
| `/readyz`  | 存储可应答时返回 `ok`，否则 503                              |
| `/healthz` | `/readyz` 的旧名字                                           |
| `/stats`   | JSON：版本、集群、监听器、流、消费者组、计数                   |
| `/metrics` | Prometheus 格式：连接数、请求数、按 API 统计的字节数            |
| `/vacuum`  | POST：立即重写存储，返回归还的字节数                          |

`POST /vacuum` 不管代理忙不忙都会执行，逐个重写有可回收空间的文件，重写期间只
阻塞该 topic 自身的写入；代理自己的 vacuum 则等空闲时机——一分钟没有写入，并重
写每个可回收空间大于 64 MiB 的文件，两者分别由 `engine.vacuum_idle` 和
`engine.vacuum_min_reclaim` 设置（`vacuum_idle` 设为 `-1s` 可关闭自动 vacuum）。
被截断的记录不会让该 topic 的文件变小，需由 vacuum 归还空间；而删除整个 topic
会直接删文件、立刻释放空间。

### Docker

每次推送 `v*` 标签都会把 `linux/amd64` 和 `linux/arm64` 镜像发布到
[GHCR](https://github.com/riverpondlabs/riverstream/pkgs/container/riverstream)：

```sh
docker run -p 9092:9092 -p 9100:9100 -v riverstream:/data \
  ghcr.io/riverpondlabs/riverstream:latest
```

也可以自己构建：

```sh
docker build -t riverstream .
docker run -p 9092:9092 -p 9100:9100 -v riverstream:/data riverstream
```

## 作为库嵌入

这个代理首先是一个库。测试可以在进程内启动一个基于内存后端的代理，并把地址交给
客户端：

```go
cfg := riverstream.DefaultConfig()
cfg.Storage.URL = "memory://"
cfg.Listeners = []riverstream.Listener{{Protocol: "kafka", Addr: "127.0.0.1:0"}}
b, err := riverstream.New(cfg) // 绑定监听器
if err != nil {
	return err
}
defer b.Close()
go b.Run(ctx)
addr := b.KafkaAddr() // 把它交给 Kafka 客户端
```

`Broker.Engine()` 把引擎交给希望在进程内完成客户端工作的调用者；`Broker.Store()`
交出存储后端。若调用者只需要后端特有的内容——它保存的用户、它存放数据的位置——
应向引擎索取（`Engine.Principals()`、`Engine.StorageLocation()`），而不是直接深入
后端。

## 协议支持

以 Kafka 3.9 broker 的方式应答 Kafka 协议，覆盖日常用法：produce 与 fetch、带再
均衡的消费者组、offset、topic 及其配置、metadata，以及 SASL。Produce 与 Fetch 从
版本 0 起应答，即 Kafka 0.8 至 0.10.2 客户端的 message set 老格式也会被接受和返
回；配置文件里的 `kafka.min_produce_version` 和 `kafka.min_fetch_version` 可以收
紧这一范围（例如像 Kafka 3.9 那样从 3 和 4 起应答）。刻意不支持的部分包括事务、
下一代消费者组（KIP-848）、ACL、配额和 fetch session；
[docs/compatibility.md](docs/compatibility.md) 列出了版本、差异以及已测试的客户端。

## 开发

```
make test      # go test ./...
make race      # 在竞态检测器下运行
make lint      # golangci-lint
make build     # bin/
```

代码布局及其背后的理由见 [ARCHITECTURE.md](ARCHITECTURE.md)。
