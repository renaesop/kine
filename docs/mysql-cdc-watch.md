# MySQL CDC watch 性能报告

在 SQM2270 的 MySQL 8.0.45 上，写入端和 watch 端使用独立 Kine 后端。每秒创建 50 个键时，默认 1 s 轮询的 p95 为 955.66 ms，CDC 的 p95 为 6.70 ms。代价是活跃窗口内的 SELECT 从 312 次增至 610 次。把上游读端轮询调至 5 ms 也能获得毫秒级延迟，代价主要出现在空闲时，每 3 秒要执行 603 次 SELECT。CDC 保持默认轮询周期，同一窗口执行 6 次 SELECT。

## 逐提交唤醒的实测结果

每个单元格是三轮独立运行的中位数。延迟从调用写端 `Create` 前计到读端收到该键的 watch 事件，包含写事务耗时。交付率从第一笔写入前计到最后一个事件抵达。SELECT 为隔离 MySQL 实例的全局 `Com_select` 增量，覆盖写、读两个后端，不包含 binlog 网络流量。各轮数据见 [CSV](mysql-cdc-watch.csv)。

| 负载 | 读端 | p50 ms | p95 ms | p99 ms | 交付事件/s | 活跃期 SELECT | 空闲 3 s SELECT |
|---|---|---:|---:|---:|---:|---:|---:|
| 50 次/s，300 次 | 上游 1 s | 496.38 | 955.66 | 995.84 | 50.0 | 312 | 6 |
| | 上游 5 ms | 6.54 | 8.00 | 11.05 | 50.1 | 1,503 | 603 |
| | CDC + 1 s | 5.61 | 6.70 | 7.39 | 50.1 | 610 | 6 |
| 连续串行写，1,500 次 | 上游 1 s | 504.92 | 961.18 | 996.64 | 214.4 | 1,514 | 6 |
| | 上游 5 ms | 6.92 | 9.30 | 11.96 | 249.5 | 2,705 | 603 |
| | CDC + 1 s | 5.08 | 6.38 | 8.18 | 234.1 | 3,009 | 6 |

默认轮询能把同一秒的多个提交合并成一次读取。CDC 更早唤醒读端，在这两个负载下执行了更多查询。连续写入时，上游 5 ms 组的交付率最高，CDC 的尾延迟最低。连续写使用单个同步写入者，交付率还受最后一批事件等待轮询的时间影响，不能据此估算多写者的饱和吞吐。

## 环境和口径

- 2026-12-06，Ubuntu 24.04.4，Linux 6.17.0-23-generic，Intel N150 四核，约 15.4 GiB 内存，SATA SSD。Tailscale 用于控制实验。数据库和两个后端通过本机 Unix socket 通信。
- 系统自带的 MySQL 8.0.45，单独的数据目录，InnoDB，ROW/FULL，`sync_binlog=1`，`innodb_flush_log_at_trx_commit=1`，性能测试关闭事务压缩。
- Go 1.26.11，linux/amd64，CGO 关闭。两组轮询使用 [上游 bedbed5](https://github.com/k3s-io/kine/commit/bedbed5a6d4ceefeb749d11554db991c116bdac3) 的生产代码。CDC 使用本分支的连续 revision 游标。写端始终关闭 CDC 并使用 1 s 轮询。
- 每轮新建数据库，两个后端各自维护 SQL 连接池、poll 循环和 broadcaster。同一进程的单调时钟用于计时。预热 2 s，空闲采样 3 s，然后写唯一键、256 B 值。批量上限 500，自动压缩历史记录的后台任务关闭。每轮校验收到的键、revision 与写入返回值逐项一致。
- 18 轮合计交付并校验 16,200 个事件。上游两组数据来自第一次对照实验，CDC 六轮在加入乱序保护后重跑。测试覆盖跨实例后端 watch，应用 gRPC 编解码、跨主机 RTT、启动扫描耗时和 Kubernetes apiserver 负载均未计入表中。

## revision 乱序与恢复验证

MySQL 可以先为事务 A 分配 revision N，却先提交带 N+1 的事务 B。binlog 中的先后顺序描述事务提交，Kine 客户端需要按 revision 收到事件。CDC 将每个已提交事务中最大的 Kine insert ID 作为唤醒提示。只有 SQL 读到连续的已提交行，watch 游标才会推进。历史 watch 的初始批次也受这个游标约束。[上游 watch 管线 #746](https://github.com/k3s-io/kine/pull/746)

- **先提交 N+1。** 用两个 MySQL 连接保留 N 所在事务，提交 N+1，将 InnoDB 锁等待超时设为 1 s。N 保持未提交 2.5 s。已运行的 watch、此时从 N 回放的 watch、以及在缺口期间冷启动的后端均停在 N 之前。提交 N 后，两个事件依序交付。回滚 N 时，读端写入内部填充行。实时交付和事后从 N 回放都只返回 N+1。
- **冷启动。** 首次建立共享 watch 时，在一个 SQL 快照中查找 compaction 边界之后第一个缺失的 ID。启动成本随保留的行数增长。活跃 watch 遇到尚未结束的低 revision 事务时，后续事件的延迟也会随之增长。
- **etcd 客户端。** 通过真实 gRPC watch 校验 create、update、delete、PrevKV 和过滤其他键后的 progress revision。读端兜底周期设为 1 分钟，测试在 12 秒期限内完成。在开启 MySQL 事务压缩、读端只有测试库权限及两项全局复制权限时重复通过。
- **断线。** 在 50 次/s 的写入过程中断开隔离实例唯一的 Binlog Dump 连接。日志记录断开后约 5 秒重新接入，期间继续按 1 s 轮询交付。600 个事件全部按序抵达，含断线窗口的 p95 为 856.81 ms，p99 为 976.08 ms。撤销读端两项复制权限后另测 50 次写入，全部通过轮询交付。

在 SQM2270 上运行了全仓 `go test ./...` 和 `go build`。用生成的两个 Kine 进程分别接收 etcd 客户端的 Put 和 Watch 请求，将读端兜底轮询设为 1 分钟，32 次写入均收到对应的键和 revision。

## 复现

使用启用了 ROW binlog 的独立 MySQL 8 实例，账号可创建测试数据库。每轮为 `KINE_BENCH_WRITER_DSN` 指定新的库名。读端的 `kineCDCServerID` 必须在复制拓扑内唯一。下面为 CDC 稳定负载和语义测试。

```sh
export KINE_BENCH_WRITER_DSN='root@unix(/path/to/private/mysql.sock)/bench_cdc_paced_1'
export KINE_BENCH_READER_DSN="${KINE_BENCH_WRITER_DSN}?kineCDCServerID=321&kineCDCBatchWindow=0"

go test -v -count=1 ./pkg/drivers/mysql -run '^TestCrossInstanceWatchLoad$' \
    -args -watch-writes=300 -watch-period=20ms -watch-poll=1s
go test -v -count=1 ./pkg/drivers/mysql -run '^TestCDC'
```

连续写使用 `-watch-writes=1500 -watch-period=0`。复现上游两组时，在上述上游提交的独立 checkout 中复制本分支的 `pkg/drivers/mysql/watch_bench_test.go`，将读端 DSN 设为与写端相同，分别传入 `-watch-poll=1s` 和 `-watch-poll=5ms`。每组运行三次，取每项指标的中位数。

## 固定窗口 CDC 攒批对照（提交 4557ffb）

在同一台 SQM2270 的独立 MySQL 8.0.45 实例上，用同一个二进制分别设置 `kineCDCBatchWindow=0` 和 `16ms`。其余负载、计时和查询计数口径同上。每组各跑三轮，第二轮反转两个窗口的测试顺序。以下为各指标的中位数。[12 轮原始数据](mysql-cdc-batch.csv)

| 负载 | CDC 窗口 | p95 ms | p99 ms | 交付事件/s | 活跃期 SELECT | 空闲 3 s SELECT |
|---|---|---:|---:|---:|---:|---:|
| 50 次/s，300 次 | 0 | 6.88 | 7.80 | 50.1 | 610 | 6 |
| | 16 ms | 6.69 | 8.50 | 50.1 | 608 | 6 |
| 连续串行写，1,500 次 | 0 | 6.38 | 8.51 | 236.5 | 3,011 | 6 |
| | 16 ms | 20.22 | 21.56 | 245.5 | 1,884 | 6 |

连续写入时，攒批使写端和读端合计少执行 37.4% 的 SELECT，p95 增加约 13.8 ms。50 次/s 的目标写入间隔为 20 ms，多数提交独自唤醒读端，查询次数接近。其中攒批组有一轮 p95 达到 41.40 ms，另外两轮为 6.54 和 6.69 ms。本次采样未定位该轮抖动的来源。16 ms 控制单次 CDC 唤醒的合并时间，端到端延迟还包括写入、调度、SQL 读取和广播。

该版本启用 CDC 时默认窗口为 16 ms。空闲后的首个提交立即唤醒，窗口内后续提交共享一个到期定时器，连续到达的提交不会延长这次等待。到期时只传递待处理提示中的最大 revision，SQL 从已交付的连续游标继续读取。流量停止后最后一批也会触发查询。12 轮负载逐项校验了 10,800 个事件，另通过了默认窗口下的乱序提交、回滚回放和 gRPC watch progress 测试。

## 按提交密度攒批

从 `498b66f` 开始，读端用最近两次匹配事务的到达时间判断当前密度。默认滚动窗口为 16 ms。空闲后第一笔和第二笔直接唤醒 SQL 读端；窗口内到达第三笔时开始合并，已开启的一批仍在原定期限发出。只有存在待处理提示才启动定时器。这里合并的是已提交事务的 watch 读取提示，SQL 的连续 revision 游标负责有序交付。

同一台 SQM2270、MySQL 8.0.45，固定窗口组使用 `4557ffb`，自适应组使用 `498b66f`。两组均使用 16 ms 窗口、相同的测试程序和新的测试数据库。成对负载每 50 ms 连续发起两次串行写入，共 200 次。连续负载无间隔串行写 1,000 次。每组各跑三轮，第二轮反转顺序。表中为各指标的中位数。[12 轮原始数据](mysql-cdc-density.csv)

| 负载 | 策略 | p95 ms | p99 ms | 交付事件/s | 活跃期 SELECT |
|---|---|---:|---:|---:|---:|
| 成对写入 | 固定窗口 | 18.32 | 18.48 | 40.2 | 408 |
| 成对写入 | 自适应 | 7.14 | 7.73 | 40.3 | 408 |
| 连续写入 | 固定窗口 | 20.31 | 21.16 | 246.5 | 1255 |
| 连续写入 | 自适应 | 20.23 | 21.16 | 246.4 | 1256 |

两种负载合计校验了 7,200 笔写入的键和 revision。成对写入时，第二笔可以直接触发读取。持续高频时，两种策略的尾延迟和查询量接近。复现成对负载使用 `-watch-writes=200 -watch-group-size=2 -watch-period=50ms`，连续负载使用 `-watch-writes=1000 -watch-period=0`。固定窗口版本需复制新版测试文件以支持分组参数。
