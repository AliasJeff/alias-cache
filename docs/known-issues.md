# 问题清单

分支 `fix/snapshot-and-hardening`，基于 `16b2979`（v0.4.2）。

结论来自读代码。标“已复现”的，在修复前的代码上看到过失败，或撤掉修复后对应测试会失败；其余只有代码依据。

## 本分支修复

### 1. 快照的内容可能比它声明的位置新（已复现）

`get_current_snapshot` 先在锁内读覆盖点，放锁后再读磁盘文件；增量构建则先追加记录、后推进覆盖点。两者交错时，快照里已经有第 N+1 到 M 条日志的效果，元数据却写着 N。follower 装上快照后会收到 N 之后的日志，把这一段再执行一次。

`SET` 看不出来，`INCR`、`LPUSH`、`APPEND` 会让副本悄悄分叉。去重表只有 4096 条，而默认每 65536 条日志做一次快照，兜不住。

**修复**：读覆盖点的同一把锁内打开 base 和 delta 两个文件，放锁后再读；组装时只收覆盖点以内的记录。文件打开后，改名或删除都不影响已持有的句柄，所以读到的一定是同一代文件，磁盘 IO 仍在锁外。

- 代码：`raft.rs` 的 `SnapshotFiles`、`build_snapshot_envelope`
- 测试：`a_snapshot_holds_what_it_says_it_covers_and_nothing_more`、`snapshots_taken_while_builds_run_never_apply_an_entry_twice`

### 2. 结果未知的写被回复成 `MOVED`（已复现）

写已经进了日志，之后领导权转移，客户端收到 `MOVED`。`MOVED` 的意思是“没有执行，去别处重发”，照做的客户端可能把 `INCR` 执行两次。单写、批量、事务三条路径都有这个问题。

**修复**：日志提交之前失败才回 `MOVED`；提交之后一律回 `raft leader changed before the write was answered`。

- 测试：`a_write_that_left_and_got_no_answer_is_not_said_to_be_undone`

### 3. 转发的脚本可能执行两次（已复现）

follower 用池里的旧连接转发请求，请求完整发出但没有应答时会重发一次。普通写靠请求 ID 去重，脚本提交时用的却是新 ID。

**修复**：脚本完整发出后不再重发，直接报告结果未知。

- 测试：`a_script_that_left_whole_is_not_sent_twice`

### 4. Raft 端口没有鉴权（已复现）

能连上这个端口就能投票、写日志、装快照、执行客户端命令，设置密码也挡不住。

**修复**：建立连接时用集群密钥做双向挑战应答（HMAC-SHA256，双方各出随机数，角色不同则签名不同）。没有单独设置 `--cluster-secret` 时用密码；已启用 `--tls-replication` 时由证书认证。两者都没有、又监听在非回环地址时，启动日志会警告。

- 代码：`cluster_auth.rs`、`tls.rs` 的 `PeerConnector` / `PeerAcceptor`
- 测试：`the_raft_port_answers_only_peers_that_hold_the_secret`、`cluster_auth::tests`

### 5. 一条 `BF.LOADCHUNK` 能卡住所有副本（已复现）

哈希次数直接取自客户端给的头部，最大约 43 亿，之后一次 `BF.ADD` 就要在 apply 里循环这么多次。位图也是先分配、后检查内存上限。

**修复**：头部不能要求超过 `BF.RESERVE` 本来会给的计算量和两倍位数；内存上限通过之后才分配。

### 6. 内存上限的两个漏洞（已复现）

- Lua 脚本在私有视图里执行，视图不知道上限，写入不受 `--max-memory` 约束。现在视图从 leader 的用量起算。
- 安装快照会用不带上限的状态替换当前状态，此后该节点不再有上限，重启恢复也走这条路径。现在安装时保留本节点的上限。

### 7. 反复续期会堆积定时器（已复现）

每次改 TTL 都新增一个定时器，旧的要等到原到期时间才清掉。一个每毫秒续期、TTL 30 分钟的会话会占用 180 万个定时器，且不计入内存上限。

**修复**：定时器允许早到，不允许晚到。推迟到期时间时不动定时器，等它触发时再按 key 当前的到期时间放回去；只有提前到期才新增。

- 测试：`a_deadline_renewed_over_and_over_holds_one_timer`、`a_random_wheel_fires_the_way_a_map_of_deadlines_would`

### 8. Windows 上无法落盘快照（已复现）

普通方式打不开目录，第一次快照就失败并停掉节点；WAL 以追加方式打开，也截不掉损坏的尾部。基线在 Windows 上有 27 个测试失败，现在全部通过。

### 9. `INFO` 的连接数和请求数恒为 0

统计用了两份互不相关的计数器。现在只有一份，连接名额由守卫对象持有，离开作用域自动归还，并发连接也不会再超过上限。

## 升级须知

- **设置了密码的集群不能滚动升级到这个版本**：新节点要求握手，旧节点不会。需要停机一起升级，或先给所有节点启用 `--tls-replication`。
- 未单独设置 `--cluster-secret` 时，所有节点的密码必须相同。
- 日志和快照格式没有变化。

## 尚未解决

| 问题 | 说明 |
|---|---|
| 单 Raft 组，数据全在内存 | 写入受单个 leader 限制，没有分片 |
| 快照上限 512 MB | 超过后落后太多的节点无法靠快照追上 |
| 没有淘汰策略 | 到达 `--max-memory` 只会报 OOM |
| 不能在线增删节点 | 函数已有（`promote_raft_learner` 等），没有命令入口 |
| 日志条目没有版本号 | 依赖的 openraft 还是 alpha 版，跨版本滚动升级没有保证 |
| 请求 ID 不对客户端开放 | 结果未知时，客户端无法自己安全重试 |
| 快照接收文件在公共临时目录 | 同机多个节点接收同一快照会写同一个文件；校验和能发现，但会失败重传 |
| 访问大量 key 的脚本 | `KEYS` 一类命令会克隆整个状态，且超过 1000 个 key 时不再检查并发修改 |
| `KEYS`、`DBSIZE` 在读锁内全量遍历 | key 很多时会拖住 apply |
| 单连接缓冲默认上限 512 MB | 对不可信客户端过大 |
| 命令缺口 | `BLPOP`、消费组、`GETEX`/`GETDEL`、`OBJECT`、`COMMAND`、GEO、HyperLogLog、ACL |
| 租约读假设时钟漂移有界 | 只比较本机流逝时间，不依赖时钟同步；进程被长时间挂起的极端情况未做专门验证 |
| CI 在 Windows 上只编译 | 上面第 8 条就是这样漏掉的 |

## 验证情况

- Windows：全部测试通过；三节点故障切换冒烟在有、无集群密钥两种情况下都通过。
- Linux：`clippy --all-targets` 通过，测试尚未在 Linux 上运行。
- 没有重新压测。时间轮多了一张按 key 的表，带 TTL 的 key 会多占一些内存。
- `lincheck.py run` 依赖 Unix 信号，没有在这个分支上跑，合并前应在 Linux 或 macOS 上跑一次。
