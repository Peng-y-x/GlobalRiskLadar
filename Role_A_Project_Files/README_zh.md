# Global Risk Radar · 角色 A Dataproc 实测记录

从 RUN_SUMMARY.txt 开始。它记录实际完成的测试、YARN Application ID、数据行数和 HDFS 路径。environment.txt 记录当前软件版本、队列和配额。下文中的 sample/、historical-sample/、backfill-bronze/ 和 evidence/ 均相对于该 HDFS 路径。

## 交给角色 B

B-fixtures/ 有每种数据源原样保留的前五行，可直接写解析测试。完整的首批三个 ZIP 和解压后的制表符分隔文件在 HDFS 的 sample/。sample.tsv 中有源文件名、MD5、压缩与解压字节数、预期行数。lastupdate.txt 包含同一发布时间的官方源地址。读取时需保留空字段并核对所有输入行。

## 历史范围与容量

census.tsv 按来源、年、月和指定窗口汇总。manifest-gaps.tsv 列出相对于 15 分钟网格缺少的 UTC 时点。census-exceptions.txt 保留 61 条只有目录 URL 的索引行。冻结清单存放在 HDFS 的 evidence/masterfilelist.txt.gz，master.sha256 对应其压缩字节。census-info.txt 另外给出解压后的 SHA-256 和排他截止时间。

historical.tsv 记录三个 GKG 窗口的 18 个文件。每个窗口选择压缩字节总量处于中位和第 95 百分位的完整发布日，各取 12:00 UTC 的三种文件。capacity.tsv 的范围是六个实测文件的最小值、中位数和最大值。该组 Parquet 测量保留每行原始字节。B 定义的类型化 Silver 表需要另行测量。

## 恢复测试

P05 将真实发布清单写入 Parquet 并读回。Delta 测试在写入后、更新台账前注入故障，再次提交相同事务 ID，并核对版本、逐文件行数和唯一键。双 worker 租约测试使用本机 SQLite 和两个独立连接。

backfill/ 包含两个 UTC 日期各自的冻结执行清单、逐文件校验和及已提交日期的凭据。后台作业限两个下载线程。首日成功后主动退出；第二次启动跳过首日，继续第二天。试验表保存日期、源文件、MD5、行号和原始记录字节，供后续按 B 的数据契约解析。

Kafka 试验使用 YARN 容器内仅监听回环地址的临时 broker。标记 KAFKA_PILOT_OK 对应同一消费组重启和重复记录对账。如果摘要中还有 STREAM_DELTA_OK，streaming-proof.zip 保存另一次真实 Kafka → Spark Structured Streaming → Delta 测试的 Delta 日志、数据、检查点及预期记录。后者在单个 YARN 容器内运行本地模式的 Spark 查询。

scripts/ 是本次集群脚本。运行目录中的日志保留了各步骤的详细记录。重做写入试验时使用新的运行目录与 HDFS 路径，防止把旧凭据当成这次的结果。
