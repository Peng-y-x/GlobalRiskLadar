# NYU Dataproc 操作指南 · Global Risk Radar 角色 A

## 登录集群

用 NYU Google 账号打开 [网页终端](https://dataproc.hpc.nyu.edu/ssh)。如果提示权限不足，请课程 TA 确认 NetID 已开通。以下命令都在同一个网页 Linux 终端运行。

```bash
whoami
spark-submit --version
java -version
python3 --version
hdfs dfs -ls "/user/$(whoami)"
hdfs dfs -count -q -h "/user/$(whoami)"
```

## 准备真实输入

第一次只用 GDELT 最新发布清单。每次用新目录，便于保留上次结果。

```bash
WORK=$(mktemp -d)
cd "$WORK"
BASE="/user/$(whoami)/global-risk-radar/pilot/$(basename "$WORK")"
curl -fL --retry 2 --max-time 30 https://data.gdeltproject.org/gdeltv2/lastupdate.txt -o lastupdate.txt
cat lastupdate.txt
```

看到文件大小、校验值、URL 后再继续。如果下载失败，在电脑浏览器下载同一份文件，用 SSH 页面的 Upload File 上传，再运行 `cp ~/lastupdate.txt "$WORK/"`。

```bash
hdfs dfs -mkdir -p "$BASE/input"
hdfs dfs -put lastupdate.txt "$BASE/input/"
hdfs dfs -ls "$BASE/input"
```

## 提交第一个 PySpark 作业

复制整段，包括最后单独一行 PY。

```bash
cat > p05_smoke.py <<'PY'
import sys
from pyspark.sql import SparkSession

source, target = sys.argv[1:]
spark = SparkSession.builder.appName("global-risk-radar-p05").getOrCreate()
try:
    rows = spark.read.text(source)
    before = rows.count()
    if before == 0:
        raise RuntimeError("Empty input manifest")
    rows.write.parquet(target)
    after = spark.read.parquet(target).count()
    if before != after:
        raise RuntimeError(f"Row count mismatch: {before} vs {after}")
    print(f"P05_OK app={spark.sparkContext.applicationId} rows={after}")
finally:
    spark.stop()
PY
```

然后执行：

```bash
set -o pipefail
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-cores 1 \
  --driver-memory 1g --executor-memory 1g \
  p05_smoke.py "hdfs://$BASE/input/lastupdate.txt" "hdfs://$BASE/output" \
  2>&1 | tee p05.log
```

核对输出：

```bash
grep 'P05_OK' p05.log
hdfs dfs -ls "$BASE/output"
echo "$BASE"
```

保存成功行中的 Application ID、记录数、HDFS 路径和软件版本。去 [Spark History](https://dataproc.hpc.nyu.edu/sparkhistory/) 查已完成作业，去 [YARN](https://dataproc.hpc.nyu.edu/yarn/) 查排队状态。若输出目录已存在，从“准备真实输入”重新创建一个运行目录。

## 角色 A 的下一步

1. **A01/A02。** 固定同一个发布时间，下载 Events、Mentions、GKG 各一个 ZIP。核对大小和哈希，统计解压大小、行数和耗时。把样本与预期行数交给 B。正式历史盘点使用 masterfilelist.txt 快照，按来源、年份、窗口汇总。
2. **P07/A05。** 根据集群 Spark、Scala 版本确认 Delta 依赖，在独立测试目录写入 Delta 表并读回，记录版本。上面的 Parquet 作业验证的是 Spark 与 HDFS。
3. **P06。** 为 B 开通 HDFS 项目目录读取及父目录通行权限，让 B 用自己的账号读取同一份样本。向 TA 确认共享 Kafka、PostgreSQL、集群访问方式、HDFS 配额和保留期。
4. **A03–A06。** 建文件台账，验证并发领取、失败重试和重复入库。模拟“数据写完但台账未更新”时中断，恢复后核对唯一记录和行数。再扩展到多日回填。
5. **A07–A10。** 用 Kafka 接收及回放数据，验证漏轮询、重复投递和重启。根据容量实测和课程配额优先补验证窗口，再扩展历史。

NYU 官方资料：[登录](https://services.rt.nyu.edu/docs/cloud/dataproc/intro/) · [上传与权限](https://services.rt.nyu.edu/docs/cloud/dataproc/data_management/) · [作业和日志](https://services.rt.nyu.edu/docs/cloud/dataproc/computation/)

## 新聊天开场白

我负责 NYU Global Risk Radar 的角色 A。请按附件一步步带我操作 Dataproc。每次给我一组命令，说明成功时应看到什么，等我贴回输出再继续。

