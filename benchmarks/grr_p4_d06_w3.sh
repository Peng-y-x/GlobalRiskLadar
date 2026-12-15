#!/usr/bin/env bash
set -euo pipefail
umask 077
[[ $(id -un) == st6040_nyu_edu ]] || exit 1
root=/user/st6040_nyu_edu/global-risk-radar/grr-p4-inputs.Vtn2nI9d
run=$(mktemp -d "$HOME/grr-d06.XXXXXXXX")
echo "EVIDENCE $run"
cp "$0" "$run/launcher.sh"
trap 'echo "FAILED at line $LINENO. Review $run" >&2' ERR
hdfs dfs -cat "$root/manifest.json" > "$run/manifest.json"
echo "163442f81f2929c087559a194cf4b61728bdeffab598d353109f4a3277ba9830  $run/manifest.json" | sha256sum -c -
for t in gkg coverage associations; do
    hdfs dfs -test -e "$root/$t/_SUCCESS"
done
{ date -u; uname -sm; lscpu; free -h; df -h "$HOME"; yarn node -list; } > "$run/driver.txt" 2>&1
cat > "$run/scale.py" <<'PYSPARK'
"""March 25 W3. Driver runs in client mode. One application per configuration."""
import json, sys, time, statistics, hashlib
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

root, dest, requested, parts, repeats = sys.argv[1:]
requested, parts, repeats = map(int,(requested,parts,repeats))
dest = Path(dest)
spark = SparkSession.builder.appName('grr-d06-w3-%dx%d'%(requested,parts)).getOrCreate()
sc = spark.sparkContext
sc.setLogLevel('WARN')
spark.conf.set('spark.sql.session.timeZone','UTC')
def emit(event, **values):
    record = dict(event=event, utc=time.time(), app=sc.applicationId, requested=requested, parts=parts, **values)
    with dest.open('a') as f:
        print(json.dumps(record),file=f)
    print('D06',event,values.get('seconds',''),sc.applicationId,flush=True)

def executors():
    pool=sc._jsc.sc().statusStore().executorList(True)
    result={}
    for i in range(pool.size()):
        e=pool.apply(i)
        if e.id()=='driver' and not sc.master.startswith('local'):
            continue
        result[e.id()]=dict(host=e.hostPort().split(':')[0],cores=e.totalCores(),tasks=e.completedTasks(),
                            failed=e.failedTasks(),gc_ms=e.totalGCTime(),input_bytes=e.totalInputBytes(),
                            shuffle_read=e.totalShuffleRead(),shuffle_write=e.totalShuffleWrite())
    return result

def check(df,gold,name):
    gold=gold.select(*df.columns)
    if df.exceptAll(gold).take(1) or gold.exceptAll(df).take(1):
        raise ValueError('Output differs from reference: '+name)

try:
    base=spark.read.parquet(root+'/gkg')
    files=sorted(base.inputFiles())
    if len(files)!=4 or parts not in (1,2,4):
        raise ValueError('Expected four March 25 files')
    # Balance compressed bytes across halves. Keep file prefixes nested.
    files=[files[i] for i in (0,3,1,2)][:parts]
    inventory={}
    for uri in files:
        p=sc._jvm.org.apache.hadoop.fs.Path(uri)
        fs=p.getFileSystem(sc._jsc.hadoopConfiguration())
        info=fs.getFileStatus(p)
        inventory[p.getName()]=[info.getLen(),info.getReplication()]
    size=sum(v[0] for v in inventory.values())
    data=spark.read.parquet(*files)
    data.createOrReplaceTempView('source_gkg')
    rows=data.count()
    if parts==4 and rows!=151247:
        raise ValueError('Unexpected GKG input')
    gold=spark.read.parquet(root+'/associations')
    if parts==4:
        coverage=spark.read.parquet(root+'/coverage')
    else:
        # Frozen day has 151243 accepted articles, all distinct by document ID.
        gold=gold.join(data.where("accepted AND feed='gkg'").select('document_id'),'document_id','left_semi')
        coverage=gold.groupBy('region_kind','region_id','feature_day').agg(
            F.countDistinct('document_id').alias('region_article_count'),
            F.count('approved_theme_match').alias('theme_evaluable_count')).withColumn('gkg_raw',F.lit(None).cast('double'))
    emit('setup',master=sc.master,spark=spark.version,files=inventory,rows=rows,bytes=size,
         settings={k:v for k,v in sc.getConf().getAll() if k in ('spark.executor.instances','spark.executor.memory',
         'spark.executor.cores','spark.sql.shuffle.partitions','spark.sql.adaptive.enabled','spark.dynamicAllocation.enabled',
         'spark.sql.files.maxPartitionBytes','spark.driver.memory')},code=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    for i in range(repeats+1):
        before=executors()
        sc.setJobGroup('w3-'+str(i),'W3 materialize '+str(i))
        start=time.perf_counter()
        pairs=spark.sql("""
          WITH articles AS (
             SELECT document_id, observation_id, record_id, CAST(available_at AS DATE) AS feature_day,
                    gkg_assignments, row_number() OVER (PARTITION BY document_id, CAST(available_at AS DATE)
                    ORDER BY available_at DESC, record_id DESC, observation_id DESC) AS priority
             FROM source_gkg WHERE accepted AND feed='gkg'
          )
          SELECT document_id, observation_id, record_id, feature_day, r.region_kind, r.region_id,
                 CAST(NULL AS BOOLEAN) AS approved_theme_match, 'pending_dictionary_approval' AS theme_status
          FROM articles LATERAL VIEW explode(gkg_assignments) exploded AS r WHERE priority=1
        """).persist()
        n=pairs.count()
        pairs.createOrReplaceTempView('pairs')
        regions=spark.sql("""
          SELECT region_kind, region_id, feature_day, count(DISTINCT document_id) AS region_article_count,
                 count(approved_theme_match) AS theme_evaluable_count, CAST(NULL AS DOUBLE) AS gkg_raw
          FROM pairs GROUP BY region_kind, region_id, feature_day
        """).persist()
        m=regions.count()
        seconds=time.perf_counter()-start
        after=executors()
        active=[k for k,v in after.items() if v['tasks']>before.get(k,{}).get('tasks',0)]
        hosts=len({after[k]['host'] for k in active})
        emit('materialized',iteration=i,seconds=seconds,before=before,after=after,active=active,hosts=hosts)
        sc.setJobGroup('verify-'+str(i),'Verify W3')
        if not n or not m or (parts==4 and (n,m)!=(406745,10383)):
            raise ValueError('Bad output counts')
        check(pairs,gold,'pairs')
        check(regions,coverage,'regions')
        emit('verified',iteration=i,warmup=i==0,seconds=seconds,pairs=n,regions=m,hosts=hosts,
             stable=set(before)==set(after)==set(active) and len(active)==requested and
             all(after[k]['failed']==before[k]['failed'] for k in active),
             rows_s=rows/seconds,compressed_bytes_s=size/seconds)
        regions.unpersist(True)
        pairs.unpersist(True)
    emit('complete')
except Exception as error:
    emit('failed',reason=str(error)[:800])
    raise
finally:
    spark.stop()
PYSPARK
status=0
for config in 1-2 1-4 2-4; do
    n=${config%-*}
    p=${config#*-}
    echo "START executors=$n files=$p"
    start=$(date +%s)
    code=0
    timeout -k 30s 900s spark-submit --master yarn --deploy-mode client \
      --num-executors "$n" --executor-cores 1 --executor-memory 2g --driver-memory 2g \
      --conf spark.dynamicAllocation.enabled=false --conf spark.sql.adaptive.enabled=false \
      --conf spark.sql.files.maxPartitionBytes=67108864 --conf spark.sql.shuffle.partitions=16 \
      --conf spark.speculation=false --conf spark.scheduler.minRegisteredResourcesRatio=1 \
      "$run/scale.py" "$root" "$run/$config.jsonl" "$n" "$p" 3 > "$run/$config.log" 2>&1 || code=$?
    echo "$config $start $(date +%s) $code" >> "$run/attempts.txt"
    grep '^D06 ' "$run/$config.log" || true
    if ((code != 0)); then
        tail -20 "$run/$config.log"
        status=$code
        break
    fi
done
(cd "$run" && sha256sum ./* > "$run/checksums.tmp" && mv checksums.tmp SHA256SUMS)
tar -czf "$run.tar.gz" -C "$run" .
echo "DOWNLOAD $run.tar.gz"
sha256sum "$run.tar.gz"
if ((status)); then echo "D06_FAILED $status"; exit "$status"; fi
echo D06_RUNS_FINISHED
