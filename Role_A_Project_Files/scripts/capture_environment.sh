set -eu
echo "Captured at $(date -u --iso-8601=seconds)"
hostname
whoami
python3 --version
java -version 2>&1
spark-submit --version 2>&1
hdfs getconf -confKey fs.defaultFS
hdfs dfs -count -q -h "/user/$(whoami)"
yarn application -status "$(sed -n 's/^P05_OK app=\([^ ]*\).*/\1/p' p05.log)" 2>/dev/null | grep -E '(Application-Id|State |Final-State|Queue |Aggregate Resource Allocation)'
kafka-topics.sh --version
cat delta-jars.sha256 kafka-client.sha256
