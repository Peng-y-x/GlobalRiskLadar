#!/usr/bin/env bash
# Once per clean live namespace, from a private working directory on Dataproc.
set -euo pipefail
umask 077
root="/user/$(whoami)/global-risk-radar/live-core-v1"
[[ $# == 3 ]] || { echo "Supply three HDFS reader accounts"; exit 1; }
acl="group::---,other::---,mask::r-x"
for u in "$@"; do
  [[ "$u" =~ ^[A-Za-z0-9_]+$ ]] || exit 1
  acl+=",user:$u:r-x"
done
hdfs dfs -mkdir "$root"
hdfs dfs -chmod 700 "$root"
hdfs dfs -mkdir "$root"/{bronze_records,manifests,checkpoint,deliveries}
hdfs dfs -chmod 700 "$root"/{checkpoint,deliveries}
for path in "$root"/{bronze_records,manifests}; do
  hdfs dfs -setfacl -m "$acl,default:user::rwx,default:${acl//,/,default:}" "$path"
  hdfs dfs -getfacl "$path"
done
hdfs dfs -setfacl -m "${acl//r-x/--x}" "$root"
hdfs dfs -getfacl "$root"
