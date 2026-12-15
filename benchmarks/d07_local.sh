#!/usr/bin/env bash
set -euo pipefail
kafka_id=
pg_id=
cleanup() {
    if [[ -n "$kafka_id" ]]; then docker stop "$kafka_id" >/dev/null; fi
    if [[ -n "$pg_id" ]]; then docker stop "$pg_id" >/dev/null; fi
}
trap cleanup EXIT
export D07_PASSWORD=$(openssl rand -hex 20)
pg_id=$(docker run --rm -d --memory 512m -p 127.0.0.1:15437:5432 -e POSTGRES_PASSWORD="$D07_PASSWORD" postgres:16)
kafka_id=$(docker run -d --rm --memory 1536m -p 127.0.0.1:19092:9092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:19092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT apache/kafka:3.9.1)
for i in {1..30}; do
    if docker exec "$pg_id" pg_isready -U postgres && docker exec "$kafka_id" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list; then break; fi
    sleep 1
done
.venv/bin/python -B benchmarks/d07_replay.py
