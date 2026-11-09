#!/usr/bin/env bash
# Quick health check for the local Hadoop cluster. Run from infra/hadoop.
set -eu 
echo "== HDFS report =="
docker compose exec namenode hdfs dfsadmin -report | grep -E "Live datanodes|DFS Used%"
echo "== Create medallion folders =="
docker compose exec namenode hdfs dfs -mkdir -p /bronze /silver /gold /warehouse
echo "hello hadoop" | docker compose exec -T namenode hdfs dfs -put -f - /bronze/hello.txt
docker compose exec namenode hdfs dfs -cat /bronze/hello.txt
docker compose exec namenode hdfs dfs -ls /
echo "== YARN test job =="
docker compose exec namenode bash -c 'yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar pi 2 10' 2>&1 | tail -5
echo "== Memory use =="
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}"
