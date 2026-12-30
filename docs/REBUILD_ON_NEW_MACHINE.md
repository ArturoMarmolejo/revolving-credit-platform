# Rebuilding the platform on a new machine

Everything in the repo is enough except four local items that git does not hold. Do them once, in this order.

## 1. Docker
Docker Desktop with WSL integration enabled for the distro (`docker ps` must work inside WSL).

## 2. PostgreSQL JDBC driver (ignored by git: `*.jar`)
The metastore mounts `infra/hive/lib/postgresql.jar`. If the file is missing, Docker creates a folder with that name and the metastore fails. Download the real file first:

```
cd ~/revolving-credit-platform && mkdir -p infra/hive/lib && curl -fL -o infra/hive/lib/postgresql.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar
```

## 3. Hive metastore schema (first start only)
`METASTORE_RESUME` defaults to `true`, which skips schema creation. On an empty Postgres start the metastore once with `false`, then recreate it normally:

```
cd ~/revolving-credit-platform && docker compose -p credit-hadoop -f infra/hadoop/docker-compose.yml up -d namenode datanode resourcemanager nodemanager postgres spark-client
METASTORE_RESUME=false docker compose -p credit-hadoop -f infra/hadoop/docker-compose.yml up -d metastore
docker compose -p credit-hadoop -f infra/hadoop/docker-compose.yml up -d --force-recreate metastore
```

Check: the Postgres database `metastore_db` has about 74 tables and `VERSION` shows 3.1.0.

## 4. Airflow database and stream position
```
docker exec credit-hadoop-postgres-1 psql -U hive -d postgres -c "CREATE DATABASE airflow;"
docker compose -p credit-hadoop -f infra/hadoop/docker-compose.yml up -d --build airflow kafka
```

The first run of `stream_publish` needs a saved position. Seed it at the newest payment already in bronze, then re-run the stream tasks:

```
docker exec -w /workspace credit-hadoop-spark-client-1 python3 -m streaming.producer --set-position "2026-10-31 23:43:38"
```

## 5. Data (empty on a new machine)
Create the HDFS folders (`/bronze /silver /gold /warehouse`), then trigger the `credit_daily` DAG, or run the steps by hand: extract, four Silver jobs, `dbt snapshot`, `dbt run`, `dbt test`. A fresh machine has 50,000 snapshot versions and no history; history grows with each daily run.

Airflow admin password: `docker exec credit-hadoop-airflow-1 cat /opt/airflow/standalone_admin_password.txt` (do not share or commit it).