# LogETL

ETL pipeline for NASA HTTP access logs using MongoDB, Apache Pig, MapReduce, and Hive.

## Prerequisites

Install the following and follow their official setup guides:

- **MongoDB** — [Installation Guide](https://www.mongodb.com/docs/manual/installation/)
- **PostgreSQL** — [Download Page](https://www.postgresql.org/download/)
- **Hadoop** — [Single Cluster Setup](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/SingleCluster.html)
- **Apache Pig** — [Getting Started](https://pig.apache.org/docs/latest/start.html)
- **Apache Hive** — [Getting Started](https://hive.apache.org/docs/latest/getting-started/)

Make sure `hdfs`, `pig`, and `hive` are on your `PATH` and Hadoop services are running before executing any pipeline.

## Python Setup

This project uses [uv](https://docs.astral.sh/uv/) for dependency management.

```bash
uv sync
```

Create a `.env` file (see `.env` for the required variables) and set your PostgreSQL credentials. Then create the database:

```bash
createdb logetl
```

## Running

```bash
# Interactive — arrow-key menu to pick pipeline and queries
python main.py

# Non-interactive
python main.py --pipeline <mongodb|pig|mapreduce|hive> --query <daily|resources|hourly>
```
