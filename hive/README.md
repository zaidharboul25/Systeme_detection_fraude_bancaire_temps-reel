# `hive/` — Data Warehouse (External Partitioned Tables)

Hive external tables over `/datalake/bronze`, `/datalake/silver`, and `/datalake/gold` partitioned by day (`dt`), plus PaySim volume analytics.

## Commands

```bash
# Create external tables and repair partitions
docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /workspace/hive/ddl_tables.hql

# Run analytical queries on Gold / Silver tables
docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /workspace/hive/queries_gold.hql
```
