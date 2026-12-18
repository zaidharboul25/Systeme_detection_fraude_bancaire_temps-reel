# `hbase/` — HBase Operational Store (`alertes` & `profils`)

HBase table creation scripts and Python `happybase` (Thrift port `9090`) client helpers for low-latency lookups and dashboard queries.

## Commands

```bash
# Create the pre-split 'profils' table (--recreate drops it first)
bash hbase/init_profils.sh

# Build profils from silver history up to the cutoff (default 2026-06-03)
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/hbase/bootstrap_profiles.py
```
