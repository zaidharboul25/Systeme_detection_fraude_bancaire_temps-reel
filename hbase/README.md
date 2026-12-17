# `hbase/` — HBase Operational Store (`alertes` & `profils`)

HBase table creation scripts and Python `happybase` (Thrift port `9090`) client helpers for low-latency lookups and dashboard queries.

## Commands

```bash
# Create 'alertes' and 'profils' tables in HBase
bash hbase/init_hbase.sh

# Seed initial client profiles from reference / historical data
python hbase/seed_profiles.py
```
