# `mapreduce/` — Hadoop Streaming MapReduce Jobs

Batch cleaning and client/merchant aggregation jobs running on YARN via Hadoop Streaming (`mapper.py` / `reducer.py`).

## Commands

```bash
# Submit MapReduce job on HDFS via YARN
docker exec -it namenode bash /workspace/mapreduce/run_mr.sh
```
