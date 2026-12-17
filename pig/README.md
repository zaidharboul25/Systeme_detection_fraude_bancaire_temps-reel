# `pig/` — Batch Cleaning with Apache Pig

Batch cleaning and normalization scripts reading raw/bronze data (including `paysim.csv` volume demos and transaction logs) from HDFS and writing clean records to `/datalake/silver`.

## Commands

```bash
# Run Pig cleaning job on HDFS
docker exec -it pig-client pig -x mapreduce /workspace/pig/clean_transactions.pig

# Run Pig volume demo on PaySim dataset
docker exec -it pig-client pig -x mapreduce /workspace/pig/paysim_clean.pig
```
