# Trained fraud model (Kaggle Sparkov run, 21 Dec 2026)

Contents
- `models/v2/`: Spark MLlib PipelineModel (Random Forest, 60 trees, depth 8, 25 features)
  that the live scorer loads from HDFS `/models/v2`. Trained by `ml/train.py` on the
  Sparkov train part (150 cardholders), validation AUC-PR 0.694.
  Test period: recall 0.907, precision 0.146 at threshold 0.4517.
- `ml/model_v2_metadata.json`: its threshold, features and scores (the API reads it).

Install on a teammate's PC (from the repo folder)
1. `bash infra/start.sh core`
2. `docker cp models/v2 fraud-namenode:/tmp/v2`
3. `docker exec fraud-namenode bash -c "hdfs dfs -mkdir -p /models && hdfs dfs -rm -r -f /models/v2 && hdfs dfs -put /tmp/v2 /models/v2"`
4. `bash infra/start.sh all`

Git Bash: prefix steps 2-3 with `MSYS_NO_PATHCONV=1`.

The model only makes sense with the same data: the Sparkov sample made by
`experiments/real_data_models/to_pipeline_schema.py` (seed 20261220, 150 clients),
loaded through the pipeline (bronze, Pig silver, Hive gold) and HBase profiles
from `hbase/reset_state.sh`. The Kaggle data itself is not in the repo.
