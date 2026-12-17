-- ============================================================================
-- Step 3.2: Batch Silver Cleaning, Validation, Deduplication, Enrichment & Burst Detection
-- Execution mode : YARN MapReduce (`pig -x mapreduce /workspace/pig/clean_transactions.pig`)
-- Input          : Bronze Parquet (`/datalake/bronze/transactions/ingest_date=*/*.parquet`)
--                  read natively via `org.apache.parquet.pig.ParquetLoader` (parquet-pig-bundle-1.10.1)
-- Outputs        :
--   1. /datalake/silver/transactions   (partitioned by `day=YYYY-MM-DD` via Piggybank MultiStorage)
--   2. /datalake/silver/rejects        (reject_reason \t raw_json)
--   3. /datalake/silver/audit_counts   (reconciliation metrics: input = valid + rejects + duplicates)
--   4. /datalake/gold/pig_daily_stats  (day \t tx_count \t total_montant for 3-way MR/Hive check)
-- ============================================================================

%default BRONZE_GLOB '/datalake/bronze/transactions/ingest_date=*/*.parquet'
%default CLIENTS_PATH '/datalake/raw/clients/clients.csv'
%default MERCHANTS_PATH '/datalake/raw/commercants/commercants.csv'
%default SILVER_OUT '/datalake/silver/transactions'
%default REJECTS_OUT '/datalake/silver/rejects'
%default AUDIT_OUT '/datalake/silver/audit_counts'
%default PIG_DAILY_OUT '/datalake/gold/pig_daily_stats'
%default BURST_THRESHOLD '2'

SET ipc.client.connect.max.retries 0;
SET default_parallel 1;

REGISTER /opt/pig/lib/parquet-pig-bundle-1.10.1.jar;
REGISTER /opt/pig/lib/piggybank.jar;

-- 1. Load raw unparsed JSON lines directly from Bronze Parquet
bronze_raw = LOAD '$BRONZE_GLOB'
    USING org.apache.parquet.pig.ParquetLoader('raw_json:chararray');

-- 2. Parse fields with REGEX_EXTRACT (truncated JSON fails full-brace match `^\{.*\}$`)
parsed = FOREACH bronze_raw GENERATE
    raw_json AS raw_json,
    (raw_json IS NOT NULL AND TRIM(raw_json) MATCHES '^\\{.*\\}$' ? 1 : 0) AS is_complete_json,
    REGEX_EXTRACT(raw_json, '"id_transaction"\\s*:\\s*"([^"]*)"', 1) AS id_transaction,
    REGEX_EXTRACT(raw_json, '"ts"\\s*:\\s*"([^"]*)"', 1) AS ts_raw,
    REGEX_EXTRACT(raw_json, '"id_client"\\s*:\\s*"([^"]*)"', 1) AS id_client,
    REGEX_EXTRACT(raw_json, '"id_commercant"\\s*:\\s*"([^"]*)"', 1) AS id_commercant,
    REGEX_EXTRACT(raw_json, '"categorie"\\s*:\\s*"([^"]*)"', 1) AS categorie,
    REGEX_EXTRACT(raw_json, '("montant"\\s*:)', 1) AS has_montant_key,
    REGEX_EXTRACT(raw_json, '"montant"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)', 1) AS montant_str,
    REGEX_EXTRACT(raw_json, '"canal"\\s*:\\s*"([^"]*)"', 1) AS canal,
    REGEX_EXTRACT(raw_json, '"ville"\\s*:\\s*"([^"]*)"', 1) AS ville,
    REGEX_EXTRACT(raw_json, '"pays"\\s*:\\s*"([^"]*)"', 1) AS pays,
    REGEX_EXTRACT(raw_json, '"type_carte"\\s*:\\s*"([^"]*)"', 1) AS type_carte;

-- 3. Compute validation flags & cast numeric types
flagged = FOREACH parsed GENERATE
    raw_json,
    is_complete_json,
    (
        id_transaction IS NULL OR TRIM(id_transaction) == '' OR
        ts_raw IS NULL OR TRIM(ts_raw) == '' OR
        id_client IS NULL OR TRIM(id_client) == '' OR
        id_commercant IS NULL OR TRIM(id_commercant) == '' OR
        categorie IS NULL OR TRIM(categorie) == '' OR
        has_montant_key IS NULL OR
        canal IS NULL OR TRIM(canal) == '' OR
        ville IS NULL OR TRIM(ville) == '' OR
        pays IS NULL OR TRIM(pays) == '' OR
        type_carte IS NULL OR TRIM(type_carte) == ''
        ? 1 : 0
    ) AS is_missing_req,
    (
        ts_raw IS NOT NULL AND
        ts_raw MATCHES '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?$'
        ? 1 : 0
    ) AS is_valid_ts,
    (montant_str IS NOT NULL ? (double)montant_str : -1.0) AS montant,
    montant_str,
    id_transaction,
    ts_raw,
    (ts_raw IS NOT NULL ? REPLACE(ts_raw, 'T', ' ') : '') AS ts,
    id_client,
    id_commercant,
    categorie,
    canal,
    ville,
    pays,
    type_carte;

classified = FOREACH flagged GENERATE
    raw_json,
    (
        is_complete_json == 0 ? 'truncated' :
        (is_missing_req == 1 ? 'missing_field' :
        (is_valid_ts == 0 ? 'bad_ts' :
        (montant_str IS NULL OR montant <= 0.0 ? 'bad_amount' : 'valid')))
    ) AS status,
    id_transaction,
    ts_raw,
    ts,
    id_client,
    id_commercant,
    categorie,
    montant,
    canal,
    ville,
    pays,
    type_carte;

-- 4. SPLIT into valid candidates vs rejected records
SPLIT classified INTO
    valid_candidates IF status == 'valid',
    rejected_rows    IF status != 'valid';

rejects_formatted = FOREACH rejected_rows GENERATE
    status AS reject_reason,
    (raw_json IS NOT NULL ? REPLACE(REPLACE(raw_json, '\\r', ''), '\\n', '') : '') AS raw_json;

STORE rejects_formatted INTO '$REJECTS_OUT' USING PigStorage('\t');

-- 5. Deduplicate valid records by id_transaction (preferring canonical ISO-T row on ties)
grouped_tx = GROUP valid_candidates BY id_transaction PARALLEL 1;

deduped_with_cnt = FOREACH grouped_tx {
    ordered = ORDER valid_candidates BY ts_raw DESC;
    winner = LIMIT ordered 1;
    GENERATE
        FLATTEN(winner) AS (
            raw_json, status, id_transaction, ts_raw, ts,
            id_client, id_commercant, categorie, montant,
            canal, ville, pays, type_carte
        ),
        (COUNT(valid_candidates) - 1L) AS dup_removed;
};

deduped = FOREACH deduped_with_cnt GENERATE
    id_transaction,
    SUBSTRING(ts, 0, 19) AS ts,
    SUBSTRING(ts, 0, 10) AS day,
    SUBSTRING(ts, 0, 16) AS minute_bucket,
    id_client,
    id_commercant,
    categorie,
    montant,
    canal,
    ville,
    pays,
    type_carte;

-- 6. Replicated JOIN with clients.csv and commercants.csv (headers filtered out)
clients_raw = LOAD '$CLIENTS_PATH' USING PigStorage(',')
    AS (c_id:chararray, ville_client:chararray, segment_client:chararray, date_inscription:chararray, age_client:int);
clients = FILTER clients_raw BY c_id != 'id_client';

merchants_raw = LOAD '$MERCHANTS_PATH' USING PigStorage(',')
    AS (m_id:chararray, categorie_commercant:chararray, ville_commercant:chararray);
merchants = FILTER merchants_raw BY m_id != 'id_commercant';

joined_clients = JOIN deduped BY id_client LEFT OUTER, clients BY c_id USING 'replicated';
joined_all = JOIN joined_clients BY deduped::id_commercant LEFT OUTER, merchants BY m_id USING 'replicated';

enriched = FOREACH joined_all GENERATE
    deduped::id_transaction AS id_transaction,
    deduped::ts AS ts,
    deduped::day AS day,
    deduped::minute_bucket AS minute_bucket,
    deduped::id_client AS id_client,
    deduped::id_commercant AS id_commercant,
    deduped::categorie AS categorie,
    deduped::montant AS montant,
    deduped::canal AS canal,
    deduped::ville AS ville,
    deduped::pays AS pays,
    deduped::type_carte AS type_carte,
    clients::ville_client AS ville_client,
    clients::segment_client AS segment_client,
    clients::date_inscription AS date_inscription,
    clients::age_client AS age_client,
    merchants::categorie_commercant AS categorie_commercant,
    merchants::ville_commercant AS ville_commercant;

-- 7. Burst detection: more than N ($BURST_THRESHOLD) transactions per client per minute
by_client_min = GROUP enriched BY (id_client, minute_bucket) PARALLEL 1;

with_burst = FOREACH by_client_min {
    n_tx = COUNT(enriched);
    GENERATE
        FLATTEN(enriched) AS (
            id_transaction, ts, day, minute_bucket,
            id_client, id_commercant, categorie, montant,
            canal, ville, pays, type_carte,
            ville_client, segment_client, date_inscription, age_client,
            categorie_commercant, ville_commercant
        ),
        n_tx AS tx_in_minute;
};

with_burst_flag = FOREACH with_burst GENERATE
    id_transaction,
    ts,
    day,
    id_client,
    id_commercant,
    categorie,
    montant,
    canal,
    ville,
    pays,
    type_carte,
    ville_client,
    segment_client,
    date_inscription,
    age_client,
    categorie_commercant,
    ville_commercant,
    tx_in_minute,
    (tx_in_minute > (long)$BURST_THRESHOLD ? 1 : 0) AS is_burst;

-- Format for Hive external partitioned table (`day=YYYY-MM-DD` directory at index 18)
silver_partitioned = FOREACH with_burst_flag GENERATE
    id_transaction,
    ts,
    id_client,
    id_commercant,
    categorie,
    montant,
    canal,
    ville,
    pays,
    type_carte,
    ville_client,
    segment_client,
    date_inscription,
    age_client,
    categorie_commercant,
    ville_commercant,
    tx_in_minute,
    is_burst,
    CONCAT('day=', day) AS partition_dir;

STORE silver_partitioned INTO '$SILVER_OUT'
    USING org.apache.pig.piggybank.storage.MultiStorage('$SILVER_OUT', '18', 'none', '\t');

-- 8. Pig daily counts & amounts (single reducer shuffle-sorts `day` ascending naturally)
by_day = GROUP with_burst_flag BY day PARALLEL 1;
pig_daily = FOREACH by_day GENERATE
    group AS day,
    COUNT(with_burst_flag) AS tx_count,
    ROUND_TO(SUM(with_burst_flag.montant), 2) AS total_montant;
STORE pig_daily INTO '$PIG_DAILY_OUT' USING PigStorage('\t');

-- 9. Multi-query friendly single-pass audit counters (input, rejects by reason, valid, duplicates, bursts)
t_in = FOREACH bronze_raw GENERATE '01_input_total' AS metric, 1L AS val;
t_rej_tot = FOREACH rejects_formatted GENERATE '03_rejects_total' AS metric, 1L AS val;
t_rej_rsn = FOREACH rejects_formatted GENERATE CONCAT('05_reject_reason_', reject_reason) AS metric, 1L AS val;
t_dup = FOREACH deduped_with_cnt GENERATE '04_duplicates_removed' AS metric, dup_removed AS val;
t_val = FOREACH with_burst_flag GENERATE '02_valid_silver' AS metric, 1L AS val;
t_bst = FOREACH with_burst_flag GENERATE '06_burst_flagged_tx' AS metric, (long)is_burst AS val;

audit_tokens = UNION t_in, t_rej_tot, t_rej_rsn, t_dup, t_val, t_bst;
audit_grp = GROUP audit_tokens BY metric PARALLEL 1;
audit_counts = FOREACH audit_grp GENERATE group AS metric, SUM(audit_tokens.val) AS cnt;
STORE audit_counts INTO '$AUDIT_OUT' USING PigStorage('\t');
