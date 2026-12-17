-- Step 3.1 tiny YARN MapReduce proof (`pig -x mapreduce /workspace/pig/smoke_yarn.pig`)
raw_merchants = LOAD '/datalake/raw/commercants/commercants.csv'
    USING PigStorage(',')
    AS (id_commercant:chararray, categorie:chararray, ville:chararray);

merchants = FILTER raw_merchants BY id_commercant != 'id_commercant';
grp = GROUP merchants ALL;
cnt = FOREACH grp GENERATE 'YARN_MR_MERCHANT_COUNT' AS tag, COUNT(merchants) AS total;

DUMP cnt;
