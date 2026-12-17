SET hbase.zookeeper.quorum=hbase;
SET hbase.zookeeper.property.clientPort=2181;

DROP TABLE IF EXISTS smoke_hive_hbase;

CREATE EXTERNAL TABLE smoke_hive_hbase (
  rowkey STRING,
  msg STRING
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
  "hbase.columns.mapping" = ":key,cf:msg"
)
TBLPROPERTIES (
  "hbase.table.name" = "_smoke_hbase"
);

SELECT rowkey, msg FROM smoke_hive_hbase;
