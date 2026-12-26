-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- Large parts of a `SharedMergeTree` have an object for each file. The small files, which are needed to open the part, are in one
-- more object, the manifest.
-- The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

-- `min_bytes_for_full_part_storage` is set here, because `clickhouse-test` would choose a random value, which is used instead of
-- `min_bytes_for_full_part_storage_on_object_storage`.

-- With these, a part could get another name.
SET insert_keeper_fault_injection_probability = 0, async_insert = 0;
SET allow_suspicious_low_cardinality_types = 1;

SELECT 'wide parts';
CREATE TABLE wide1
(
    p UInt8, k UInt64, s String, n Nullable(String), l LowCardinality(String), a Array(UInt64), m Map(String, UInt64), d Dynamic,
    PROJECTION q (SELECT s, k ORDER BY s)
)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/wide', '1') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    index_granularity = 100, index_granularity_bytes = 10485760;
CREATE TABLE wide2 AS wide1
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/wide', '2') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    index_granularity = 100, index_granularity_bytes = 10485760;

CREATE VIEW source AS
SELECT 1 AS p, number AS k, 's' || number AS s, if(number % 3 = 0, NULL, s) AS n, toString(number % 10) AS l, range(number % 5) AS a,
    map('x', number) AS m, multiIf(number % 3 = 0, number, number % 3 = 1, s, NULL)::Dynamic AS d
FROM numbers(3000);

INSERT INTO wide1 SELECT * FROM source WHERE k < 1000;
-- All arrays are empty, so the file with their elements is empty too.
INSERT INTO wide1 SELECT * REPLACE ([] AS a) FROM source WHERE k >= 1000 AND k < 2000;
SYSTEM SYNC REPLICA wide2;
-- `SYSTEM SYNC REPLICA` does not wait until the new parts are open, and `system.parts` has only the open ones. A query that reads
-- the data waits for them, so it always comes first here.
SELECT count(), countIf(a = []), sum(m['x']), countIf(n IS NULL), countIf(dynamicType(d) = 'String') FROM wide2;
SELECT table, name, part_type, part_storage_type, rows FROM system.parts
WHERE database = currentDatabase() AND table LIKE 'wide%' AND active ORDER BY table, name;
SELECT count() FROM (SELECT * FROM wide1 EXCEPT SELECT * FROM wide2);

-- With the small granularity it is worth using them.
SELECT 'their projections';
SELECT k FROM wide2 WHERE s = 's1234' SETTINGS force_optimize_projection_name = 'q';

SELECT 'a merge on the other replica';
INSERT INTO wide2 SELECT * FROM source WHERE k >= 2000;
OPTIMIZE TABLE wide2 PARTITION 1 SETTINGS optimize_throw_if_noop = 1;
SYSTEM SYNC REPLICA wide1;
SELECT count(), countIf(a = []), sum(m['x']), countIf(n IS NULL), countIf(dynamicType(d) = 'String') FROM wide1;
SELECT table, name, part_type, part_storage_type, rows FROM system.parts
WHERE database = currentDatabase() AND table LIKE 'wide%' AND active ORDER BY table, name;
SELECT k FROM wide1 WHERE s = 's1234' SETTINGS force_optimize_projection_name = 'q';

SELECT 'a new process opens the part from its manifest';
DETACH TABLE wide2;
ATTACH TABLE wide2;
SELECT count(), countIf(a = []), sum(m['x']), countIf(n IS NULL), countIf(dynamicType(d) = 'String') FROM wide2;
CHECK TABLE wide1 SETTINGS check_query_single_value_result = 1;
CHECK TABLE wide2 SETTINGS check_query_single_value_result = 1;

SELECT 'compact parts';
CREATE TABLE compact1 (k UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/compact', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 1000000000;
CREATE TABLE compact2 (k UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/compact', '2') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 1000000000;
INSERT INTO compact1 SELECT number, 's' || number FROM numbers(1000);
SYSTEM SYNC REPLICA compact2;
SELECT count(), sum(k), uniqExact(s) FROM compact2;
SELECT table, part_type, part_storage_type, rows FROM system.parts
WHERE database = currentDatabase() AND table LIKE 'compact%' AND active ORDER BY table;

SELECT 'packed parts are merged into one with full storage';
CREATE TABLE growing (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/growing', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 100000, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0, enable_block_number_column = 0, enable_block_offset_column = 0,
    ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO growing SELECT number FROM numbers(5000);
INSERT INTO growing SELECT number FROM numbers(5000);
INSERT INTO growing SELECT number FROM numbers(5000);
SELECT name, part_storage_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 'growing' AND active ORDER BY name;
OPTIMIZE TABLE growing PARTITION tuple() SETTINGS optimize_throw_if_noop = 1;
SELECT name, part_storage_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 'growing' AND active ORDER BY name;
SELECT count(), sum(k) FROM growing;
-- The data and the marks of the column, the primary index and the manifest.
SELECT extract(value, 'storage: (\\w+)'), extract(value, 'own blobs: (\\d+)') FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/growing/parts';
