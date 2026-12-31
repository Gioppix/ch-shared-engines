-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

SET insert_keeper_fault_injection_probability = 0;

SELECT '-- one replica reads what the other one has inserted';
-- Each part is one object, and the tables have no recovery, because the merge gate compares the number of objects.
CREATE TABLE r1 (p UInt8, k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T';
CREATE TABLE r2 (p UInt8, k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '2') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T';
INSERT INTO r1 SELECT number % 3, number, toString(number) FROM numbers(1000);
SYSTEM SYNC REPLICA r2;
SELECT p, count(), sum(k), sum(cityHash64(v)) = (SELECT sum(cityHash64(toString(number))) FROM numbers(1000) WHERE number % 3 = p) FROM r2 GROUP BY p ORDER BY p;
SELECT v FROM r2 WHERE k = 500;
SELECT count() FROM r2;
SELECT count() FROM r2 WHERE p = 1;

SELECT '-- both replicas insert, and each one reads its own rows at once';
INSERT INTO r2 VALUES (0, 5000, 'from r2');
SELECT count(), max(k) FROM r2;
INSERT INTO r1 VALUES (0, 6000, 'from r1');
SELECT count(), max(k) FROM r1;

SELECT '-- the other replica reads them without a sync';
SELECT count(), max(k) FROM r2 SETTINGS select_sequential_consistency = 1;
INSERT INTO r2 VALUES (1, 7000, 'from r2');
SELECT count() FROM r1 SETTINGS select_sequential_consistency = 1;

SELECT '-- the parts of both are the same objects';
SELECT name, rows, uniqExact(table), uniqExact(hash_of_all_files), uniqExact(bytes_on_disk), any(part_storage_type)
FROM system.parts WHERE database = currentDatabase() AND active GROUP BY ALL ORDER BY name;
SELECT table, total_rows, total_bytes > 0 FROM system.tables WHERE database = currentDatabase() ORDER BY name;
SELECT table, is_readonly, queue_size, log_pointer FROM system.replicas WHERE database = currentDatabase() ORDER BY table;

SELECT '-- a replica that joins later, and one that starts again';
CREATE TABLE r3 ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '3') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
SELECT count(), sum(k) FROM r3;
DETACH TABLE r1;
ATTACH TABLE r1;
SELECT count(), sum(k) FROM r1;
INSERT INTO r1 VALUES (2, 8000, 'after the start');
SYSTEM SYNC REPLICA r3;
SELECT count(), sum(k) FROM r3;

SELECT '-- a replica that is dropped takes nothing with it';
DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
SELECT count(), sum(k) FROM r3;

SELECT '-- many parts, and several of one insert';
CREATE TABLE many (k UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/many', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
INSERT INTO many SELECT number, toString(number) FROM numbers(3000) SETTINGS max_block_size = 100, max_insert_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0, max_insert_threads = 4;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'many' AND active;
DETACH TABLE many;
ATTACH TABLE many;
SELECT count(), sum(k), uniqExact(s) FROM many;
SELECT count(), max(min_block_number), max(min_block_number = max_block_number) FROM system.parts WHERE database = currentDatabase() AND table = 'many' AND active;

SELECT '-- engines that combine rows';
CREATE TABLE replacing1 (k UInt64, ver UInt64, v String) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/replacing', '1', ver) ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
CREATE TABLE replacing2 (k UInt64, ver UInt64, v String) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/replacing', '2', ver) ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
INSERT INTO replacing1 SETTINGS optimize_on_insert = 1 VALUES (1, 1, 'old') (1, 2, 'new') (2, 1, 'only');
INSERT INTO replacing2 VALUES (2, 2, 'newer');
SELECT * FROM replacing1 FINAL ORDER BY k SETTINGS select_sequential_consistency = 1;
SELECT count() FROM replacing2 SETTINGS select_sequential_consistency = 1;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'replacing1' AND active ORDER BY name;

CREATE TABLE summing1 (k UInt64, a UInt64) ENGINE = SharedSummingMergeTree('/clickhouse/tables/{database}/summing', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
CREATE TABLE summing2 (k UInt64, a UInt64) ENGINE = SharedSummingMergeTree('/clickhouse/tables/{database}/summing', '2') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
INSERT INTO summing1 VALUES (1, 10) (2, 20);
INSERT INTO summing2 VALUES (1, 5);
SELECT * FROM summing2 FINAL ORDER BY k SETTINGS select_sequential_consistency = 1;

SELECT '-- what else a part can contain';
CREATE TABLE rich1
(
    d DateTime('UTC'),
    k UInt64,
    n Nullable(String),
    l LowCardinality(String),
    a Array(Tuple(x UInt8, y String)),
    j JSON,
    zeros UInt64,
    INDEX i k TYPE minmax,
    PROJECTION by_l (SELECT l, count(), sum(k) GROUP BY l)
)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/rich', '1') PARTITION BY (toYYYYMM(d), k % 2) ORDER BY k
TTL d + INTERVAL 100 YEAR
SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_wide_part = 1, min_rows_for_wide_part = 1, min_bytes_for_full_part_storage = '1T';
CREATE TABLE rich2 AS rich1 ENGINE = SharedMergeTree('/clickhouse/tables/{database}/rich', '2') PARTITION BY (toYYYYMM(d), k % 2) ORDER BY k
TTL d + INTERVAL 100 YEAR
SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0;
INSERT INTO rich1 SELECT '2026-01-01 00:00:00'::DateTime('UTC') + number * 86400, number, if(number % 3 = 0, NULL, toString(number)), toString(number % 5),
    [(number % 7, toString(number))], format('{{"a": {}, "b{}": "x"}}', number, number % 2), number = 77 FROM numbers(100);
SYSTEM SYNC REPLICA rich2;
SELECT count(), sum(k), count(n), uniqExact(l), sum(a[1].1), sum(j.a::UInt64), sum(zeros) FROM rich2;
SELECT l, count(), sum(k) FROM rich2 GROUP BY l ORDER BY l SETTINGS force_optimize_projection = 1;
SELECT partition, sum(rows), any(part_type), any(part_storage_type) FROM system.parts WHERE database = currentDatabase() AND table = 'rich2' AND active GROUP BY partition ORDER BY partition;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM rich1 ORDER BY k)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM rich2 ORDER BY k));
CHECK TABLE rich2 SETTINGS check_query_single_value_result = 1;
