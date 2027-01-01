-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

SET enable_subcolumn_codecs = 1;
SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE t1 (id UInt64, payload Tuple(value Float64, meta Tuple(seq UInt64, score Float32)))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/codecs', '1') ORDER BY id SETTINGS storage_policy = 's3_cache';
CREATE TABLE t2 (id UInt64, payload Tuple(value Float64, meta Tuple(seq UInt64, score Float32)))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/codecs', '2') ORDER BY id SETTINGS storage_policy = 's3_cache';

-- This codec exists for the type of the subcolumn, but not for the other ones of the column.
ALTER TABLE t1 MODIFY COLUMN payload.meta.seq CODEC(T64, LZ4) SETTINGS alter_sync = 2;
ALTER TABLE t1 MODIFY COLUMN payload.value CODEC(Gorilla, ZSTD(1)) SETTINGS alter_sync = 2;
SELECT table, subcolumn_codecs FROM system.columns WHERE database = currentDatabase() AND name = 'payload' ORDER BY table;

-- Not for this type.
ALTER TABLE t1 MODIFY COLUMN payload.meta.score CODEC(T64); -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

ALTER TABLE t1 MODIFY COLUMN payload.meta.seq REMOVE CODEC SETTINGS alter_sync = 2;
ALTER TABLE t1 MODIFY COLUMN payload.meta.seq REMOVE CODEC; -- { serverError BAD_ARGUMENTS }
SELECT table, subcolumn_codecs FROM system.columns WHERE database = currentDatabase() AND name = 'payload' ORDER BY table;

INSERT INTO t1 SELECT number, (number / 7, (number, number / 3)) FROM numbers(100);
DETACH TABLE t2;
ATTACH TABLE t2;
SELECT subcolumn_codecs FROM system.columns WHERE database = currentDatabase() AND table = 't2' AND name = 'payload';
SYSTEM SYNC REPLICA t2;
SELECT count(), sum(payload.meta.seq) FROM t2;
