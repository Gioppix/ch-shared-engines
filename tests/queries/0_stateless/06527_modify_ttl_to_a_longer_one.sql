-- The rows of a part have expired by the old TTL, but nothing has deleted them yet. The mutation that calculates a longer TTL has to keep them.
-- It decided by the old bounds that are stored in the part.

DROP TABLE IF EXISTS t_rows;
DROP TABLE IF EXISTS t_where;
DROP TABLE IF EXISTS t_column;

CREATE TABLE t_rows (d DateTime, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY;
CREATE TABLE t_where (d DateTime, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY DELETE WHERE v = 7;
CREATE TABLE t_column (d DateTime, k UInt64, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY k;
SYSTEM STOP TTL MERGES t_rows;
SYSTEM STOP TTL MERGES t_where;
SYSTEM STOP TTL MERGES t_column;

INSERT INTO t_rows SELECT now() - INTERVAL 10 DAY, number, 7 FROM numbers(5);
INSERT INTO t_where SELECT now() - INTERVAL 10 DAY, number, 7 FROM numbers(5);
INSERT INTO t_column SELECT now() - INTERVAL 10 DAY, number, 7 FROM numbers(5);

ALTER TABLE t_rows MODIFY TTL d + INTERVAL 10 YEAR SETTINGS mutations_sync = 2;
ALTER TABLE t_where MODIFY TTL d + INTERVAL 10 YEAR DELETE WHERE v = 7 SETTINGS mutations_sync = 2;
ALTER TABLE t_column MODIFY COLUMN v UInt64 TTL d + INTERVAL 10 YEAR SETTINGS mutations_sync = 2;
SELECT 'longer', (SELECT count() FROM t_rows), (SELECT count() FROM t_where), (SELECT sum(v) FROM t_column);
SELECT table, delete_ttl_info_max > now() FROM system.parts WHERE database = currentDatabase() AND table = 't_rows' AND active;

-- What has expired by the new one is deleted.
INSERT INTO t_rows SELECT now(), 100 + number, 7 FROM numbers(3);
ALTER TABLE t_rows MODIFY TTL d + INTERVAL 5 DAY SETTINGS mutations_sync = 2;
ALTER TABLE t_where MODIFY TTL d + INTERVAL 5 DAY DELETE WHERE k < 2 SETTINGS mutations_sync = 2;
ALTER TABLE t_column MODIFY COLUMN v UInt64 TTL d + INTERVAL 5 DAY SETTINGS mutations_sync = 2;
SELECT 'shorter', (SELECT count() FROM t_rows), (SELECT count() FROM t_where), (SELECT sum(v) FROM t_column);

DROP TABLE t_rows;
DROP TABLE t_where;
DROP TABLE t_column;
