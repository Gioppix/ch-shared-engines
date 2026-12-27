-- One `ALTER` after which a name in a TTL, a projection or an index means another column is refused. The parts would keep what was calculated
-- from the old column: the TTL deleted all rows, and queries returned the old values or missed rows.

SET mutations_sync = 2;

CREATE TABLE t
(
    k UInt64,
    expires DateTime,
    expires_v DateTime,
    v UInt64 TTL expires_v + INTERVAL 1 DAY,
    part Tuple(x DateTime),
    `whole.x` DateTime,
    d DateTime,
    unused UInt64
)
ENGINE = MergeTree ORDER BY k TTL expires + INTERVAL 1 DAY, part.x + INTERVAL 1 DAY DELETE WHERE v > 5, `whole.x` + INTERVAL 1 DAY DELETE WHERE v > 6
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
SYSTEM STOP TTL MERGES t;
INSERT INTO t SELECT number, now() - INTERVAL 10 DAY, now() - INTERVAL 10 DAY, number, tuple(now() - INTERVAL 10 DAY), now() - INTERVAL 10 DAY, now() + INTERVAL 1 YEAR, 7 FROM numbers(10);

ALTER TABLE t DROP COLUMN expires, ADD COLUMN expires DateTime DEFAULT now() + INTERVAL 1 YEAR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN expires, RENAME COLUMN d TO expires; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN expires_v, MODIFY COLUMN unused UInt32, RENAME COLUMN d TO expires_v; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The TTL follows the rename, and then the column is dropped.
ALTER TABLE t RENAME COLUMN expires TO later, DROP COLUMN later, ADD COLUMN later DateTime DEFAULT now() + INTERVAL 1 YEAR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- A part of a column becomes a column of its own, and the other way around.
ALTER TABLE t DROP COLUMN part, ADD COLUMN `part.x` DateTime DEFAULT d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN `whole.x`, ADD COLUMN whole Tuple(x DateTime) DEFAULT tuple(d); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The rename of the whole column leaves the name of the part in the TTL.
ALTER TABLE t RENAME COLUMN part TO c, ADD COLUMN `part.x` DateTime DEFAULT d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN part TO c, ADD COLUMN part Tuple(x DateTime) DEFAULT tuple(d); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `part.x` DateTime DEFAULT d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- Nothing uses the column.
ALTER TABLE t DROP COLUMN unused, ADD COLUMN unused UInt64 DEFAULT 8;
SELECT 'TTL', count(), sum(unused) FROM t;
DROP TABLE t;

CREATE TABLE t
(
    k UInt64,
    projected UInt64,
    projected_alias UInt64 ALIAS k + 1,
    indexed UInt64,
    indexed_alias UInt64 ALIAS k + 1,
    indexed_part Tuple(x UInt64),
    `n.x` Array(UInt64),
    other_part Tuple(x UInt64),
    u UInt64,
    PROJECTION p (SELECT k, projected, projected_alias, `n.x` ORDER BY projected),
    INDEX i indexed TYPE minmax GRANULARITY 1,
    INDEX i_alias indexed_alias TYPE minmax GRANULARITY 1,
    INDEX i_part indexed_part.x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t (k, projected, indexed, u) SELECT number, number, number, 7 FROM numbers(10);

ALTER TABLE t DROP COLUMN projected, ADD COLUMN projected UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN projected, RENAME COLUMN u TO projected; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN projected_alias, ADD COLUMN projected_alias UInt64 ALIAS u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.x` Array(UInt64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed, RENAME COLUMN u TO indexed; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed, ADD COLUMN indexed UInt64 ALIAS u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed_alias, ADD COLUMN indexed_alias UInt64 ALIAS u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed_part, RENAME COLUMN other_part TO indexed_part; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The index is not read for a part without the column.
ALTER TABLE t DROP COLUMN indexed, ADD COLUMN indexed UInt64 DEFAULT 8;
SELECT 'index', count() FROM t WHERE indexed = 8;
-- The same statement drops the index and the projection too.
ALTER TABLE t DROP INDEX i, DROP PROJECTION p, DROP COLUMN indexed, DROP COLUMN projected, RENAME COLUMN u TO indexed, ADD COLUMN projected UInt64 DEFAULT 9,
    ADD INDEX i indexed TYPE minmax GRANULARITY 1, ADD PROJECTION p (SELECT k, projected ORDER BY projected);
SELECT 'index and projection', count() FROM t WHERE indexed = 7 AND projected = 9;
DROP TABLE t;

-- An index that a setting creates has the name of its column and does not follow a rename.
CREATE TABLE t (k UInt64, a UInt64, u UInt64) ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, add_minmax_index_for_numeric_columns = 1;
INSERT INTO t SELECT number, number, 7 FROM numbers(10);
ALTER TABLE t DROP COLUMN a, RENAME COLUMN u TO a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN a TO z, RENAME COLUMN u TO a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN a TO z, ADD COLUMN a UInt64 DEFAULT 8;
SELECT 'automatic index', count() FROM t WHERE a = 8 AND z = 5;
DROP TABLE t;
