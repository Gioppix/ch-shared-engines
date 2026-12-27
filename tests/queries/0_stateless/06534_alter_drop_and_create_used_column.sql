-- One `ALTER` that drops a column and creates another one with the same name is refused if a TTL, a projection or an index uses the name. The
-- parts would keep what was calculated from the old column: the TTL deleted all rows, and queries returned the old values.

DROP TABLE IF EXISTS t;
CREATE TABLE t
(
    k UInt64,
    unused UInt64,
    expires DateTime,
    expires_v DateTime,
    projected UInt64,
    indexed UInt64,
    `tuple` Tuple(x UInt64, y UInt64),
    u_tuple Tuple(x UInt64, y UInt64) DEFAULT (7, 7),
    aliased UInt64 ALIAS unused + 1,
    `n.x` Array(UInt64),
    `n.y` Array(UInt64),
    v UInt64 TTL expires_v + INTERVAL 1 DAY,
    own DateTime TTL own + INTERVAL 1 DAY,
    d DateTime,
    u UInt64,
    u2 UInt64 DEFAULT 8,
    PROJECTION p (SELECT k, projected, `n.x` ORDER BY projected),
    INDEX i indexed TYPE minmax GRANULARITY 1,
    INDEX i_tuple `tuple`.x TYPE minmax GRANULARITY 1,
    INDEX i_alias aliased TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k TTL expires + INTERVAL 1 DAY
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_temporal_columns = 0;

SYSTEM STOP TTL MERGES t;
INSERT INTO t (k, unused, expires, expires_v, projected, indexed, `tuple`, `n.x`, `n.y`, v, own, d, u)
SELECT number, number, now() - INTERVAL 10 DAY, now() - INTERVAL 10 DAY, number, number, (number, number), [number], [number], number, now(), now() + INTERVAL 1 YEAR, 7 FROM numbers(10);

SET mutations_sync = 2;

ALTER TABLE t DROP COLUMN expires, ADD COLUMN expires DateTime DEFAULT now() + INTERVAL 1 YEAR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN expires, RENAME COLUMN d TO expires; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN expires_v, ADD COLUMN expires_v DateTime DEFAULT now() + INTERVAL 1 YEAR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN expires_v, RENAME COLUMN d TO expires_v; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN projected, ADD COLUMN projected UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN projected, RENAME COLUMN u TO projected; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed, RENAME COLUMN u TO indexed; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- With another command in between.
ALTER TABLE t DROP COLUMN indexed, MODIFY COLUMN d DateTime64(3), RENAME COLUMN u TO indexed; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- An index over a part of the column, one over an `ALIAS`, and a projection with a column of a `Nested` that is dropped as a whole.
ALTER TABLE t DROP COLUMN `tuple`, RENAME COLUMN u_tuple TO `tuple`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN aliased, ADD COLUMN aliased UInt64 ALIAS u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN indexed, ADD COLUMN indexed UInt64 ALIAS u; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN n, ADD COLUMN `n.x` Array(UInt64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The TTL follows the rename, and then the column is dropped.
ALTER TABLE t RENAME COLUMN expires TO expires_later, DROP COLUMN expires_later, ADD COLUMN expires_later DateTime DEFAULT now() + INTERVAL 1 YEAR; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The name was a part of a column and becomes a column of its own.
ALTER TABLE t DROP COLUMN `tuple`, ADD COLUMN `tuple.x` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'nothing has changed', count(), sum(projected), sum(indexed), sum(aliased), sum(`tuple`.x), any(u) FROM t;

-- Allowed: nothing uses the column, only its own TTL does, an index does and the new column is not in the parts, or the same statement drops
-- the index and the projection as well.
ALTER TABLE t DROP COLUMN `n.y`, ADD COLUMN `n.y` Array(UInt64);
ALTER TABLE t DROP COLUMN own, ADD COLUMN own DateTime DEFAULT toDateTime('2100-01-01 00:00:00', 'UTC') TTL own + INTERVAL 1 DAY;
ALTER TABLE t DROP COLUMN indexed, ADD COLUMN indexed UInt64 DEFAULT 7;
SELECT 'added beside the index', count() FROM t WHERE indexed = 7;
ALTER TABLE t DROP INDEX i, DROP COLUMN indexed, RENAME COLUMN u2 TO indexed, ADD INDEX i indexed TYPE minmax GRANULARITY 1;
ALTER TABLE t DROP PROJECTION p, DROP COLUMN projected, RENAME COLUMN u TO projected, ADD PROJECTION p (SELECT k, projected ORDER BY projected);
ALTER TABLE t MATERIALIZE INDEX i, MATERIALIZE PROJECTION p;
SELECT 'indexed', count() FROM t WHERE indexed = 8;
SELECT 'projected', count() FROM t WHERE projected = 7 SETTINGS optimize_use_projections = 1;
SELECT 'own', countIf(own = toDateTime('2100-01-01 00:00:00', 'UTC')) FROM t;

DROP TABLE t;

-- The TTL uses a part of a column, and the new column has the name of the part, or the other way around.
CREATE TABLE t (k UInt64, a Tuple(x DateTime), `b.x` DateTime, y DateTime) ENGINE = MergeTree ORDER BY k TTL a.x + INTERVAL 1 DAY, `b.x` + INTERVAL 1 DAY DELETE WHERE k > 5
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, add_minmax_index_for_temporal_columns = 0;
SYSTEM STOP TTL MERGES t;
INSERT INTO t SELECT number, tuple(now() - INTERVAL 30 DAY), now() - INTERVAL 30 DAY, now() + INTERVAL 1 YEAR FROM numbers(10);
ALTER TABLE t DROP COLUMN a, ADD COLUMN `a.x` DateTime DEFAULT y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN `b.x`, ADD COLUMN b Tuple(x DateTime) DEFAULT tuple(y); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The rename of the whole column leaves the name of the part in the TTL.
ALTER TABLE t RENAME COLUMN a TO c, ADD COLUMN `a.x` DateTime DEFAULT y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN a TO c, ADD COLUMN a Tuple(x DateTime) DEFAULT tuple(y); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN `a.x` DateTime DEFAULT y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'a part of a column', count() FROM t;
DROP TABLE t;

-- A projection over an `ALIAS` reads its source, but its definition has the name of the `ALIAS`.
CREATE TABLE t (k UInt64, b UInt64, stored UInt64, a UInt64 ALIAS b, PROJECTION p (SELECT k, a, stored ORDER BY a)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number, number + 100, number + 100 FROM numbers(10);
ALTER TABLE t DROP COLUMN a, ADD COLUMN a UInt64 ALIAS k; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN stored, ADD COLUMN stored UInt64 ALIAS k; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP PROJECTION p, DROP COLUMN a, ADD COLUMN a UInt64 ALIAS k, ADD PROJECTION p (SELECT k, a ORDER BY a);
SELECT 'alias', count() FROM t WHERE a = 1;
DROP TABLE t;

-- The same for an index and for an `ALIAS` under it.
CREATE TABLE t (k UInt64, a Tuple(x UInt64), b Tuple(x UInt64), al UInt64 ALIAS b.x, y UInt64,
    INDEX i a.x TYPE minmax GRANULARITY 1, INDEX i_alias al TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t (k, a, b, y) SELECT number, tuple(number), tuple(number), 7 FROM numbers(10);
SELECT 'index over a part', count() FROM t WHERE a.x = 1 AND al = 1;
ALTER TABLE t RENAME COLUMN a TO c, ADD COLUMN a Tuple(x UInt64) DEFAULT tuple(y); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN b TO c, ADD COLUMN b Tuple(x UInt64) DEFAULT tuple(y); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

-- An index that the setting creates.
CREATE TABLE t (k UInt64, a UInt64, u UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, add_minmax_index_for_numeric_columns = 1, add_minmax_index_for_string_columns = 0;
INSERT INTO t SELECT number, number, 7, 's' FROM numbers(10);
ALTER TABLE t DROP COLUMN a, RENAME COLUMN u TO a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- It has the name of its column and does not follow a rename.
ALTER TABLE t RENAME COLUMN a TO z, RENAME COLUMN u TO a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN a TO z, ADD COLUMN a UInt64 DEFAULT 8;
SELECT count() FROM t WHERE a = 8 AND z = 5;
ALTER TABLE t DROP COLUMN a;
ALTER TABLE t RENAME COLUMN z TO a;
ALTER TABLE t DROP COLUMN s, ADD COLUMN s String DEFAULT 'new';
SELECT count(), sum(a), any(s) FROM t;
DROP TABLE t;
