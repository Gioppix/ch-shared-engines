-- Tags: no-fasttest
-- no-fasttest: needs the `Redis` engine

-- An ALTER writes the definition of the table again. PRIMARY KEY has to stay in it, although the engine has no primary key in its metadata.
-- No server is needed for that.
CREATE TABLE r (k String, v String) ENGINE = Redis('127.0.0.1:1') PRIMARY KEY k;
ALTER TABLE r MODIFY COMMENT 'a comment';
DETACH TABLE r PERMANENTLY;
ATTACH TABLE r;
SELECT position(create_table_query, 'PRIMARY KEY k') > 0, comment FROM system.tables WHERE database = currentDatabase() AND name = 'r';
DROP TABLE r;
