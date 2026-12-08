-- 只读，不访问任何业务表。同一份表达式在 CE 和企业版各跑一次，比较两个版本把数值、时间、位串转成文本的写法。
-- 停服后的严格对账逐字节比较精确类型的列；这里能看出哪些类型在两个版本之间写法不同、不能那样比。
SELECT 'double 0.1',          HEX(CAST(0.1e0 AS BINARY));
SELECT 'double 1/3',          HEX(CAST(1e0/3 AS BINARY));
SELECT 'double 123456.7',     HEX(CAST(123456.7e0 AS BINARY));
SELECT 'double 1.5e-7',       HEX(CAST(1.5e-7 AS BINARY));
SELECT 'double 1e15',         HEX(CAST(1e15 AS BINARY));
SELECT 'double 1e16',         HEX(CAST(1e16 AS BINARY));
SELECT 'double -0.0',         HEX(CAST(-0.0e0 AS BINARY));
SELECT 'float 0.1',           HEX(CAST(CAST(0.1 AS FLOAT) AS BINARY));
SELECT 'float 1/3',           HEX(CAST(CAST(1e0/3 AS FLOAT) AS BINARY));
SELECT 'float 123456.7',      HEX(CAST(CAST(123456.7 AS FLOAT) AS BINARY));
SELECT 'float 16777217',      HEX(CAST(CAST(16777217 AS FLOAT) AS BINARY));
-- 单精度的文本只有 6 位有效数字（16777217 显示为 16777200），按文本复制会丢精度。同步时一律先转成双精度，下面三项核对这种写法。
SELECT 'float as double 0.1',         HEX(CAST(CAST(CAST(0.1 AS FLOAT) AS DOUBLE) AS BINARY));
SELECT 'float as double 16777217',    HEX(CAST(CAST(CAST(16777217 AS FLOAT) AS DOUBLE) AS BINARY));
SELECT 'float as double 1234567.891', HEX(CAST(CAST(CAST(1234567.891 AS FLOAT) AS DOUBLE) AS BINARY));
SELECT 'decimal 1.50',        HEX(CAST(1.50 AS BINARY));
SELECT 'int -42',             HEX(CAST(-42 AS BINARY));
SELECT 'bit 101',             HEX(CAST(b'101' AS BINARY));
SELECT 'datetime(6)',         HEX(CAST(TIMESTAMP'2026-01-02 03:04:05.123456' AS BINARY));
SELECT 'date',                HEX(CAST(DATE'2026-01-02' AS BINARY));
SELECT 'time',                HEX(CAST(TIME'03:04:05' AS BINARY));
SELECT 'sum of floats',       SUM(v), MIN(v), MAX(v), COUNT(v) FROM (SELECT CAST(0.1 AS FLOAT) AS v UNION ALL SELECT CAST(0.2 AS FLOAT) UNION ALL SELECT CAST(NULL AS FLOAT)) t;
SELECT 'column type spelling', COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = 'mysql' AND TABLE_NAME = 'user' ORDER BY ORDINAL_POSITION LIMIT 8;
