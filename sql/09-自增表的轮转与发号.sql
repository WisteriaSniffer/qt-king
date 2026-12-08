-- 只读，只查元数据和统计信息，不扫描业务表。在 CE 上运行。
-- 用途：切回 CE 时，工具要把 CE 的自增下一值上调到不低于企业版期间发过的编号。
-- 企业版上被改名、清空、删除或做过别的 DDL 的表，发号历史不完整，切回时要单独处理。
-- 这三段查询回答：本环境哪些自增表会遇到这种情况、哪些自增表平时在发号、哪些编号被别的表引用。

-- 1. 最近 30 天每天有多少张自增表发生过 DDL。第 5 列是其中当天新建的表数。
--    每晚都出现的库是产品按天轮转的表；隔几天出现一批的是规则、模板更新或产品升级。
SELECT 'DDL', o.OWNER, DATE(o.LAST_DDL_TIME), COUNT(*), SUM(o.CREATED = o.LAST_DDL_TIME), MIN(o.OBJECT_NAME), MAX(o.OBJECT_NAME)
FROM oceanbase.DBA_OBJECTS o
JOIN (SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS WHERE EXTRA LIKE '%auto_increment%') a
  ON a.TABLE_SCHEMA = o.OWNER AND a.TABLE_NAME = o.OBJECT_NAME
WHERE o.OBJECT_TYPE = 'TABLE' AND o.LAST_DDL_TIME > NOW() - INTERVAL 30 DAY
  AND o.OWNER NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
GROUP BY o.OWNER, DATE(o.LAST_DDL_TIME)
ORDER BY 3 DESC, 2;

-- 2. 统计信息里有插入记录的自增表，最近有改动的排在前面。企业版期间编号会往前走的就是这些表。
--    数字是上次收集统计信息以来的累计值，只用来区分“在写”和“不写”。
SELECT 'INSERTS', m.TABLE_OWNER, m.TABLE_NAME, SUM(m.INSERTS), SUM(m.DELETES), MAX(m.TIMESTAMP)
FROM oceanbase.DBA_TAB_MODIFICATIONS m
JOIN (SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS WHERE EXTRA LIKE '%auto_increment%') a
  ON a.TABLE_SCHEMA = m.TABLE_OWNER AND a.TABLE_NAME = m.TABLE_NAME
WHERE m.TABLE_OWNER NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
GROUP BY m.TABLE_OWNER, m.TABLE_NAME
HAVING SUM(m.INSERTS) > 0
ORDER BY 6 DESC, 4 DESC;

-- 3. 名字像“引用某个编号”的整数列，以及这样的列有多少个。出现次数多的是被别的表引用的实体编号。
--    这只是按列名估计。编号有没有被数据库之外的系统保存，要另外核对。
SELECT 'REFERENCE', LOWER(COLUMN_NAME), COUNT(*), COUNT(DISTINCT TABLE_SCHEMA, TABLE_NAME)
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
  AND DATA_TYPE IN ('tinyint', 'smallint', 'mediumint', 'int', 'bigint')
  AND EXTRA NOT LIKE '%auto_increment%'
  AND COLUMN_NAME REGEXP '(_|[a-z])id$'
GROUP BY LOWER(COLUMN_NAME)
HAVING COUNT(*) >= 3
ORDER BY 3 DESC;
