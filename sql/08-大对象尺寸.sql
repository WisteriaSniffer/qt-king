-- 只读。在 CE 上运行，生成“每个大对象列的行数、最大长度、总长度”的查询语句；再执行生成的语句。
-- 用途：企业版的 max_allowed_packet 不能小于最大的单个值，否则这些行导不进去。
-- 用法：先用 -N -B --raw 把本文件的输出存成一个脚本，再用 -N -B 执行那个脚本，按第 4 列从大到小看。
-- 生成的语句会全表扫描含大对象的表，在业务低峰期执行。
SELECT CONCAT('SELECT ''', TABLE_SCHEMA, '.', TABLE_NAME, '.', COLUMN_NAME, ''', ''', COLUMN_TYPE, ''', COUNT(*), ',
              'IFNULL(MAX(LENGTH(`', COLUMN_NAME, '`)), 0), IFNULL(SUM(LENGTH(`', COLUMN_NAME, '`)), 0) FROM `',
              TABLE_SCHEMA, '`.`', TABLE_NAME, '`;')
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
  AND DATA_TYPE IN ('tinyblob', 'blob', 'mediumblob', 'longblob', 'tinytext', 'text', 'mediumtext', 'longtext', 'varbinary')
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION;
