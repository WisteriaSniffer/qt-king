-- 只读。在两端各运行一次，核对字符集设置和中文是否能正确读写。本文件必须按 UTF-8 保存和传输。
-- 用法里的客户端要显式加 --default-character-set=utf8mb4；不加而区域设置又不是 UTF-8 时，第 1 项会不通过。
SELECT '1 本次会话的字符集，以及一个中文字面量的往返（期望 utf8mb4、4 个字符、十六进制 E4B8ADE69687E6B58BE8AF95）' AS item;
SELECT @@character_set_client AS client, @@character_set_connection AS connection, @@character_set_results AS results,
       CHAR_LENGTH('中文测试') AS chars, HEX('中文测试') AS hex_bytes;

SELECT '2 租户级默认字符集和排序规则（两端应一致）' AS item;
SHOW GLOBAL VARIABLES WHERE Variable_name IN
  ('character_set_server', 'collation_server', 'character_set_database', 'collation_database',
   'character_set_client', 'character_set_connection', 'character_set_results', 'collation_connection');

SELECT '3 各业务库的默认字符集（两端应一致）' AS item;
SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA
WHERE SCHEMA_NAME NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
ORDER BY SCHEMA_NAME;

SELECT '4 字符集或排序规则与库默认不同的列（期望没有；有的话逐个确认企业版一致）' AS item;
SELECT c.TABLE_SCHEMA, c.CHARACTER_SET_NAME, c.COLLATION_NAME, COUNT(*) AS column_count
FROM information_schema.COLUMNS c JOIN information_schema.SCHEMATA s ON s.SCHEMA_NAME = c.TABLE_SCHEMA
WHERE c.TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
  AND c.CHARACTER_SET_NAME IS NOT NULL
  AND (c.CHARACTER_SET_NAME <> s.DEFAULT_CHARACTER_SET_NAME OR c.COLLATION_NAME <> s.DEFAULT_COLLATION_NAME)
GROUP BY c.TABLE_SCHEMA, c.CHARACTER_SET_NAME, c.COLLATION_NAME;

SELECT '5 表定义里含非 ASCII 字符（多为中文默认值或注释）的表数，以及一个可用来试读的例子' AS item;
SELECT COUNT(DISTINCT TABLE_SCHEMA, TABLE_NAME) AS tables_with_non_ascii_definition
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
  AND (LENGTH(COLUMN_COMMENT) <> CHAR_LENGTH(COLUMN_COMMENT) OR LENGTH(COLUMN_DEFAULT) <> CHAR_LENGTH(COLUMN_DEFAULT));
SELECT CONCAT('SHOW CREATE TABLE `', TABLE_SCHEMA, '`.`', TABLE_NAME, '`;') AS try_this
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
  AND (LENGTH(COLUMN_COMMENT) <> CHAR_LENGTH(COLUMN_COMMENT) OR LENGTH(COLUMN_DEFAULT) <> CHAR_LENGTH(COLUMN_DEFAULT))
ORDER BY TABLE_SCHEMA, TABLE_NAME LIMIT 1;
