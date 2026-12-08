-- 只读。在源或目标 MySQL 兼容业务租户运行。可见范围取决于当前账号。
SELECT OB_VERSION() AS oceanbase_version, CURRENT_USER() AS authenticated_user,
       DATABASE() AS default_database;
SHOW VARIABLES LIKE 'ob_compatibility_mode';
SHOW VARIABLES LIKE 'lower_case_table_names';
SHOW VARIABLES LIKE 'sql_mode';
SHOW VARIABLES LIKE 'time_zone';
SHOW GLOBAL VARIABLES WHERE Variable_name IN
  ('lower_case_table_names','character_set_server','collation_server','time_zone','sql_mode',
   'tx_isolation','transaction_isolation','max_allowed_packet','ob_query_timeout',
   'ob_trx_timeout','auto_increment_increment','auto_increment_offset');
SHOW SESSION VARIABLES WHERE Variable_name IN
  ('character_set_connection','collation_connection','time_zone','sql_mode','tx_isolation',
   'transaction_isolation','ob_query_timeout','ob_trx_timeout');
SHOW GLOBAL VARIABLES LIKE 'binlog_row_image';
SHOW SESSION VARIABLES LIKE 'binlog_row_image';

SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME
FROM information_schema.SCHEMATA
WHERE SCHEMA_NAME NOT IN ('oceanbase','information_schema','mysql','sys','performance_schema')
ORDER BY BINARY SCHEMA_NAME;

SELECT TABLE_SCHEMA, TABLE_TYPE, COUNT(*) AS object_count
FROM information_schema.TABLES
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema')
GROUP BY TABLE_SCHEMA, TABLE_TYPE
ORDER BY TABLE_SCHEMA, TABLE_TYPE;
