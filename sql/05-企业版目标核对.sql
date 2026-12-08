-- 只读。用准备给刷新任务使用的账号登录企业版业务租户后运行，核对它能否作为刷新和切换的目标。
-- 唯一的 SET 只影响本次会话，用来确认刷新脚本清空业务库前的那条语句在这个版本上可用。
SELECT '1 身份：版本、发行版标识、登录账号、租户' AS item;
SELECT OB_VERSION() AS ob_version, VERSION() AS edition_string, CURRENT_USER() AS login,
       (SELECT TENANT_NAME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER') AS tenant;

SELECT '2 需要与 CE 对齐的租户变量' AS item;
SHOW GLOBAL VARIABLES WHERE Variable_name IN
  ('lower_case_table_names', 'character_set_server', 'collation_server', 'time_zone', 'sql_mode', 'tx_isolation',
   'max_allowed_packet', 'ob_query_timeout', 'ob_trx_timeout', 'ob_trx_idle_timeout',
   'auto_increment_increment', 'auto_increment_offset', 'auto_increment_cache_size',
   'recyclebin', 'ob_tcp_invited_nodes', 'explicit_defaults_for_timestamp');

SELECT '3 租户资源：内存、日志盘和已用量（每晚整库重灌会写入大量日志）' AS item;
SELECT SVR_IP, ZONE, MAX_CPU, ROUND(MEMORY_SIZE / 1073741824, 1) AS mem_gb,
       ROUND(LOG_DISK_SIZE / 1073741824, 1) AS log_disk_gb, ROUND(LOG_DISK_IN_USE / 1073741824, 2) AS log_in_use_gb,
       ROUND(DATA_DISK_IN_USE / 1073741824, 2) AS data_in_use_gb
FROM oceanbase.GV$OB_UNITS;
SELECT TENANT_NAME, LOG_MODE, LOCALITY FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER';

SELECT '4 已有的业务库和表（刷新会删除并重建清单里的库）' AS item;
SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA
WHERE SCHEMA_NAME NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
ORDER BY SCHEMA_NAME;
SELECT TABLE_SCHEMA, COUNT(*) AS tables FROM information_schema.TABLES
WHERE TABLE_SCHEMA NOT IN ('oceanbase', 'information_schema', 'mysql', 'sys', 'performance_schema', '__public', '__recyclebin')
GROUP BY TABLE_SCHEMA ORDER BY TABLE_SCHEMA;

SELECT '5 账号和权限（刷新账号要能建库、删库；应用账号可以另建）' AS item;
SELECT user, host, account_locked FROM mysql.user ORDER BY user;
SHOW GRANTS;

SELECT '6 会话视图：切换前靠它确认业务库上没有连接' AS item;
SELECT `USER`, `DB`, COUNT(*) AS sessions FROM oceanbase.GV$OB_PROCESSLIST GROUP BY `USER`, `DB`;

SELECT '7 刷新脚本清空业务库前执行的会话级语句' AS item;
SET SESSION recyclebin = OFF;
SELECT @@SESSION.recyclebin AS session_recyclebin;
