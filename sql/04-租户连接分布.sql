-- 在两端的业务租户分别查询。优先使用客户端 IP，HOST 回退项可能是 ODP。
-- IPv4/主机名或加方括号的 IPv6 可去掉临时端口。保留其他形式的 IPv6 原文。
SELECT tenant_name, db_user, db_name, address_source, client_address, command_type, COUNT(*) AS session_count
FROM (
  SELECT `TENANT` AS tenant_name, `USER` AS db_user, `DB` AS db_name, `COMMAND` AS command_type,
         CASE WHEN NULLIF(TRIM(USER_CLIENT_IP), '') IS NOT NULL THEN 'USER_CLIENT_IP'
              ELSE 'HOST (peer)' END AS address_source,
         CASE WHEN NULLIF(TRIM(USER_CLIENT_IP), '') IS NOT NULL THEN TRIM(USER_CLIENT_IP)
              WHEN LEFT(`HOST`, 1) = '[' AND LOCATE(']:', `HOST`) > 1
                   THEN SUBSTRING(`HOST`, 2, LOCATE(']:', `HOST`) - 2)
              WHEN `HOST` REGEXP '^[^:]+:[0-9]+$' THEN SUBSTRING_INDEX(`HOST`, ':', 1)
              ELSE `HOST` END AS client_address
  FROM oceanbase.GV$OB_PROCESSLIST
) AS sessions
GROUP BY tenant_name, db_user, db_name, address_source, client_address, command_type
ORDER BY tenant_name, db_user, db_name, address_source, client_address, command_type;
-- 会话数量和节点 IP 可能由多个组件共享。用容器连接、受控请求、审计和任务日志交叉验证。
