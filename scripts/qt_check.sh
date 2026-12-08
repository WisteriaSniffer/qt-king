#!/usr/bin/env bash
# 检查这个环境的 qt-king 配置和运行状态是否正常，以及能不能开始一次切换：
# 程序和权限、到两端数据库和集群的连通、账号和口令、实施前检查、同步服务、切换要用的配置、备份空间、各业务出口的连通。
# 在管理机上以运行同步服务的账号执行。只读：不停任何组件，不改任何配置，不写数据库。
# 认证失败后停止本次试密，口令经环境变量交给客户端，不出现在命令行和输出里。
#
#   qt_check.sh [--home 目录] [--quick]
#
#   --home 目录   qt-king 的运行目录。脚本放在运行目录或它的 scripts/ 下时不用指定，否则默认 /data/king
#   --quick       跳过耗时的两项：会全表扫描的检查，以及从每个业务出口测到企业版入口的连通
#
# 退出码：0 全部通过；1 有不通过的项；2 用法或运行目录有问题。
set -u

# 运行目录的默认值，按顺序取：--home、环境变量 QT_KING_HOME、脚本所在的位置、/data/king。
# 脚本放在 <运行目录>/scripts/ 或 <运行目录>/ 下时，不用指定任何目录。
here="$(cd "$(dirname "$0")" 2>/dev/null && pwd)"
self="$here/$(basename "$0")"
if [ -n "${QT_KING_HOME:-}" ]; then
  home="$QT_KING_HOME"
elif [ -x "$here/qt-king" ]; then
  home="$here"
elif [ "$(basename "$here")" = "scripts" ] && [ -x "$here/../qt-king" ]; then
  home="$(cd "$here/.." && pwd)"
else
  home=/data/king
fi
quick=0
deployment=0
while [ $# -gt 0 ]; do
  case "$1" in
    --home) [ $# -ge 2 ] || { echo "--home 后面要跟目录" >&2; exit 2; }; home="$2"; shift 2 ;;
    --quick) quick=1; shift ;;
    --deployment) deployment=1; shift ;;
    -h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "不认识的参数：$1" >&2; exit 2 ;;
  esac
done

home="$(cd "$home" 2>/dev/null && pwd -P)" || { echo "无法进入运行目录" >&2; exit 2; }
bin="$home/qt-king"
guard() { python3 -B "$here/qt_guard.py" "$1" "$home" "${@:2}"; }
failed=0
cutover_failures=0
warned=0
missing=""

pass() { printf '[通过]   %s\n' "$*"; }
fail() { printf '[不通过] %s\n' "$*"; failed=$((failed + 1)); }
fail_cutover() { cutover_failures=$((cutover_failures + 1)); fail "$@"; }
note() { printf '[注意]   %s\n' "$*"; warned=$((warned + 1)); }
title() { printf '\n== %s\n' "$*"; }

# 一轮同步正在进行时，sync status 会把这一轮当成“最近一轮没有成功”，括号里的结束时间是空的。
# 这不是失败：等这一轮结束再看，每 5 秒看一次，最多等 5 分钟。结束时间不为空的才是真的没有成功。
sync_status() {
  local out code n=0
  while :; do
    out="$("$bin" sync status --home "$home" 2>&1)"; code=$?
    if [ "$code" != 0 ] && [ "$n" -lt "${QT_SYNC_WAIT_TRIES:-60}" ] && printf '%s\n' "$out" | grep -q '最近一轮没有成功（）'; then
      [ "$n" != 0 ] || echo "有一轮同步正在进行，等它结束再看（最多 5 分钟）" >&2
      n=$((n + 1)); sleep "${QT_SYNC_WAIT_STEP:-5}"; continue
    fi
    printf '%s\n' "$out"; return "$code"
  done
}

# Values arrive through a private pipe. They are never evaluated as shell input.
env_value() { local name="qt_cfg_$1"; printf '%s' "${!name-}"; }

# mode 路径：八进制权限。
mode() { stat -c '%a' "$1" 2>/dev/null || stat -f '%Lp' "$1" 2>/dev/null; }

cd "$home" 2>/dev/null || { echo "运行目录 $home 不存在或进不去" >&2; exit 2; }
printf 'qt-king 环境检查  %s  运行目录 %s\n' "$(date '+%F %T %z')" "$home"

title "一、运行目录和程序"
if [ -x "$bin" ]; then
  version="$("$bin" version 2>/dev/null | awk '{print $2}')"
  pass "程序 ${bin}，版本 ${version:-读不到}"
else
  fail "没有可执行的 $bin"
  echo; echo "结论：程序不在，后面的检查无法进行。"; exit 1
fi
[ "$(mode "$home")" = "700" ] && pass "运行目录的权限是 700" || fail "运行目录的权限是 $(mode "$home")，应为 700：chmod 700 $home"
if [ -f "$home/.env" ]; then
  [ "$(mode "$home/.env")" = "600" ] && pass ".env 的权限是 600" || fail ".env 的权限是 $(mode "$home/.env")，应为 600：chmod 600 $home/.env"
else
  fail "没有 $home/.env：先执行 ./qt-king init 再填写"
fi
loaded=0
while IFS= read -r -d '' key && IFS= read -r -d '' value; do
  if [ "$key" = "." ]; then loaded=1; break; fi
  printf -v "qt_cfg_$key" '%s' "$value"
done < <(guard config)
unset value
[ "$loaded" = 1 ] || { fail "无法安全读取 .env"; exit 1; }
case "$(guard build)" in
  bound) pass "本构建支持切出前核对本轮归档" ;;
  legacy) note "本构建由脚本绑定并在停服前重新验证 CE 归档" ;;
  *) fail "当前构建未确认具有回切修复，不能切换" ;;
esac

title "二、切换记录"
phase=""
reverse=""
record="$(guard record)" || { fail "state/cutover.json 不完整"; exit 1; }
if [ -n "$record" ]; then
  phase="$(printf '%s\n' "$record" | sed -n '1p')"
  reverse="$(printf '%s\n' "$record" | sed -n '2p')"
  case "$phase" in
    ee) note "青藤现在运行在企业版上（阶段 ee），这一轮的反向同步是 $reverse" ;;
    "") fail "state/cutover.json 存在，但读不出阶段，请核对这个文件" ;;
    *)  fail "有一轮切换停在阶段 $phase 没有做完。用切换脚本按原方向重新执行，它会从断点继续" ;;
  esac
else
  pass "没有进行中的切换记录"
fi

title "三、管理机到数据库和集群的连通"
# reach 主机 端口：只做一次 TCP 连接，不登录。
reach() { timeout 6 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$1" "$2" 2>/dev/null; }
ce_host="$(env_value CE_HOST)"; ce_port="$(env_value CE_PORT)"
ee_host="$(env_value EE_HOST)"; ee_port="$(env_value EE_PORT)"
app_host="$(env_value APP_HOST)"; app_port="$(env_value APP_PORT)"
ce_ok=0; ee_ok=0; app_ok=0
if [ -z "$ce_host" ] || [ -z "$ce_port" ]; then
  fail ".env 里没有填 CE_HOST 或 CE_PORT"
elif reach "$ce_host" "$ce_port"; then
  ce_ok=1; pass "管理机到 CE ${ce_host}:${ce_port} 能连上"
else
  fail "管理机到 CE ${ce_host}:${ce_port} 连不上。核对地址和端口，以及 CE 是否在运行"
fi
if [ -z "$ee_host" ] || [ -z "$ee_port" ]; then
  fail ".env 里没有填 EE_HOST 或 EE_PORT"
elif reach "$ee_host" "$ee_port"; then
  ee_ok=1; pass "管理机到企业版入口 ${ee_host}:${ee_port} 能连上"
else
  fail "管理机到企业版入口 ${ee_host}:${ee_port} 连不上。核对地址和端口，并请网络侧确认管理机的地址已放通"
fi
if [ -z "$app_host" ] || [ -z "$app_port" ]; then
  note "青藤切换后连的地址（APP_HOST、APP_PORT）还没有填，这一项没有测"
elif [ "$app_host" = "$ee_host" ] && [ "$app_port" = "$ee_port" ]; then
  app_ok="$ee_ok"; note "青藤切换后连的地址与企业版入口相同，沿用上面的连通结果"
elif reach "$app_host" "$app_port"; then
  app_ok=1; pass "管理机到青藤切换后连的地址 ${app_host}:${app_port} 能连上"
else
  fail "管理机到青藤切换后连的地址 ${app_host}:${app_port} 连不上"
fi
namespace="$(env_value K8S_NAMESPACE)"; [ -n "$namespace" ] || namespace=qtsa
kubectl_bin="$(env_value KUBECTL)"; [ -n "$kubectl_bin" ] || kubectl_bin=kubectl
set -- --request-timeout=8s
[ -z "$(env_value KUBECONFIG)" ] || set -- --kubeconfig "$(env_value KUBECONFIG)" "$@"
[ -z "$(env_value K8S_CONTEXT)" ] || set -- --context "$(env_value K8S_CONTEXT)" "$@"
if ! command -v "$kubectl_bin" >/dev/null 2>&1; then
  fail "找不到 kubectl（${kubectl_bin}）。在 .env 里用 KUBECTL 指定它的路径"
elif out="$("$kubectl_bin" "$@" get namespace "$namespace" -o name 2>&1)"; then
  pass "集群能访问，命名空间 $namespace 存在"
else
  fail "访问集群或命名空间 $namespace 失败：$(printf '%s' "$out" | head -n 1 | cut -c1-160)"
fi

title "四、账号和口令"
# 凭据错误时停止本次认证，并跳过依赖数据库登录的后续检查。
client=""
for candidate in mysql mariadb obclient; do
  command -v "$candidate" >/dev/null 2>&1 && { client="$candidate"; break; }
done
login_bad=0
# login 说明 主机 端口 登录名 口令在.env里的键
login() {
  local what="$1" host="$2" port="$3" user="$4" key="$5" out code
  if [ -z "$(env_value "$key")" ] || [ -z "$user" ]; then
    login_bad=1
    fail "${what}：.env 里没有填登录名或 $key"
    return 1
  fi
  out="$(guard login "$client" "$host" "$port" "$user" "$key")"; code=$?
  if [ "$code" = 0 ]; then
    pass "${what} $user 登录成功，版本 $(printf '%s' "$out" | tail -n 1 | cut -c1-60)"
    return 0
  fi
  login_bad=1
  case "$code" in
    3) fail "${what} $user 登录被拒绝：登录名或口令不对。只试了这一次，改好 .env 里的 $key 再检查" ;;
    *) fail "${what} $user 登录没有成功（客户端错误或连接超时）" ;;
  esac
  return 1
}
ce_login="$(env_value CE_USER)@$(env_value CE_TENANT)"
[ -z "$(env_value CE_CLUSTER)" ] || ce_login="${ce_login}#$(env_value CE_CLUSTER)"
ee_login="$(env_value EE_USER)@$(env_value EE_TENANT)"
[ -z "$(env_value EE_CLUSTER)" ] || ee_login="${ee_login}#$(env_value EE_CLUSTER)"
app_login="$(env_value APP_LOGIN)"
if [ -z "$client" ]; then
  login_bad=1
  fail "缺少 mysql、mariadb 或 obclient 客户端，无法验证应用账号，不能判为全部通过"
else
  if [ "$ce_ok" = 1 ]; then
    login "CE 的同步账号" "$ce_host" "$ce_port" "$ce_login" CE_PASSWORD
  else
    note "CE 连不上，没有试登录"
  fi
  ee_authenticated=0
  if [ "$login_bad" = 1 ]; then
    note "前一次登录已失败，停止本次密码验证"
  elif [ "$ee_ok" = 1 ]; then
    login "企业版的同步账号" "$ee_host" "$ee_port" "$ee_login" EE_PASSWORD && ee_authenticated=1
  else
    note "企业版入口连不上，没有试登录"
  fi
  if [ -z "$app_login" ] || [ -z "$(env_value APP_PASSWORD)" ]; then
    note "青藤切换后用的账号（APP_LOGIN、APP_PASSWORD）还没有填，这一项没有测"
  elif [ "$login_bad" = 1 ]; then
    note "前一次登录已失败，跳过应用账号登录"
  elif [ "$app_login" = "$ee_login" ] && [ "$ee_authenticated" != 1 ]; then
    note "同一企业版账号未通过认证，跳过应用入口的登录"
  elif [ "$app_login" = "$ee_login" ] && [ "$(env_value MATCHING_EE_APP_PASSWORD)" != "yes" ]; then
    login_bad=1; fail "同一企业版账号配置了两份不同的口令，已停止试密"
  elif [ "$app_login" = "$ee_login" ] && [ "$app_host" = "$ee_host" ] && [ "$app_port" = "$ee_port" ]; then
    pass "青藤切换后用的账号与企业版的同步账号是同一个，口令相同，不重复登录"
  elif [ "$app_ok" = 1 ]; then
    login "青藤切换后用的账号" "$app_host" "$app_port" "$app_login" APP_PASSWORD
  else
    note "青藤切换后连的地址连不上，没有试登录"
  fi
  printf '         以上是从管理机登录。从各个业务 Pod 登录企业版，以及青藤在 CE 上用的账号，由 qt_switch.sh to-ee 的准备阶段验证。\n'
fi

title "五、实施前检查（qt-king check）"
if [ -n "$phase" ]; then
  note "这组检查针对青藤连着 CE 时的状态，切换进行中或在企业版期间跳过"
elif [ "$login_bad" = 1 ]; then
  note "上面有账号登录没有成功。这组检查会用同样的账号再登录一次，为了不重复试错，这次跳过"
elif [ "$ce_ok" != 1 ] || [ "$ee_ok" != 1 ]; then
  note "有一端数据库连不上，这组检查跳过"
else
  args="check"
  [ "$quick" = 1 ] || args="check --full"
  # shellcheck disable=SC2086
  out="$("$bin" $args --home "$home" 2>&1)"; code=$?
  printf '%s\n' "$out" | sed 's/^/    /'
  if [ "$code" = 0 ]; then
    pass "qt-king $args 全部通过"
  else
    fail "qt-king $args 有没有通过的项，见上面带“不通过”的行和它的“处理”"
  fi
fi

title "六、常驻同步服务"
if command -v systemctl >/dev/null 2>&1; then
  enabled="$(systemctl is-enabled qt-king-sync.service 2>/dev/null)"
  active="$(systemctl is-active qt-king-sync.service 2>/dev/null)"
  if [ "$enabled" = "enabled" ] && [ "$active" = "active" ]; then
    pass "qt-king-sync.service 已启用并在运行"
  else
    fail "qt-king-sync.service 的状态是 ${enabled:-未安装} / ${active:-未运行}。安装并启动：./qt-king service install --execute"
  fi
else
  note "这台机器没有 systemctl，无法查看常驻服务"
fi
rounds="$home/logs/rounds.jsonl"
[ "$phase" = "ee" ] && [ "$reverse" = "on" ] && rounds="$home/reverse/logs/rounds.jsonl"
if [ -s "$rounds" ]; then
  last="$(tail -n 1 "$rounds")"
  ended="$(printf '%s' "$last" | sed -n 's/.*"end":"\([^"]*\)".*/\1/p' | cut -c1-19 | tr 'T' ' ')"
  if printf '%s' "$last" | grep -q '"ok":true'; then
    pass "最近一轮同步成功，结束于 $ended"
  else
    fail "最近一轮同步没有成功（${ended}）。执行 ./qt-king sync status 看原因"
  fi
elif [ "$phase" = "ee" ] && [ "$reverse" = "on" ]; then
  note "切到企业版之后的第一轮反向同步还没有跑完，过一个同步间隔再看"
else
  fail "还没有任何同步轮次的记录：$rounds"
fi

title "七、副本状态（qt-king sync status）"
if [ "$login_bad" = 1 ]; then
  note "有账号未通过认证，为避免重复登录，跳过 sync status"
else
  out="$(sync_status)"; code=$?
  printf '%s\n' "$out" | sed -n '1,8p' | cut -c1-400 | sed 's/^/    /'
  if [ "$code" = 0 ]; then
    pass "sync status 通过"
  elif [ "$phase" = "ee" ] && [ "$reverse" = "off" ]; then
    note "这一轮关掉了反向同步，企业版期间常规同步暂停是正常的"
  else
    fail "sync status 没有通过，原因见上"
  fi
fi

title "八、切换要用的配置（.env）"
if [ -f "$home/.env" ]; then
  for key in APP_HOST APP_PORT APP_LOGIN APP_PASSWORD PROBE_CONTAINERS; do
    [ -n "$(env_value "$key")" ] || missing="$missing $key"
  done
  if [ -z "$missing" ]; then
    pass "青藤连企业版的地址 $(env_value APP_HOST):$(env_value APP_PORT)，登录名 $(env_value APP_LOGIN)，口令已填写"
    pass "登录探测用的容器：$(env_value PROBE_CONTAINERS)"
  else
    fail_cutover "还没有填写：${missing}。不填不影响同步，但不能切换"
  fi
  case "$(env_value REVERSE_SYNC)" in
    ""|on) pass "反向同步打开：企业版期间的改动写回 CE，切回时不丢。切出前会做一次 CE 备份" ;;
    off)   note "反向同步关闭（REVERSE_SYNC=off）：切回 CE 时企业版期间的改动会丢弃" ;;
    *)     fail "REVERSE_SYNC 只能是 on 或 off" ;;
  esac
fi

title "九、备份空间"
mkdir_hint=""
[ -d "$home/backups" ] || mkdir_hint="（目录还没有，切换脚本会创建）"
backup_disk="$home/backups"; [ -d "$backup_disk" ] || backup_disk="$home"
free_kb="$(df -Pk "$backup_disk" 2>/dev/null | awk 'NR==2 {print $4}')"
if [ -n "$free_kb" ]; then
  free_gb=$((free_kb / 1024 / 1024))
  newest="$(ls -t "$home"/backups/*.qtb 2>/dev/null | head -n 1)"
  if [ -n "$newest" ]; then
    size_kb="$(du -k "$newest" 2>/dev/null | awk '{print $1}')"
    if [ "$free_kb" -gt $((size_kb * 3)) ]; then
      pass "$home/backups 所在的盘还有 ${free_gb} GiB，最近一份归档 $((size_kb / 1024)) MiB，空间够再做一份"
    else
      fail "$home/backups 所在的盘只剩 ${free_gb} GiB，不到最近一份归档的三倍，先腾空间"
    fi
  elif [ "$free_gb" -ge 20 ]; then
    pass "$home/backups 所在的盘还有 ${free_gb} GiB $mkdir_hint"
  else
    note "$home/backups 所在的盘只剩 ${free_gb} GiB，还没有做过备份，无法估算够不够 $mkdir_hint"
  fi
else
  note "读不到 $home 所在盘的剩余空间"
fi

title "十、各业务出口到企业版入口的连通"
if [ "$quick" = 1 ]; then
  note "加了 --quick，这一项跳过"
elif [ -n "$phase" ]; then
  note "切换进行中或在企业版期间，这一项跳过"
else
  out="$(guard egress 2>&1)"; code=$?
  if [ "$code" = 0 ]; then
    printf '%s\n' "$out" | tail -n 6 | cut -c1-300 | sed 's/^/    /'
  else
    # 有不通的出口时逐个列出来：去掉已经测通的 Pod 和候选节点的清单，其余的行都显示。
    # 只取末尾几行会漏掉排在前面的节点（例如多个节点不通时容易截断前几个节点）。
    printf '%s\n' "$out" | grep -v -E ' OPEN |^候选节点 |，候选节点 ' | head -n 80 | cut -c1-300 | sed 's/^/    /'
  fi
  case "$code" in
    0) pass "管理机和所有业务出口均已连通" ;;
    1) fail_cutover "有出口到 ${app_host:-$ee_host}:${app_port:-$ee_port} 不通或没有测到，见上。请网络侧放通后重测" ;;
    *) fail "连通检查没有跑成（退出码 ${code}），见上" ;;
  esac
fi

echo
if [ "$failed" -gt 0 ]; then
  echo "结论：有 $failed 项不通过，$warned 项需要注意。先处理不通过的项。"
  if [ "$deployment" = 1 ] && [ "$failed" = "$cutover_failures" ]; then exit 4; fi
  exit 1
fi
if [ "$phase" = "ee" ]; then
  echo "结论：检查通过，$warned 项需要注意。青藤在企业版上，切回用 ${here}/qt_switch.sh to-ce。"
else
  echo "结论：检查通过，$warned 项需要注意。可以用 ${here}/qt_switch.sh to-ee 做切出前的准备和预览。"
fi
exit 0
