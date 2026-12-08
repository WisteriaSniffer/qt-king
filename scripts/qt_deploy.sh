#!/usr/bin/env bash
# 把 qt-king 部署到一台管理机：上传程序和 scripts/ 下的脚本，初始化目录，安装并启动同步服务，
# 并识别这台机器和集群上有哪些节点、服务和入口。在自己的电脑上执行，对面只要能 ssh 登录。
#
#   qt_deploy.sh                                   按提示输入地址、端口、账号、口令
#   qt_deploy.sh --host 地址 --port 22 --user root   只问口令
#   qt_deploy.sh --host 地址 --check                只连接和识别，什么都不改
#   qt_deploy.sh --host 地址 --build --unreleased   先编译当前提交，再部署到测试环境
#
# 选项：
#   --host 地址            管理机的地址
#   --port 端口            ssh 端口，默认 22
#   --user 账号            ssh 账号，默认 root
#   --via [账号@]地址[:端口]  先登录这台入口主机，再从它登录管理机。入口主机不允许转发时用
#   --password-file 文件   从文件第一行读管理机的口令。也可以用环境变量 QT_DEPLOY_PASSWORD
#   --via-password-file 文件  入口主机的口令。也可以用环境变量 QT_DEPLOY_VIA_PASSWORD；都不给时与管理机的相同
#   --binary 文件          要部署的程序，默认 dist/qt-king-linux-amd64
#   --build                部署之前先用 scripts/qt_build.sh 把程序编译到 dist/qt-king-linux-amd64（只从提交编译）
#   --rev 提交             和 --build 一起用：编译这个提交，不给就是当前提交
#   --env 文件             管理机上还没有 .env 时，把这份放上去（权限 600）。已有的 .env 不会被覆盖
#   --no-env-fill          不自动补全 .env 里切换要用的配置。默认会补：空着的由 scripts/qt_env.sh 推出来填上，已填的不动
#   --home 目录            管理机上的运行目录，默认 /data/king
#   --namespace 名字       青藤所在的命名空间，默认 qtsa
#   --check                只识别，不部署
#   --yes                  不再询问确认
#   --unreleased           允许部署不在发布清单 RELEASE.sha256 里的程序或脚本。只用于测试环境
#   --during-ee            青藤运行在企业版上的期间也允许换程序
#   --round-idle-timeout 秒  首轮同步连续多久没有新进度才回退，默认 300 秒
#   --inventory-out 文件   把生成的环境清单另存一份到本机
#
# 口令不能写在命令行上（会留在历史记录和进程列表里）。口令只登录一次，错了不重试。
# 没有 --check 时，先显示识别结果和将要做的事，输入 yes 之后才动手。
# 退出码：0 部署完成且同步服务在运行；3 程序和脚本已放好，但 .env 还没填完，服务没有启动；1 失败；2 用法错误。
set -u

here="$(cd "$(dirname "$0")" 2>/dev/null && pwd)"
repo="$(cd "$here/.." 2>/dev/null && pwd)"
runtime_scripts="qt_check.sh qt_switch.sh qt_guard.py qtcut.py ee_access.sh"

host=""; port=""; user=""; via=""; home="/data/king"; ns="qtsa"
binary=""; envfile=""; pwfile=""; viapwfile=""; invout=""
check=0; assume_yes=0; unreleased=0; during_ee=0; build=0; build_rev=""; env_fill=1
round_idle_timeout=300

usage() { sed -n '2,33p' "$0" | sed 's/^# \{0,1\}//'; }
while [ $# -gt 0 ]; do
  case "$1" in
    --host|--port|--user|--via|--password-file|--via-password-file|--binary|--env|--home|--namespace|--inventory-out|--round-idle-timeout|--rev)
      [ $# -ge 2 ] || { echo "$1 后面要跟一个值" >&2; exit 2; }
      case "$1" in
        --host) host="$2" ;; --port) port="$2" ;; --user) user="$2" ;; --via) via="$2" ;;
        --password-file) pwfile="$2" ;; --via-password-file) viapwfile="$2" ;; --binary) binary="$2" ;;
        --env) envfile="$2" ;; --home) home="$2" ;; --namespace) ns="$2" ;; --inventory-out) invout="$2" ;;
        --round-idle-timeout) round_idle_timeout="$2" ;;
        --rev) build_rev="$2" ;;
      esac
      shift 2 ;;
    --check) check=1; shift ;;
    --build) build=1; shift ;;
    --no-env-fill) env_fill=0; shift ;;
    --yes) assume_yes=1; shift ;;
    --unreleased) unreleased=1; shift ;;
    --during-ee) during_ee=1; shift ;;
    --password|--password=*) echo "口令不能写在命令行上。去掉这个参数，按提示输入，或用 --password-file" >&2; exit 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "不认识的参数：$1。用 --help 看用法" >&2; exit 2 ;;
  esac
done

[[ "$round_idle_timeout" =~ ^[1-9][0-9]{0,17}$ ]] || { echo "--round-idle-timeout 要是 1 至 18 位的正整数秒数" >&2; exit 2; }
[ -z "$build_rev" ] || [ $build = 1 ] || { echo "--rev 要和 --build 一起用" >&2; exit 2; }
[ $build = 0 ] || [ -z "$binary" ] || { echo "--build 和 --binary 只能给一个：前者现编，后者用现成的文件" >&2; exit 2; }
[ $build = 0 ] || [ $check = 0 ] || { echo "--check 只识别不部署，不需要 --build" >&2; exit 2; }

say() { printf '%s %s\n' "$(date '+%F %T')" "$*"; }
die() { printf '错误： %s\n' "$*" >&2; exit 1; }
have_tty() { [ -r /dev/tty ] && [ -w /dev/tty ] && { : < /dev/tty; } 2>/dev/null; }
ask() { local a=""; printf '%s' "$1" > /dev/tty; IFS= read -r a < /dev/tty || true; printf '%s' "${a:-$2}"; }
ask_secret() { local a=""; printf '%s' "$1" > /dev/tty; IFS= read -rs a < /dev/tty || true; printf '\n' > /dev/tty; printf '%s' "$a"; }
first_line() { IFS= read -r REPLY < "$1" || [ -n "$REPLY" ]; printf '%s' "$REPLY"; }
sha256_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -c1-64; else shasum -a 256 "$1" | cut -c1-64; fi; }

if [ -z "$host" ]; then have_tty || { echo "要给 --host" >&2; exit 2; }; host="$(ask '管理机的地址：' '')"; fi
[ -n "$host" ] || { echo "没有给管理机的地址" >&2; exit 2; }
if [ -z "$port" ]; then if have_tty && [ $assume_yes = 0 ]; then port="$(ask 'ssh 端口 [22]：' 22)"; else port=22; fi; fi
if [ -z "$user" ]; then if have_tty && [ $assume_yes = 0 ]; then user="$(ask 'ssh 账号 [root]：' root)"; else user=root; fi; fi
case "$port" in ''|*[!0-9]*) echo "端口要是数字：$port" >&2; exit 2 ;; esac
case "$home" in /*) ;; *) echo "--home 要是绝对路径" >&2; exit 2 ;; esac
case "$host$user$home$ns" in *[!A-Za-z0-9._:/@-]*) echo "地址、账号、目录和命名空间里只能有字母、数字和 . _ - : / @" >&2; exit 2 ;; esac

via_user=""; via_host=""; via_port=22
if [ -n "$via" ]; then
  case "$via" in *[!A-Za-z0-9._:@-]*) echo "--via 的写法是 [账号@]地址[:端口]" >&2; exit 2 ;; esac
  via_host="$via"; via_user="$user"
  case "$via_host" in *@*) via_user="${via_host%%@*}"; via_host="${via_host#*@}" ;; esac
  case "$via_host" in *:*) via_port="${via_host##*:}"; via_host="${via_host%:*}" ;; esac
  case "$via_port" in ''|*[!0-9]*) echo "--via 里的端口要是数字" >&2; exit 2 ;; esac
fi

# ---- 要部署的文件，以及它们是不是发布清单里的那一份 ----
[ -n "$binary" ] || binary="$repo/dist/qt-king-linux-amd64"
manifest="$repo/RELEASE.sha256"
if [ $build = 1 ]; then
  [ -f "$here/qt_build.sh" ] || die "脚本目录里缺 qt_build.sh"
  if [ -n "$build_rev" ]; then bash "$here/qt_build.sh" --rev "$build_rev"; else bash "$here/qt_build.sh"; fi || die "编译没有成功，没有部署"
fi
want_version=""
if [ $check = 0 ]; then
  [ -f "$binary" ] || die "找不到要部署的程序 ${binary}。加 --build 现编一份，或用 --binary 指定现成的文件"
  for f in $runtime_scripts; do [ -f "$here/$f" ] || die "脚本目录里缺 ${f}"; done
  [ $env_fill = 0 ] || [ -f "$here/qt_env.sh" ] || die "脚本目录里缺 qt_env.sh。不需要自动补全切换配置时加 --no-env-fill"
  [ -z "$envfile" ] || [ -f "$envfile" ] || die "找不到 --env 指定的文件 ${envfile}"
  binary_sha="$(sha256_of "$binary")"
  if [ -f "$manifest" ]; then
    want_version="$(sed -n 's/^# version //p' "$manifest" | head -n 1)"
    bad=""
    [ "$(awk '$2 == "dist/qt-king-linux-amd64" {print $1}' "$manifest")" = "$binary_sha" ] || bad="$bad 程序"
    for f in $runtime_scripts; do
      [ "$(awk -v f="scripts/$f" '$2 == f {print $1}' "$manifest")" = "$(sha256_of "$here/$f")" ] || bad="$bad $f"
    done
    if [ -n "$bad" ]; then
      [ $unreleased = 1 ] || die "这些文件与发布清单 RELEASE.sha256 里记的不是同一份：${bad}。清单里记的是在测试环境完整往返过的定版 ${want_version}。确实要部署别的版本到测试环境时加 --unreleased"
      say "注意：下列文件不在发布清单里，按 --unreleased 继续：${bad}"; want_version=""
    fi
  else
    [ $unreleased = 1 ] || die "仓库里没有发布清单 RELEASE.sha256，无法确认要部署的是定版。测试环境可以加 --unreleased"
  fi
fi

# ---- 连接：每一跳只认证一次，之后的命令都复用这条连接 ----
tmp="$(mktemp -d /tmp/qtkd.XXXXXX)" || die "建不了临时目录"
chmod 700 "$tmp"
ctl="$tmp/c"; rdir=""; stage=""
printf '%s\n' '#!/bin/sh' 'printf "%s\n" "$QTK_PW"' > "$tmp/ask"; chmod 700 "$tmp/ask"
base=(-o StrictHostKeyChecking=yes -o ConnectTimeout=12 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o LogLevel=ERROR)

cleanup() {
  if [ -n "$stage" ]; then rcmd "rm -rf -- $(printf '%q' "$stage")" >/dev/null 2>&1 || true; fi
  if [ -n "$rdir" ]; then
    ssh "${base[@]}" -o "ControlPath=$ctl" -p "$via_port" "$via_user@$via_host" "ssh -o ControlPath=$rdir/c -O exit x 2>/dev/null; rm -rf $rdir" >/dev/null 2>&1
  fi
  [ ! -S "$ctl" ] || ssh -o "ControlPath=$ctl" -O exit x >/dev/null 2>&1
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

target_pw="${QT_DEPLOY_PASSWORD:-}"; via_pw="${QT_DEPLOY_VIA_PASSWORD:-}"
[ -z "$pwfile" ] || { [ -r "$pwfile" ] || die "读不到 ${pwfile}"; target_pw="$(first_line "$pwfile")"; }
[ -z "$viapwfile" ] || { [ -r "$viapwfile" ] || die "读不到 ${viapwfile}"; via_pw="$(first_line "$viapwfile")"; }

# open_master 地址 端口 账号 口令 说明：建立一条可复用的连接。没给口令时先试密钥，不行再问口令。
open_master() {
  local h="$1" p="$2" u="$3" pw="$4" what="$5"
  local o=("${base[@]}" -o ControlMaster=yes -o "ControlPath=$ctl" -o ControlPersist=900 -o NumberOfPasswordPrompts=1 -p "$p")
  # 连接在认证之前就断了（握手被对面关掉、超时、拒绝连接）不算登录失败，可以再连，密钥和口令都一样。
  local dropped='kex_exchange_identification|Connection refused|Connection reset by peer|timed out|banner exchange' try=1
  while [ -z "$pw" ]; do
    if ssh "${o[@]}" -o BatchMode=yes -o PreferredAuthentications=publickey "$u@$h" true 2> "$tmp/ssh.err"; then
      say "已用密钥登录${what} ${u}@${h}:${p}"; return 0
    fi
    [ $try -lt 4 ] && grep -q -E "$dropped" "$tmp/ssh.err" || break
    say "到${what} ${h}:${p} 的连接在认证之前断了（$(head -n 1 "$tmp/ssh.err" | cut -c1-80)），5 秒后再连，第 $((try + 1)) 次"
    try=$((try + 1)); sleep 5
  done
  if [ -z "$pw" ]; then have_tty || die "没有给${what}的口令，也没有可用的密钥"; pw="$(ask_secret "${what} ${u}@${h} 的口令：")"; fi
  [ -n "$pw" ] || die "口令是空的"
  # 口令只提交一次。
  try=1
  while :; do
    if QTK_PW="$pw" SSH_ASKPASS="$tmp/ask" SSH_ASKPASS_REQUIRE=force DISPLAY="${DISPLAY:-:0}" \
       ssh "${o[@]}" -o PubkeyAuthentication=no -o PreferredAuthentications=password,keyboard-interactive "$u@$h" true < /dev/null 2> "$tmp/ssh.err"; then
      say "已用口令登录${what} ${u}@${h}:${p}"; LAST_PW="$pw"; return 0
    fi
    if [ $try -lt 4 ] && grep -q -E "$dropped" "$tmp/ssh.err" && ! grep -q -i 'permission denied' "$tmp/ssh.err"; then
      say "到${what} ${h}:${p} 的连接在认证之前断了（$(head -n 1 "$tmp/ssh.err" | cut -c1-80)），5 秒后再连，第 $((try + 1)) 次"
      try=$((try + 1)); sleep 5; continue
    fi
    cat "$tmp/ssh.err" >&2
    die "登录${what} ${u}@${h}:${p} 没有成功。口令只提交了这一次，没有重试。核对地址、端口、账号和口令后再执行"
  done
}

LAST_PW=""
if [ -z "$via_host" ]; then
  open_master "$host" "$port" "$user" "$target_pw" "管理机"
else
  [ -n "$via_pw" ] || via_pw="$target_pw"   # 没有单独给入口主机的口令时，用管理机的那一个
  open_master "$via_host" "$via_port" "$via_user" "$via_pw" "入口主机"
  [ -n "$target_pw" ] || target_pw="$LAST_PW"
  [ -n "$target_pw" ] || { have_tty || die "没有给管理机的口令"; target_pw="$(ask_secret "管理机 ${user}@${host} 的口令：")"; }
  # 入口主机上只放一个不含口令的小脚本和一个连接套接字，都在内存盘里，结束时删掉。
  rdir="$(ssh "${base[@]}" -o "ControlPath=$ctl" -p "$via_port" "$via_user@$via_host" \
    'umask 077; d=$(mktemp -d /dev/shm/.qtkd.XXXXXX) && printf "%s\n" "#!/bin/sh" "printf \"%s\\n\" \"\$QTK_PW\"" > "$d/ask" && chmod 700 "$d/ask" && echo "$d"')"
  case "$rdir" in /dev/shm/.qtkd.*) ;; *) rdir=""; die "入口主机上建不了临时目录" ;; esac
  printf '%s\n' "$target_pw" | ssh "${base[@]}" -o "ControlPath=$ctl" -p "$via_port" "$via_user@$via_host" \
    "IFS= read -r QTK_PW; export QTK_PW SSH_ASKPASS=$rdir/ask SSH_ASKPASS_REQUIRE=force DISPLAY=:0; run=''; if setsid -w true 2>/dev/null; then run='setsid -w'; fi; \$run ssh -o ControlMaster=yes -o ControlPath=$rdir/c -o ControlPersist=900 -o ConnectTimeout=12 -o ServerAliveInterval=15 -o StrictHostKeyChecking=yes -o PubkeyAuthentication=no -o PreferredAuthentications=password,keyboard-interactive -o NumberOfPasswordPrompts=1 -o LogLevel=ERROR -p $port $user@$host true < /dev/null; rc=\$?; rm -f $rdir/ask; exit \$rc" \
    || die "从入口主机登录管理机 ${user}@${host}:${port} 没有成功。只试了这一次，没有重试"
  say "已从入口主机登录管理机 ${user}@${host}:${port}"
fi
unset target_pw via_pw LAST_PW

# rcmd 命令：在管理机上执行一条命令，标准输入原样传过去。rsh：把标准输入里的脚本交给管理机的 bash。
rcmd() {
  if [ -z "$via_host" ]; then
    ssh "${base[@]}" -o BatchMode=yes -o "ControlPath=$ctl" -p "$port" "$user@$host" "$1"
  else
    ssh "${base[@]}" -o BatchMode=yes -o "ControlPath=$ctl" -p "$via_port" "$via_user@$via_host" "ssh -o StrictHostKeyChecking=yes -o BatchMode=yes -o ControlPath=$rdir/c -o LogLevel=ERROR -p $port $user@$host $(printf '%q' "$1")"
  fi
}
rsh() { rcmd 'bash -s'; }

# ---- 第一步：识别。只读 ----
facts="$tmp/facts"
{
  printf 'home=%q; ns=%q; want="%s"\n' "$home" "$ns" "$runtime_scripts"
  cat <<'REMOTE'
kc() { "${KUBECTL:-kubectl}" "$@"; }
envget() { [ -f "$home/.env" ] && sed -n "s/^$1=//p" "$home/.env" | tail -n 1 | sed -e "s/^'\(.*\)'\$/\1/"; }
k="$(envget KUBECTL)"; [ -z "$k" ] || KUBECTL="$k"
k="$(envget KUBECONFIG)"; [ -z "$k" ] || export KUBECONFIG="$k"
has() { command -v "$1" >/dev/null 2>&1 && echo 有 || echo 没有; }

echo "== 这台机器"
os="$( (. /etc/os-release 2>/dev/null; echo "${PRETTY_NAME:-}") )"
echo "  主机名 $(hostname)；系统 ${os:-不详}；架构 $(uname -m)；$(nproc 2>/dev/null || echo '?') 核，内存 $(free -g 2>/dev/null | awk 'NR==2 {print $2}') GiB"
addrs="$(hostname -I 2>/dev/null | tr ' ' '\n' | grep -v '^$' | grep -v ':' | head -n 6 | tr '\n' ' ')"
echo "  本机地址：${addrs:-读不到}；这台机器现在的时间 $(date '+%F %T %z')"
base="$home"; while [ ! -d "$base" ] && [ "$base" != "/" ]; do base="$(dirname "$base")"; done
free_mb="$(df -Pm "$base" 2>/dev/null | awk 'NR==2 {print $4}')"
echo "  ${home} 所在的盘可用 $(( ${free_mb:-0} / 1024 )) GiB"
echo "  工具：kubectl $(has "${KUBECTL:-kubectl}")，python3 $(has python3)，mysql 客户端 $(has mysql)，curl $(has curl)，flock $(has flock)，systemctl $(has systemctl)"
echo "@arch=$(uname -m)"; echo "@uid=$(id -u)"; echo "@free_mb=${free_mb:-0}"; echo "@now=$(date '+%F %T')"
echo "@systemd=$(command -v systemctl >/dev/null 2>&1 && echo yes || echo no)"
echo "@flock=$(command -v flock >/dev/null 2>&1 && echo yes || echo no)"
echo "@python3=$(command -v python3 >/dev/null 2>&1 && echo yes || echo no)"

echo "== 已有的 qt-king（${home}）"
cur=""; cursha=""
if [ -x "$home/qt-king" ]; then
  cur="$("$home/qt-king" version 2>/dev/null | awk '{print $2}')"; cursha="$(sha256sum "$home/qt-king" | cut -c1-64)"
  echo "  程序：版本 ${cur:-读不到}"
else
  echo "  程序：还没有"
fi
echo "@cur_version=$cur"; echo "@cur_sha=$cursha"
if [ -f "$home/.env" ]; then
  if [ -z "$cur" ]; then echo "  配置 .env：有。还没有程序，完整不完整要放上程序之后才知道"; echo "@env=unknown"
  elif miss="$("$home/qt-king" service install --home "$home" 2>&1 >/dev/null)"; then echo "  配置 .env：有，能读取"; echo "@env=ok"
  else echo "  配置 .env：有，但还不完整"; printf '%s\n' "${miss:-}" | head -n 6 | sed 's/^/      /'; echo "@env=incomplete"; fi
else
  echo "  配置 .env：还没有"; echo "@env=none"
fi
unit="qt-king-sync.service"
if systemctl cat "$unit" >/dev/null 2>&1; then
  act="$(systemctl is-active "$unit" 2>/dev/null)"; en="$(systemctl is-enabled "$unit" 2>/dev/null)"
  echo "  同步服务：已安装，${en:-?}，${act:-?}"; echo "@unit=$act"
else
  echo "  同步服务：还没有安装"; echo "@unit=none"
fi
phase=""
if [ -f "$home/state/cutover.json" ]; then
  phase="$(sed -n 's/.*"phase": *"\([^"]*\)".*/\1/p' "$home/state/cutover.json" | head -n 1)"
  echo "  切换记录：有，阶段 ${phase:-读不出}"
else
  echo "  切换记录：没有，青藤应当连着 CE"
fi
echo "@phase=${phase}"
busy="$(pgrep -af 'qt-king (switch|backup) |scripts/qt_(switch|check)\.sh' 2>/dev/null | grep -v pgrep | head -n 3)"
[ -z "$busy" ] || { echo "  正在运行："; printf '%s\n' "$busy" | cut -c1-120 | sed 's/^/      /'; }
echo "@busy=$([ -n "$busy" ] && echo yes || echo no)"
last="$(tail -n 1 "$home/logs/rounds.jsonl" 2>/dev/null)"
[ -z "$last" ] || echo "  最近一轮同步：$(printf '%s' "$last" | sed -n 's/.*"end":"\([^"]\{19\}\).*/\1/p') $(printf '%s' "$last" | grep -q '"ok":true' && echo 成功 || echo 没有成功)"
for f in $want; do
  s=""; [ ! -f "$home/scripts/$f" ] || s="$(sha256sum "$home/scripts/$f" | cut -c1-64)"
  echo "@script_$f=$s"
  echo "@exec_$f=$([ -x "$home/scripts/$f" ] && echo yes || echo no)"
done

echo "== 集群（命名空间 ${ns}）"
if ! command -v "${KUBECTL:-kubectl}" >/dev/null 2>&1; then
  echo "  这台机器上没有 kubectl，识别不了集群"; echo "@kube=no"
elif ! kc --request-timeout=8s get namespace "$ns" -o name >/dev/null 2>&1; then
  echo "  访问不了集群，或没有命名空间 ${ns}"; echo "@kube=no"
else
  echo "@kube=yes"
  nodes="$(kc --request-timeout=10s get nodes -o wide --no-headers 2>/dev/null)"
  pods="$(kc --request-timeout=15s -n "$ns" get pods -o wide --no-headers 2>/dev/null)"
  svcs="$(kc --request-timeout=10s -n "$ns" get svc --no-headers 2>/dev/null)"
  echo "  节点 $(printf '%s\n' "$nodes" | grep -c .) 个，其中 Ready $(printf '%s\n' "$nodes" | awk '$2 == "Ready"' | grep -c .) 个；Pod $(printf '%s\n' "$pods" | grep -c .) 个，其中就绪 $(printf '%s\n' "$pods" | awk '{split($2,a,"/"); if ($3=="Running" && a[1]==a[2]) n++} END {print n+0}') 个"
  me=""; for a in $addrs; do m="$(printf '%s\n' "$nodes" | awk -v a="$a" '$6 == a {print $1 "（" $3 "）"}')"; [ -z "$m" ] || me="$m"; done
  echo "  这台机器在集群里是：${me:-不是集群节点}"
  echo "  每个节点的地址、角色，和它上面这个命名空间的 Pod 数："
  printf '%s\n' "$nodes" | while read -r name status roles age ver ip rest; do
    [ -n "$name" ] || continue
    n="$(printf '%s\n' "$pods" | awk -v node="$name" '$7 == node' | grep -c .)"
    printf '      %-10s %-16s %-28s %s 个 Pod%s\n' "$name" "$ip" "$roles" "$n" "$([ "$status" = Ready ] || echo "  状态 $status")"
  done
  ob="$(printf '%s\n' "$svcs" | awk '$1 == "ob-svc" {print $3 "  端口 " $5}')"
  echo "  数据库入口（Service ob-svc）：${ob:-没有找到}"
  obpods="$(printf '%s\n' "$pods" | awk '$1 ~ /^(ob|oceanbase)/ {print $1 "@" $6 "/" $7}' | head -n 6 | tr '\n' ' ')"
  [ -z "$obpods" ] || echo "  数据库的 Pod：$obpods"
  echo "  对集群外开放的服务（NodePort、LoadBalancer）："
  out="$(printf '%s\n' "$svcs" | awk '$2 == "NodePort" || $2 == "LoadBalancer" {printf "      %-34s %-13s %s\n", $1, $2, $5}')"
  printf '%s\n' "${out:-      没有}"
  hn="$(kc --request-timeout=15s -n "$ns" get pods --no-headers -o custom-columns=N:.metadata.name,H:.spec.hostNetwork,W:.spec.nodeName 2>/dev/null | awk '$2 == "true" {printf "%s@%s ", $1, $3}')"
  [ -z "$hn" ] || echo "  直接用节点网络的 Pod $(printf '%s\n' $hn | grep -c .) 个：$(printf '%s ' $hn | cut -d' ' -f1-8)$([ "$(printf '%s\n' $hn | grep -c .)" -le 8 ] || echo ' ……')"
  echo "  集群内的服务共 $(printf '%s\n' "$svcs" | grep -c .) 个。每个地址上的 Pod、端口和连库组件的停启顺序，见部署后生成的环境清单"
fi
REMOTE
} | rsh > "$facts" 2>"$tmp/facts.err" || { cat "$tmp/facts.err" >&2; die "在管理机上识别环境没有成功"; }

fact() { sed -n "s/^@$1=//p" "$facts" | head -n 1; }
echo
grep -v '^@' "$facts"
echo

[ "$(fact arch)" = "x86_64" ] || die "管理机的架构是 $(fact arch)，程序是 x86_64 的，不能部署"
if [ $check = 1 ]; then say "只做了识别，没有改动任何东西"; exit 0; fi
[ "$(fact uid)" = "0" ] || die "要用 root 登录：同步服务以 root 运行，运行目录和 .env 也属于 root"
[ "$(fact systemd)" = "yes" ] || die "管理机上没有 systemctl，装不了同步服务"
[ "$(fact flock)" = "yes" ] || die "管理机上没有 flock 命令，无法保证不在一轮同步当中换程序"
[ "$(fact busy)" = "no" ] || die "管理机上有切换、备份或检查脚本正在运行，等它结束再部署"
[ "${fact_free:=$(fact free_mb)}" -ge 2048 ] 2>/dev/null || die "${home} 所在的盘可用空间不到 2 GiB"

# ---- 第二步：算出要做什么 ----
cur_version="$(fact cur_version)"; phase="$(fact phase)"
do_binary=0; [ "$(fact cur_sha)" = "$binary_sha" ] || do_binary=1
changed_scripts=""
for f in $runtime_scripts; do { [ "$(fact "script_$f")" = "$(sha256_of "$here/$f")" ] && [ "$(fact "exec_$f")" = yes ]; } || changed_scripts="$changed_scripts $f"; done
do_env=0; [ "$(fact env)" != "none" ] || [ -z "$envfile" ] || do_env=1

case "$phase" in
  "") ;;
  ee) if [ $do_binary = 1 ] && [ $during_ee = 0 ]; then die "青藤现在运行在企业版上（切换记录的阶段是 ee）。换程序最好等切回 CE 之后；确实要现在换，加 --during-ee"; fi ;;
  *) [ $do_binary = 0 ] && [ -z "$changed_scripts" ] || die "有一次切换停在中途（阶段 ${phase}）。先用 scripts/qt_switch.sh 把它续完，再部署" ;;
esac

echo "== 将要做的事"
if [ $do_binary = 1 ]; then
  if [ -n "$cur_version" ]; then echo "  换程序：${cur_version} → ${want_version:-新的一份}。等当前这一轮同步结束，停同步服务几秒，旧程序留作 qt-king.${cur_version}"
  else echo "  放上程序 ${want_version:-}，建立目录"; fi
else echo "  程序已经是要部署的这一份，不动"; fi
if [ -n "$changed_scripts" ]; then echo "  更新脚本：${changed_scripts}"; else echo "  scripts/ 下的五个脚本已经相同，不动"; fi
case "$(fact env)" in
  none) if [ $do_env = 1 ]; then echo "  放上 .env（来自 ${envfile}，权限 600）"; else echo "  生成 .env 模板。填好之前同步服务不会启动"; fi ;;
  incomplete) echo "  .env 不完整，保持原样。填好之前同步服务不会启动" ;;
  unknown) echo "  .env 保持原样。放上程序后检查它是否完整，不完整时同步服务不会启动" ;;
  ok) echo "  .env 保持原样" ;;
esac
echo "  安装并启动同步服务（已在运行的保持运行），然后生成环境清单并执行 scripts/qt_check.sh"
[ $env_fill = 0 ] || echo "  补全 .env 里切换要用的配置：空着的按企业版同步那一组和集群里的实际情况填上，已填的不动（不要自动填加 --no-env-fill）"
echo
if [ $assume_yes = 0 ]; then
  have_tty || die "没有终端可以确认。看过上面的内容后加 --yes 再执行"
  [ "$(ask "在 ${user}@${host} 上执行以上操作吗？输入 yes 继续：" '')" = "yes" ] || { say "没有执行"; exit 1; }
fi

# ---- 第三步：上传 ----
started="$(rcmd "date '+%F %T'" 2>/dev/null)"; [ -n "$started" ] || started="$(fact now)"   # 用管理机的时钟
rcmd "umask 077; mkdir -p $(printf '%q' "$home/scripts") && chmod 700 $(printf '%q' "$home") $(printf '%q' "$home/scripts")" || die "建不了 ${home}"
# Each invocation only promotes members of its own private staging directory.
stage_path="$(rcmd "umask 077; mktemp -d $(printf '%q' "$home/.qt-deploy.XXXXXXXX")")" || die "创建部署暂存目录失败"
case "$stage_path" in "$home"/.qt-deploy.????????) stage="$stage_path" ;; *) die "暂存目录不符" ;; esac
new_version="$cur_version"
if [ "$do_binary" = 1 ]; then
  say "上传程序并校验 SHA-256"
  rcmd "umask 077; cat > '$stage/candidate' && chmod 700 '$stage/candidate'" < "$binary" || die "上传程序没有成功"
  got="$(rcmd "sha256sum '$stage/candidate' && '$stage/candidate' version")" || die "无法核对暂存程序"
  [ "${got%% *}" = "$binary_sha" ] || die "上传的程序校验值不符"
  new_version="$(printf '%s\n' "$got" | tail -n 1 | awk '$1=="qt-king" {print $2}')"
  [ -n "$new_version" ] && { [ -z "$want_version" ] || [ "$want_version" = "$new_version" ]; } || die "上传的程序版本不符"
fi
for f in $changed_scripts; do
  rcmd "umask 077; cat > '$stage/$f' && chmod 700 '$stage/$f'" < "$here/$f" || die "上传脚本 ${f} 没有成功"
done
if [ "$do_env" = 1 ]; then
  rcmd "umask 077; cat > '$stage/settings'" < "$envfile" || die "上传配置没有成功"
fi

# Confirm the inspected release and operating phase again while holding the operation lock.
apply="$tmp/apply"
{
  printf '%s\n' 'set -eu -o pipefail' 'umask 077'
  printf 'round_idle_timeout=%q\n' "$round_idle_timeout"
  printf 'home=%q; stage=%q; new=%q; oldsha=%q; expected=%q; replace=%q; changed=%q; add_env=%q; during_ee=%q; phase=%q\n' \
    "$home" "$stage" "$new_version" "$(fact cur_sha)" "$binary_sha" "$do_binary" "$changed_scripts" "$do_env" "$during_ee" "$phase"
  printf '%s\n' "cat > \"\$stage/manifest\" <<'QT_DIGESTS'"
  for f in $runtime_scripts; do
    previous="$(fact "script_$f")"
    printf '%s %s %s\n' "$f" "$(sha256_of "$here/$f")" "${previous:--}"
  done
  echo QT_DIGESTS
  cat <<'REMOTE'
cd "$home"
unit=qt-king-sync.service
unitfile="/etc/systemd/system/$unit"
hash() { sha256sum -- "$1" | cut -c1-64; }
fail() { echo "!! $*" >&2; exit 1; }
service_field() { systemctl show "$unit" -p "$1" --value; }
restore_service=0
promoted=0
unit_touched=0
was=""
enabled=""
keep=""
installed_scripts=""
undo() {
  local rc=$? f
  trap - EXIT HUP TERM INT
  if [ "$rc" != 0 ]; then
    set +e
    if [ "$unit_touched" = 1 ] && [ "$was" != active ]; then systemctl stop "$unit"; fi
    if [ "$promoted" = 1 ] && [ -n "$keep" ]; then
      ln -- "$keep" "$stage/rollback" && mv -f -- "$stage/rollback" qt-king || echo "!! 自动恢复旧程序失败：$keep" >&2
    elif [ "$promoted" = 1 ]; then
      mv -f -- qt-king "$stage/failed-install" || echo "!! 撤回首次安装的程序失败" >&2
    fi
    for f in $installed_scripts; do
      if [ -f "$stage/old-$f" ]; then mv -f -- "$stage/old-$f" "scripts/$f"; else rm -f -- "scripts/$f"; fi
    done
    if [ "$unit_touched" = 1 ]; then
      if [ "$enabled" = disabled ] || [ "$enabled" = not-found ]; then systemctl disable "$unit" >/dev/null 2>&1; fi
      if [ -e "$stage/previous-unit" ] || [ -L "$stage/previous-unit" ]; then
        cp -a --remove-destination -- "$stage/previous-unit" "$unitfile" && systemctl daemon-reload
      elif [ -f "$stage/unit-was-absent" ] && [ -f "$unitfile" ]; then
        rm -f -- "$unitfile" && systemctl daemon-reload
      fi
    fi
    if [ "$restore_service" = 1 ]; then
      flock -u 8 2>/dev/null || true
      if [ "$promoted" = 1 ] || ! systemctl is-active --quiet "$unit"; then
        systemctl restart "$unit" || echo "!! 同步服务恢复失败" >&2
      fi
    fi
  fi
  exit "$rc"
}
trap undo EXIT
trap 'exit 1' HUP INT TERM
mkdir -p state
exec 9>>state/qt-switch-wrapper.lock
flock -w 300 9 || fail "没有等到部署锁或切换脚本仍在运行"
was="$(systemctl is-active "$unit" 2>/dev/null || true)"
if [ "$replace" = 1 ] || [ -n "$changed" ] || [ "$add_env" = 1 ] || [ "$was" != active ]; then
  exec 8>>state/lock
  echo "等同步锁（最多等 5 分钟）"
  flock -w 300 8 || fail "5 分钟内没有等到同步锁，没有换程序"
  current_phase=""
  if [ -e state/cutover.json ]; then
    current_phase="$(python3 -c 'import json; print(json.load(open("state/cutover.json"))["phase"])')" || fail "切换记录无法读取"
    [ "$current_phase" = ee ] || fail "切换停在中途，没有换程序"
  fi
  [ "$phase" = "$current_phase" ] || fail "预览以后切换阶段已经变化"
  [ "$replace:$current_phase" != 1:ee ] || [ "$during_ee" = 1 ] || fail "企业版期间换程序需要 --during-ee"
  if [ -e qt-king ]; then [ "$(hash qt-king)" = "$oldsha" ] || fail "预览后程序已变化"; else [ -z "$oldsha" ] || fail "当前程序已消失"; fi
  while read -r f desired previous; do
    old="-"
    [ ! -e "scripts/$f" ] || old="$(hash "scripts/$f")"
    [ "$old" = "$previous" ] || fail "预览后脚本 $f 已变化"
    if [ -f "$stage/$f" ]; then
      [ "$(hash "$stage/$f")" = "$desired" ] || fail "脚本 $f 校验值不符"
      [ ! -e "scripts/$f" ] || cp -p -- "scripts/$f" "$stage/old-$f"
    fi
  done < "$stage/manifest"
  if [ "$replace" = 1 ]; then
    [ "$(hash "$stage/candidate")" = "$expected" ] || fail "持锁校验程序失败"
    if [ -x qt-king ]; then
      old="$(./qt-king version | awk '$1=="qt-king"{print $2}')"
      [[ "$old" =~ ^[a-zA-Z0-9._-]+$ && "$new" =~ ^[a-zA-Z0-9._-]+$ ]] || fail "版本无效"
      mkdir -p "diagnostics/state-before-$new"
      saved="$(mktemp -d "diagnostics/state-before-$new/state-$(date +%Y%m%d-%H%M%S)-XXXXXX")"
      cp -a state/. "$saved/" || fail "状态留底失败"
      keep="qt-king.$old"
      [ ! -e "$keep" ] || keep="qt-king.$old.$(date +%Y%m%d-%H%M%S)"
      ln -- qt-king "$keep" || fail "旧程序留底失败"
      if [ "$was" = active ]; then
        restore_service=1
        systemctl stop "$unit" || fail "停止同步服务失败"
        [ "$(systemctl is-active "$unit" || true)" = inactive ] || fail "同步服务尚未退出"
      fi
    fi
    mv -f -- "$stage/candidate" qt-king || fail "换程序没有成功"
    promoted=1
    echo "已换上 ${new}，旧程序留作 ${keep:-无}"
    echo "@kept=$keep"
  fi
  for f in $changed; do
    installed_scripts="$f $installed_scripts"
    mv -f -- "$stage/$f" "scripts/$f"
  done
  if [ "$add_env" = 1 ]; then ln -- "$stage/settings" .env || fail ".env 已存在或无法创建"; fi
  while read -r f desired previous; do [ "$(hash "scripts/$f")" = "$desired" ] || fail "已安装脚本 $f 校验值不符"; done < "$stage/manifest"
  flock -u 8
fi
[ "$(hash qt-king)" = "$expected" ] || fail "已安装的程序与发布计划不符"
./qt-king init --home "$home" | sed 's/^/  /'
if ! miss="$(./qt-king service install --home "$home" 2>&1 >/dev/null)"; then
  [ "$was" != active ] || fail "新程序无法读取现行服务配置：$miss"
  echo "!! .env 还不完整，同步服务没有启动：$miss"
  echo "@service=skipped"
  exit 0
fi
enabled="$(systemctl is-enabled "$unit" 2>/dev/null || true)"
[ -n "$enabled" ] || enabled=not-found
if [ -e "$unitfile" ] || [ -L "$unitfile" ]; then cp -a -- "$unitfile" "$stage/previous-unit"; else touch "$stage/unit-was-absent"; fi
unit_touched=1
if systemctl cat "$unit" >/dev/null 2>&1 && { [ ! -f "$unitfile" ] || [ "$(./qt-king service print --home "$home")" = "$(cat "$unitfile")" ]; }; then
  systemctl is-enabled "$unit" >/dev/null 2>&1 || systemctl enable "$unit"
  systemctl is-active --quiet "$unit" || systemctl start "$unit"
else
  ./qt-king service install --execute --home "$home"
fi
now="$(systemctl is-active "$unit")"
[ "$now" = active ] || fail "同步服务启动失败"
pid="$(service_field MainPID)"
invocation="$(service_field InvocationID)"
[[ "$pid" =~ ^[1-9][0-9]*$ && "$invocation" =~ ^[a-fA-F0-9]{32}$ ]] || fail "无法确定同步进程身份"
[ "$(hash "/proc/$pid/exe")" = "$expected" ] || fail "运行中进程的校验值不符"
echo "@service=$now"
if [ -f state/cutover.json ]; then
  direction="$(python3 -c 'import json,sys; r=json.load(open("state/cutover.json")); sys.exit("切换阶段已变化") if r.get("phase")!="ee" else print("reverse" if r.get("reverse") else "paused")')"
else
  direction=forward
fi
echo "@direction=$direction"
if [ "$direction" = paused ]; then
  echo "本轮企业版期间已明确关闭反向同步，没有同步轮次可验收"
elif [ "$was" != active ] || [ "$replace" = 1 ]; then
  echo "等新进程按当前方向完成首轮同步（连续 ${round_idle_timeout} 秒没有新进度时回退）"
  prefix=""; progress_dir="正向"
  if [ "$direction" = reverse ]; then prefix="反向"; progress_dir="反向"; fi
  idle_since=$SECONDS; round_id=""; progress_seq=0; cursor_arg=""
  while :; do
    status="$(journalctl -u "$unit" _SYSTEMD_INVOCATION_ID="$invocation" _PID="$pid" -o cat --no-pager --show-cursor ${cursor_arg:+"$cursor_arg"} |
      awk -v dir="$progress_dir" -v id="$round_id" -v seq="$progress_seq" -v cursor="$stage/round.cursor" '
        /^-- cursor: / {print $3 > cursor; next}
        !round && /一轮成功：|一轮未成功：|本轮没有执行|同步没有成功|本轮跳过|已暂停：/ {round=$0}
        /^[0-9: -]*同步进度 / && NF >= 4 && $(NF-2) == dir && $NF ~ /^[1-9][0-9]*$/ {
          if (id == "") id=$(NF-1)
          if ($(NF-1) == id && $NF+0 > seq+0) {seq=$NF; advanced=1}
        }
        END {if (round) print "round " round; else if (advanced) print "progress " id " " seq}
      ')" || fail "读不到新进程的同步日志"
    [ "$(service_field InvocationID)" = "$invocation" ] && [ "$(service_field MainPID)" = "$pid" ] || fail "首轮完成前同步进程已退出"
    case "$status" in
      "round "*) round="${status#round }"; break ;;
      "progress "*) read -r round_id progress_seq <<< "${status#progress }"; idle_since=$SECONDS ;;
    esac
    if [ -s "$stage/round.cursor" ]; then
      read -r cursor < "$stage/round.cursor"
      cursor_arg="--after-cursor=$cursor"
    fi
    left=$((round_idle_timeout - (SECONDS - idle_since)))
    [ "$left" -gt 0 ] || fail "新进程连续 ${round_idle_timeout} 秒没有首轮同步进度"
    sleep "$((left < 10 ? left : 10))"
  done
  printf '%s\n' "$round" | grep -Eq "^[0-9: -]*${prefix}(全量|增量)一轮成功：" || fail "新进程首轮未按预期方向成功：$round"
  echo "新进程 PID=${pid}，首轮已验收：$round"
fi
echo "@pid=$pid"
echo "@invocation=$invocation"
REMOTE
} > "$apply"
rsh < "$apply" > "$tmp/apply.out" 2>&1; apply_rc=$?
grep -v '^@' "$tmp/apply.out"
[ "$apply_rc" = 0 ] || die "在管理机上换程序或安装服务失败，见上"
service="$(sed -n 's/^@service=//p' "$tmp/apply.out" | tail -n 1)"
kept="$(sed -n 's/^@kept=//p' "$tmp/apply.out" | tail -n 1)"
pid="$(sed -n 's/^@pid=//p' "$tmp/apply.out" | tail -n 1)"
invocation="$(sed -n 's/^@invocation=//p' "$tmp/apply.out" | tail -n 1)"

finish_log() {
  # 这一行的时间用管理机的时钟，和它上面别的日志一致
  printf '部署 %s 开始于 %s：程序 %s → %s%s；更新的脚本：%s；同步服务 %s\n' "$host" "$started" "${cur_version:-无}" "${new_version:-?}" \
    "$([ $do_binary = 1 ] || echo '（没有换）')" "${changed_scripts:- 无}" "$service" \
    | rcmd "umask 077; mkdir -p $(printf '%q' "$home/logs") && IFS= read -r line && printf '%s %s\\n' \"\$(date '+%F %T')\" \"\$line\" >> $(printf '%q' "$home/logs/qt-deploy.log")" || true
}

if [ "$service" = "skipped" ]; then
  finish_log
  echo
  say "程序和脚本已放好，同步服务没有启动。在管理机上填好 ${home}/.env（参照上面列出的项），再执行一次本脚本即可"
  exit 3
fi
[ "$service" = "active" ] || { finish_log; die "同步服务没有运行起来。在管理机上执行 journalctl -u qt-king-sync.service -n 30 查看原因"; }

# ---- 补全切换要用的配置。脚本经这条连接传过去执行，管理机上不用另放 ----
if [ $env_fill = 1 ]; then
  say "补全 .env 里切换要用的配置（空着的才填，口令不显示）"
  rcmd "bash -s -- --home $(printf '%q' "$home") --execute" < "$here/qt_env.sh" > "$tmp/envfill" 2>&1; envfill_rc=$?
  grep -v -E '^运行目录|^$' "$tmp/envfill" | sed 's/^/  /' | cut -c1-300
  case "$envfill_rc" in
    0) ;;
    3) echo "  还有要人决定的项（见上）。它们是切换的前提，不影响同步" ;;
    *) echo "  这次没有补成（见上）。不影响同步，切换之前要处理" ;;
  esac
fi

# ---- 第五步：生成环境清单，执行检查 ----
say "生成环境清单"
rcmd "cd $(printf '%q' "$home") && ./qt-king inventory --home $(printf '%q' "$home")" > "$tmp/inv" 2>"$tmp/inv.err" || { say "注意：环境清单没有生成：$(head -n 1 "$tmp/inv.err")"; : > "$tmp/inv"; }
if [ -s "$tmp/inv" ]; then
  echo "  清单 $(wc -l < "$tmp/inv" | tr -d ' ') 行，已保存在管理机的 ${home}/inventory/ 下"
  if [ -n "$invout" ]; then cp "$tmp/inv" "$invout" && echo "  本机另存了一份：${invout}"; fi
fi

say "执行 ${home}/scripts/qt_check.sh"
rcmd "$(printf '%q' "$home/scripts/qt_check.sh") --deployment" > "$tmp/check" 2>&1; check_rc=$?
grep -E '^\[不通过\]|^\[注意\]|^结论' "$tmp/check" | sed 's/^/  /'

# 只读预览：让部署的人当场看到常驻服务之后会自动整理掉什么。新装上的第一天它只预告，不动手。
say "运行目录的自动整理（只读预览，现在什么都不动）"
if rcmd "cd $(printf '%q' "$home") && ./qt-king tidy --home $(printf '%q' "$home")" > "$tmp/tidy" 2>&1; then
  grep -v -E '^运行目录|^规则|^      |^$|^预览结束' "$tmp/tidy" | sed 's/^/  /' | cut -c1-300
else
  die "整理预览失败：$(head -n 1 "$tmp/tidy" | cut -c1-200)"
fi
if ! grep -q '^自动整理：关' "$tmp/tidy" && rcmd "cd $(printf '%q' "$home") && ./qt-king help" > "$tmp/help" && grep -Fq 'tidy [--next' "$tmp/help"; then
  say "下次定时整理的预计清单（按现有文件推算）"
  rcmd "cd $(printf '%q' "$home") && ./qt-king tidy --next --home $(printf '%q' "$home")" > "$tmp/next" 2>&1 || die "无法推算下一次整理：$(head -n 1 "$tmp/next")"
  grep -E '^按当前目录|^这次要做|^没有需要整理|^  (收起|删除|截短)' "$tmp/next" | cut -c1-300
fi
if [ "$check_rc" != 0 ] && [ "$check_rc" != 4 ]; then
  finish_log
  die "部署验收失败：环境检查返回 ${check_rc}，见上"
fi
identity="$(rcmd "systemctl show qt-king-sync.service -p InvocationID --value && sha256sum /proc/$pid/exe")" || die "验收期间进程已变化"
[ "$(printf '%s\n' "$identity" | head -1)" = "$invocation" ] && [ "$(printf '%s\n' "$identity" | tail -1 | cut -c1-64)" = "$binary_sha" ] || die "验收期间运行进程已变化"
finish_log

echo
say "部署完成：${host} 上的程序是 ${new_version}，同步服务在运行"
[ $check_rc = 0 ] || echo "  检查里有不通过的项（见上）。它们是切换的前提，不影响日常同步"
echo "  以后在管理机上：检查用 ${home}/scripts/qt_check.sh，切换用 ${home}/scripts/qt_switch.sh"
echo "  写进环境记录的变更表可以用这一行："
printf '  | %s | 管理机 `%s` 的 `%s` | 用 `scripts/qt_deploy.sh` 部署：程序%s，脚本%s | %s → %s | （填执行人） | 同步服务 active，`qt_check.sh` 退出码 %s | %s |\n' \
  "$started" "$host" "$home" "$([ $do_binary = 1 ] && echo 已换 || echo 未变)" "$([ -n "$changed_scripts" ] && echo "更新了$changed_scripts" || echo 未变)" \
  "${cur_version:-无}" "$new_version" "$check_rc" "$([ -n "$kept" ] && echo "停同步服务，把 \`$kept\` 换回 \`qt-king\` 再启动" || echo '不需要')"
exit 0
