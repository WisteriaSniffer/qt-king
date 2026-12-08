#!/usr/bin/env bash
# 在 CE 和企业版之间切换青藤的数据源。它只是按固定顺序调用 qt-king，并把输出存进 logs/。
# 在管理机上以运行同步服务的账号执行。
#
#   qt_switch.sh status                查看现在连的是哪一端、有没有进行中的切换、最近的切换日志
#   qt_switch.sh to-ee                 切到企业版之前的准备和预览：取快照、备份 CE、登录探测、预览。不停服
#   qt_switch.sh to-ee --execute       执行切到企业版。要先做过上一条并且预览通过
#   qt_switch.sh to-ce                 切回 CE 的预览。不停服
#   qt_switch.sh to-ce --execute       执行切回 CE
#   qt_switch.sh follow                重新跟上一次还在运行的切换的输出
#
# 选项：
#   --home 目录     qt-king 的运行目录。脚本放在运行目录或它的 scripts/ 下时不用指定，否则默认 /data/king
#   --yes           执行前不再要求输入 yes
#   --quick         to-ee 的准备阶段跳过会全表扫描的检查
#   --readers 数    to-ee 的准备阶段备份 CE 时读一张大表同时用的连接数，1 到 16，不给时用 qt-king 的默认值 8。
#                   管理机还兼着别的重要角色时调小；数据量大、担心在 undo_retention 之内读不完时调大
#   --accept-loss   只用于 to-ce：CE 没有追上企业版时仍然切回，没有写回 CE 的改动丢弃
#
# 带 --execute 的命令会停服约十分钟。真正的切换在后台运行，输出存进 logs/，
# 所以终端断开或按 Ctrl-C 都不会打断它，重新登录后用 follow 或 status 接着看。
# 中途失败时，排除原因后原样重新执行同一条命令，qt-king 从断点继续。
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
action=""
execute=0
assume_yes=0
quick=0
accept_loss=0
readers=""
while [ $# -gt 0 ]; do
  case "$1" in
    status|to-ee|to-ce|follow) [ -z "$action" ] || { echo "只能给一个动作" >&2; exit 2; }; action="$1"; shift ;;
    --home) [ $# -ge 2 ] || { echo "--home 后面要跟目录" >&2; exit 2; }; home="$2"; shift 2 ;;
    --execute) execute=1; shift ;;
    --yes) assume_yes=1; shift ;;
    --quick) quick=1; shift ;;
    --accept-loss) accept_loss=1; shift ;;
    --readers) [ $# -ge 2 ] || { echo "--readers 后面要跟连接数" >&2; exit 2; }; readers="$2"; shift 2 ;;
    -h|--help) sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "不认识的参数：$1。用 --help 看用法" >&2; exit 2 ;;
  esac
done
[ -n "$action" ] || { sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
[ "$accept_loss" = 0 ] || [ "$action" = "to-ce" ] || { echo "--accept-loss 只用于 to-ce" >&2; exit 2; }
if [ -n "$readers" ]; then
  { [ "$action" = "to-ee" ] && [ "$execute" = 0 ]; } || { echo "--readers 只用于 to-ee 的准备阶段（不带 --execute）" >&2; exit 2; }
  case "$readers" in
    [1-9]|1[0-6]) ;;
    *) echo "--readers 要 1 到 16 的整数" >&2; exit 2 ;;
  esac
fi

home="$(cd "$home" 2>/dev/null && pwd -P)" || { echo "运行目录 $home 不存在或进不去" >&2; exit 2; }
cd "$home" || exit 2
bin="$home/qt-king"
[ -x "$bin" ] || { echo "没有可执行的 $bin" >&2; exit 2; }
umask 077
guard() { python3 -B "$here/qt_guard.py" "$1" "$home" "${@:2}"; }

say() { printf '%s %s\n' "$(date '+%F %T')" "$*"; }
die() { printf '%s 停止：%s\n' "$(date '+%F %T')" "$*" >&2; exit 1; }

phase=""
round_reverse=""
round_snapshot=""
load_record() {
  local record
  record="$(guard record)" || die "无法读取本轮切换记录"
  phase="$(printf '%s\n' "$record" | sed -n '1p')"
  round_reverse="$(printf '%s\n' "$record" | sed -n '2p')"
  round_snapshot="$(printf '%s\n' "$record" | sed -n '3p')"
}

# 正在运行的切换进程，没有时为空。
running_switch() { pgrep -f 'qt-king switch to-(ee|ce) .*--execute' 2>/dev/null | head -n 1; }

newest_log() { ls -t "$home"/logs/qt-switch-to-*.log 2>/dev/null | head -n 1; }

# step 说明 命令...：执行一步，输出同时进日志，失败就停。
prepare_log=""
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

step() {
  local what="$1"; shift
  say "== $what" | tee -a "$prepare_log"
  "$@" 2>&1 | tee -a "$prepare_log"
  local results=("${PIPESTATUS[@]}")
  local code="${results[0]}"
  [ "${results[1]}" = 0 ] || die "无法保存本轮日志 $prepare_log"
  [ "$code" = 0 ] || die "“${what}”没有通过（退出码 ${code}）。输出在 ${prepare_log}。这次准备到此为止，没有停服，没有改集群；已经建出的快照和备份不会被使用，排除原因后重新执行准备"
}

confirm() {
  [ "$assume_yes" = 1 ] && return 0
  [ -t 0 ] || die "没有终端可以确认。确认无误后加 --yes"
  printf '%s\n输入 yes 继续，其他任何输入都取消：' "$1"
  local answer; read -r answer
  [ "$answer" = "yes" ] || die "已取消，没有做任何改动"
}

# run_switch 方向 其余参数...：在后台执行真正的切换，并跟着它的输出。
run_switch() {
  local direction="$1"; shift
  local log="$home/logs/qt-switch-$direction-$(date +%Y%m%d-%H%M%S)-$$.log"
  guard launch "$log" "$phase" "$round_snapshot" "$direction" "$@" || die "后台切换未启动，见上方错误"
  say "切换在后台运行，输出存在 $log"
  say "终端断开不影响它。重新登录后执行：$self follow"
  guard follow "$log"; local code=$?
  echo
  if [ "$code" = 0 ]; then
    say "qt-king 报告完成"
  else
    say "qt-king 没有完成（退出码 ${code}）。不要急着换命令：先看上面最后的报错，排除原因后原样重新执行，它从断点继续"
  fi
  return "$code"
}

show_status() {
  local status=0 result
  say "程序 $("$bin" version 2>/dev/null)"
  guard route || status=1
  load_record
  if [ -z "$phase" ]; then
    say "没有进行中的切换记录"
  else
    say "切换记录：阶段 ${phase}，反向同步 ${round_reverse}，快照 $round_snapshot"
    case "$phase" in
      ee) say "本地记录为企业版承载阶段。切回：$self to-ce" ;;
      stopping-ee|publishing-ee|resuming-ee) say "切到企业版做到一半。继续：$self to-ee --execute" ;;
      stopping-ce|publishing-ce|resuming-ce) say "切回 CE 做到一半。继续：$self to-ce --execute" ;;
    esac
  fi
  local pid log; log="$(newest_log)"; pid="$(running_switch)"
  if [ -n "$log" ] && guard running "$log"; then
    say "本次后台切换正在运行。跟它的输出：$self follow"
  elif [ -n "$pid" ]; then
    say "发现 qt-king 切换进程 ${pid}"
  else
    say "现在没有切换在运行"
  fi
  echo
  result="$(sync_status)" || status=1
  printf '%s\n' "$result" | sed -n '1,6p' | cut -c1-400
  if [ -n "$log" ]; then
    echo; say "最近一次切换的输出 $log 的最后几行："
    grep -v '^qt-switch-exit=' "$log" | tail -n 8 | cut -c1-300
  fi
  return "$status"
}

case "$action" in
to-ee|to-ce)
  mkdir -p "$home/state" "$home/logs" || die "无法建立运行目录"
  exec 9>>"$home/state/qt-switch-wrapper.lock" || die "无法打开脚本锁"
  guard lock || die "无法取得本轮操作锁"
  kind="$(guard build)" || die "该构建不能用于切换"
  ;;
esac

case "$action" in
status)
  show_status
  ;;

follow)
  log="$(newest_log)"
  [ -n "$log" ] || die "logs/ 下还没有切换的输出"
  if grep -q '^qt-switch-exit=' "$log"; then
    say "最近一次切换已经结束，输出在 $log"
    grep -v '^qt-switch-exit=' "$log" | tail -n 30 | cut -c1-300
    exit "$(sed -n 's/^qt-switch-exit=//p' "$log" | tail -n 1)"
  fi
  guard follow "$log"; exit $?
  ;;

to-ee)
  load_record
  [ -z "$(running_switch)" ] || die "已经有一个切换在运行。执行 $self follow 跟它的输出"
  case "$phase" in
    ee) die "青藤已经运行在企业版上。要切回执行 $self to-ce" ;;
    publishing-ce|resuming-ce) die "切回 CE 做到一半（阶段 ${phase}），配置已经开始发布，只能先把切回做完：$self to-ce --execute" ;;
  esac

  if [ -n "$phase" ]; then
    # stopping-ee、publishing-ee、resuming-ee：上次切出没有做完。stopping-ce：切回只做到停服，可以放弃切回、回到企业版。
    [ "$execute" = 1 ] || die "有一轮切换停在阶段 ${phase}。继续它：$self to-ee --execute"
    what="继续上一次没有做完的切到企业版（阶段 ${phase}，快照 ${round_snapshot}）"
    [ "$phase" = "stopping-ce" ] && what="放弃这次切回，在企业版上把组件恢复起来（阶段 stopping-ce，配置仍指向企业版）"
    confirm "将要：$what"
    run_switch to-ee; exit $?
  fi

  if [ "$execute" = 0 ]; then
    # 准备和预览。这一段不停服，不改集群，不改数据库；会在运行目录下新建一份快照和一份 CE 备份。
    snap="ce-$(date +%Y%m%d-%H%M%S)-$$"
    prepare_log="$home/logs/qt-switch-prepare-$snap.log"
    say "切到企业版之前的准备和预览，快照名 ${snap}，输出同时存在 $prepare_log"
    reverse="$(guard reverse)" || die "无法确认反向同步设置"
    printf '%s\n' "$snap" > "$home/state/qt-switch-prepared.new" &&
      mv -f "$home/state/qt-switch-prepared.new" "$home/state/qt-switch-prepared" || die "无法记录本轮准备"
    step "检查所有业务出口" guard egress
    step "副本是否可以切换（sync status）" sync_status
    if [ "$quick" = 1 ]; then
      step "实施前检查（check）" "$bin" check --home "$home"
    else
      step "实施前检查（check --full）" "$bin" check --full --home "$home"
    fi
    step "取配置快照并准备候选配置" "$bin" switch snapshot --name "$snap" --home "$home"
    if [ "$reverse" = "on" ]; then
      mkdir -p "$home/backups" && chmod 700 "$home/backups" || die "建不了 $home/backups"
      arch="$home/backups/$snap.qtb"
      say "反向同步打开：企业版期间 CE 会被改写，先把现在的 CE 备份到 $arch" | tee -a "$prepare_log"
      df -h "$home/backups" | tee -a "$prepare_log"
      if [ "$kind" = bound ]; then
        step "备份 CE 并绑定到这一轮" "$bin" backup full --snapshot "$snap" --archive "$arch" ${readers:+--readers "$readers"} --home "$home"
      else
        step "备份 CE" "$bin" backup full --archive "$arch" ${readers:+--readers "$readers"} --home "$home"
      fi
    else
      say "REVERSE_SYNC=off：切回时企业版期间的改动会丢弃，CE 在这期间不变，这里不做备份" | tee -a "$prepare_log"
    fi
    step "记录本轮恢复依据" guard proof "$snap" "$prepare_log" "$kind" "$reverse"
    step "停止和恢复的顺序" "$bin" switch plan --snapshot "$snap" --home "$home"
    step "从业务出口用应用账号登录企业版" "$bin" switch probe --snapshot "$snap" --home "$home"
    step "切到企业版的预览（只读）" "$bin" switch to-ee --snapshot "$snap" --home "$home"
    mv "$home/snapshots/$snap/prepared-by-qt-switch.pending" "$home/snapshots/$snap/prepared-by-qt-switch" || die "无法发布本轮准备记录"
    echo
    say "准备和预览全部通过，快照 ${snap}。"
    say "在选定的时间执行：$self to-ee --execute"
    say "执行时会停服约十分钟，控制台约四五分钟打不开。受管组件之外如果还有程序在写这些库，要在那之前一并停掉。"
    exit 0
  fi

  # 执行：用最近一次准备并预览通过、还没有用过的快照。
  snap="$(guard current)" || die "请重新完成本轮准备和预览"
  made="$(date -r "$home/snapshots/$snap/prepared-by-qt-switch" '+%F %T' 2>/dev/null)"
  age_note=""
  if [ -n "$(find "$home/snapshots/$snap/prepared-by-qt-switch" -mmin +1440 2>/dev/null)" ]; then
    age_note="这份快照是一天以前准备的。CE 上的配置或数据如果变过，建议重新执行 $self to-ee 再来。"
  fi
  confirm "将要：把青藤切到企业版。使用快照 ${snap}（准备于 ${made}）。停服约十分钟。$age_note"
  run_switch to-ee --snapshot "$snap"; code=$?
  if [ "$code" = 0 ]; then
    say "青藤现在运行在企业版上。看状态：$self status。切回：$self to-ce"
    say "企业版期间不要做产品升级，也不要让会话停在 CE 的业务库上。"
  fi
  exit "$code"
  ;;

to-ce)
  load_record
  [ -z "$(running_switch)" ] || die "已经有一个切换在运行。执行 $self follow 跟它的输出"
  [ -n "$phase" ] || die "没有进行中的切换记录。用 status 核对活动配置"
  extra=""
  [ "$accept_loss" = 1 ] && extra="--accept-loss"

  if [ "$execute" = 0 ]; then
    say "切回 CE 的预览（只读），阶段 ${phase}，反向同步 ${round_reverse}，快照 $round_snapshot"
    if [ "$phase" = "ee" ] && [ "$round_reverse" = "on" ]; then
      sync_status | sed -n '1,6p' | cut -c1-400
    fi
    # shellcheck disable=SC2086
    "$bin" switch to-ce $extra --home "$home"; code=$?
    echo
    if [ "$code" = 0 ]; then
      say "预览通过。在选定的时间执行：$self to-ce --execute"
    else
      say "预览没有通过，原因见上。常见的是 CE 还没有追上企业版：等下一轮反向同步成功后再预览"
    fi
    exit "$code"
  fi

  what="把青藤切回 CE。停服约十分钟。"
  case "$phase" in
    ee) [ "$round_reverse" = "on" ] && what="$what 停服后先按企业版把 CE 精确核对一致，企业版期间的数据保留在 CE。" || what="$what 这一轮关掉了反向同步，企业版期间的改动会丢弃。" ;;
    stopping-ee|publishing-ee) what="放弃这次切出，把组件在 CE 上恢复起来（阶段 ${phase}）。" ;;
    resuming-ee) what="$what 上一次切出停在恢复组件这一步，配置已经指向企业版，这里按完整的切回处理。" ;;
    *) what="继续上一次没有做完的切回（阶段 ${phase}）。" ;;
  esac
  [ "$accept_loss" = 1 ] && what="$what 加了 --accept-loss：还没有写回 CE 的改动会丢弃。"
  confirm "将要：$what"
  # shellcheck disable=SC2086
  run_switch to-ce $extra; code=$?
  if [ "$code" = 0 ]; then
    say "青藤现在连着 CE。常驻服务的下一轮会重建基线，十分钟左右之后执行 $self status，应显示可以安排切换。"
    "$bin" log changes --home "$home" 2>/dev/null | tail -n 6 | cut -c1-200
  fi
  exit "$code"
  ;;
esac
