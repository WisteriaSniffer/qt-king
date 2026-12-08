"""验证 qt_check.sh 和 qt_switch.sh 调用 qt-king 的顺序和分支；qt-king 由本地替身提供，不连接任何真实系统。"""
import os
import json
import shutil
import time
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
PASSWORD = "FixtureOnly-s3cret"
CE_PASSWORD = "FixtureOnly-ce#pw"
EE_PASSWORD = "FixtureOnly-ee!pw"

# 替身客户端：口令只能从环境变量来。把登录名和口令是否正确记下来，命令行原样记进 logins。
CLIENT = r"""#!/usr/bin/env bash
dir="$(cd "$(dirname "$0")/.." && pwd)"
printf '%s\n' "$*" >> "$dir/logins"
user=""; while [ $# -gt 0 ]; do case "$1" in -u*) user="${1#-u}";; esac; shift; done
want="$(sed -n "s/^$user=//p" "$dir/accounts")"
[ -n "$want" ] && [ "${MYSQL_PWD:-}" = "$want" ] && { echo "5.7.25-OceanBase-stub"; exit 0; }
echo "ERROR 1045 (42000): Access denied for user '$user'" >&2; exit 1
"""

# 替身：把每次调用记进 calls，用 state/cutover.json 模拟切换记录。STUB_FAIL 指定哪一步失败。
STUB = r"""#!/usr/bin/env bash
home=""; words=""; execute=0; snap=""; name=""; arch=""
printf '%s\n' "$*" >> "$(dirname "$0")/calls"
while [ $# -gt 0 ]; do case "$1" in
  --home) home="$2"; shift 2;; --execute) execute=1; shift;; --snapshot) snap="$2"; shift 2;;
  --archive) arch="$2"; shift 2;; --name) name="$2"; shift 2;; --readers) shift 2;; --*) shift;; *) words="$words $1"; shift;; esac; done
words="${words# }"; rec="$home/state/cutover.json"
case " ${STUB_FAIL:-} " in *" $words "*) echo "错误： 模拟的失败" >&2; exit 1;; esac
case "$words" in
  version) echo "qt-king ${STUB_VERSION:-50168d1}";;
  help) [ -n "${STUB_OLD:-}" ] || echo "switch to-ee [--execute] [--pause-for-backup]"; echo "反向同步默认打开";;
  check) echo "[通过] 1. 两端的身份";;
  "sync status") n=$(cat "$(dirname "$0")/status-calls" 2>/dev/null || echo 0); echo $((n + 1)) > "$(dirname "$0")/status-calls"
    if [ "$n" -lt "${STUB_ROUND_RUNNING:-0}" ]; then printf '副本现在不能用于切换：\n  - 最近一轮没有成功（）\n'; exit 1; fi
    echo "副本满足停服前的条件，可以安排切换。";;
  "switch snapshot") mkdir -p "$home/snapshots/$name"; printf '{"changeId":"%s","namespaceUID":"ns-1"}\n' "$name" > "$home/snapshots/$name/snapshot.json";;
  "backup full"|"backup verify")
    [ "$words" != "backup full" ] || { printf 'fixture rows' > "$arch"; chmod 600 "$arch"; }
    [ -f "$arch" ] || exit 1
    seal="$(python3 -c 'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$arch")"
    echo "归档 CE qt，版本 4.2.0.0，快照 123，1 库、1 表、1 行，业务库 qt_titan，校验值 ${seal}。";;
  "switch to-ee") if [ "$execute" = 1 ]; then
      [ -n "$snap" ] && s="$home/snapshots/$snap" || s="$(sed -n 's/.*"snapshot": *"\([^"]*\)".*/\1/p' "$rec")"
      : > "$s/release.json"; printf '{\n  "snapshot": "%s",\n  "phase": "ee",\n  "reverse": true\n}\n' "$s" > "$rec"; echo 完成
    else echo "预览结束，只读检查通过"; fi;;
  "switch to-ce") [ "$execute" = 1 ] && { rm -f "$rec"; echo 完成; } || echo "预览结束，只读检查通过";;
  *) echo ok;;
esac
"""


class Scripts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve() / "king"
        for sub in ("state", "logs", "snapshots", "bin"):
            (self.home / sub).mkdir(parents=True)
        self.home.chmod(0o700)
        stub = self.home / "qt-king"
        stub.write_text(STUB)
        stub.chmod(0o755)
        self.scripts = self.home / "scripts"
        self.scripts.mkdir()
        for name in ("qt_switch.sh", "qt_check.sh", "qt_guard.py", "qtcut.py"):
            shutil.copy2(SCRIPTS / name, self.scripts / name)
        (self.scripts / "ee_access.sh").write_text(
            '#!/bin/sh\ndir="$(dirname "$0")/.."\nprintf "%s|%s\\n" "$KUBECTL" "$*" >> "$dir/egress"\n'
            '[ ! -f "$dir/egress-out" ] || cat "$dir/egress-out"\nexit "${EGRESS_RC:-0}"\n')
        # All Kubernetes and authentication calls stay inside the fixture.
        (self.home / "bin" / "timeout").write_text('#!/bin/sh\nshift\nexec "$@"\n')
        (self.home / "bin" / "kubectl").write_text(
            '#!/bin/sh\ncase "$*" in *configmap/*) [ "${KUBE_FAIL:-0}" = 0 ] || exit 1; cat "$(dirname "$0")/../configs";; '
            '*) echo namespace/qtsa;; esac\n')
        self.routes("ce-service", "2881")
        (self.home / "bin" / "mysql").write_text(CLIENT)
        for name in ("timeout", "kubectl", "mysql"):
            (self.home / "bin" / name).chmod(0o755)
        # 一个本地监听的端口当作两端数据库的入口，另一个没人监听的端口当作连不上的地址。
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.addCleanup(self.listener.close)
        self.port = self.listener.getsockname()[1]
        closed = socket.socket()
        closed.bind(("127.0.0.1", 0))
        self.closed_port = closed.getsockname()[1]
        closed.close()
        (self.home / "accounts").write_text(f"root@qt={CE_PASSWORD}\nroot@biz#main={EE_PASSWORD}\napp@t#c={PASSWORD}\n")
        self.base = ["SCHEMAS=qt_titan", "CE_VERSION=4.2.0.0", "CE_ENDPOINT=ce-service:2881", "CE_HOST=127.0.0.1", f"CE_PORT={self.port}", "CE_TENANT=qt", "CE_USER=root", f"CE_PASSWORD='{CE_PASSWORD}'",
                     "EE_HOST=127.0.0.1", f"EE_PORT={self.port}", "EE_TENANT=biz", "EE_CLUSTER=main", "EE_USER=root", f"EE_PASSWORD={EE_PASSWORD}"]
        self.env_file("APP_HOST=127.0.0.1", f"APP_PORT={self.port}", "APP_LOGIN=app@t#c", f"APP_PASSWORD='{PASSWORD}'",
                      "PROBE_CONTAINERS='deployment/titan-backup/titan-backup=mysql'")
        (self.home / "logs" / "rounds.jsonl").write_text('{"id":"r","end":"2026-12-06T10:00:00+08:00","ok":true}\n')
        self.env = dict(os.environ, PATH=str(self.home / "bin") + os.pathsep + os.environ["PATH"])

    def routes(self, host, port):
        data = {"titan-java-config": {"java.properties": f"mysql.ip={host}\nmysql.port={port}\nmysql.clusterNodes={host}:{port}"},
                "titan-php-config": {"build.properties": f"db.web.ip={host}\ndb.web.port={port}\ndb.agent_monitor.ip={host}\ndb.agent_monitor.port={port}"},
                "patrol-config": {"settings.yml": f"application:\n  mysqlConfig:\n    addr: {host}:{port}"}}
        (self.home / "configs").write_text(json.dumps({"items": [{"metadata": {"name": k}, "data": v} for k,v in data.items()]}))

    def env_file(self, *lines, base=None):
        path = self.home / ".env"
        path.write_text("\n".join(list(self.base if base is None else base) + list(lines)) + "\n")
        path.chmod(0o600)

    def logins(self):
        path = self.home / "logins"
        return path.read_text().splitlines() if path.exists() else []

    def record(self, phase, reverse=True, snapshot="ce-old"):
        (self.home / "snapshots" / snapshot).mkdir(exist_ok=True)
        (self.home / "state" / "cutover.json").write_text(
            '{\n  "snapshot": "%s",\n  "phase": "%s",\n  "reverse": %s\n}\n' % (self.home / "snapshots" / snapshot, phase, str(reverse).lower()))

    def run_script(self, script, *args, **env):
        return subprocess.run(["bash", str(self.scripts / script), *args, "--home", str(self.home)], env=dict(self.env, **env),
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60)

    def calls(self):
        path = self.home / "calls"
        return path.read_text().splitlines() if path.exists() else []

    def commands(self):
        """每次调用里的命令词，去掉运行目录、快照名和归档路径这些每次不同的部分。"""
        out = []
        for line in self.calls():
            words = line.replace(str(self.home), "HOME").split()
            keep, skip = [], False
            for w in words:
                if skip:
                    skip = False
                    continue
                if w in ("--home", "--name", "--snapshot", "--archive"):
                    skip = True
                    if w in ("--snapshot",):
                        keep.append(w)
                    continue
                keep.append(w)
            out.append(" ".join(keep))
        return out

    # ---- qt_check.sh ----

    def test_check_passes_on_a_healthy_environment_and_never_prints_the_password(self):
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("结论：检查通过", r.stdout)
        self.assertIn("口令已填写", r.stdout)
        for secret in (PASSWORD, CE_PASSWORD, EE_PASSWORD):
            self.assertNotIn(secret, r.stdout)
            self.assertNotIn(secret, "\n".join(self.logins()))  # 口令不出现在客户端的命令行上
        for line in ("CE 的同步账号 root@qt 登录成功", "企业版的同步账号 root@biz#main 登录成功", "青藤切换后用的账号 app@t#c 登录成功",
                     f"管理机到 CE 127.0.0.1:{self.port} 能连上", "集群能访问，命名空间 qtsa 存在"):
            self.assertIn(line, r.stdout)
        self.assertEqual(len(self.logins()), 3)  # 每个账号只登录一次
        self.assertIn("check --home", "\n".join(self.calls()))
        self.assertNotIn("check --full", "\n".join(self.calls()))

    def test_check_reports_what_is_missing_for_a_switch(self):
        self.env_file("APP_HOST=127.0.0.1")
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 1)
        self.assertIn("还没有填写： APP_PORT APP_LOGIN APP_PASSWORD PROBE_CONTAINERS", r.stdout)

    def test_check_refuses_loose_permissions_and_failed_qt_king_checks(self):
        (self.home / ".env").chmod(0o644)
        r = self.run_script("qt_check.sh", "--quick", STUB_FAIL="check")
        self.assertEqual(r.returncode, 1)
        self.assertIn(".env 的权限是 644，应为 600", r.stdout)
        self.assertFalse(self.logins())
        (self.home / ".env").chmod(0o600)
        r = self.run_script("qt_check.sh", "--quick", STUB_FAIL="check")
        self.assertEqual(r.returncode, 1)
        self.assertIn("有没有通过的项", r.stdout)

    def test_check_during_the_enterprise_period_and_after_an_interrupted_switch(self):
        self.record("ee")
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("青藤现在运行在企业版上（阶段 ee），这一轮的反向同步是 on", r.stdout)
        self.assertNotIn("check --", "\n".join(self.calls()))  # 实施前检查只在 CE 上有意义
        self.record("publishing-ce")
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 1)
        self.assertIn("有一轮切换停在阶段 publishing-ce 没有做完", r.stdout)

    # ---- qt_switch.sh ----

    def test_prepare_runs_the_steps_in_order_and_binds_the_backup(self):
        r = self.run_script("qt_switch.sh", "to-ee")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(self.commands()[3:], [  # version、help 和 sync status
            "check --full", "switch snapshot", "backup full --snapshot", "switch plan --snapshot", "switch probe --snapshot",
            "switch to-ee --snapshot"], self.commands())
        self.assertNotIn("--execute", "\n".join(self.calls()))
        markers = list(self.home.glob("snapshots/*/prepared-by-qt-switch"))
        self.assertEqual(len(markers), 1)
        self.assertTrue((self.home / "backups" / (markers[0].parent.name + ".qtb")).exists())
        self.assertEqual(len(list(self.home.glob("logs/qt-switch-prepare-*.log"))), 1)

    def test_prepare_with_an_older_build_verifies_the_backup_separately(self):
        r = self.run_script("qt_switch.sh", "to-ee", "--quick", STUB_OLD="1")
        self.assertEqual(r.returncode, 0, r.stdout)
        commands = self.commands()
        self.assertIn("backup full", commands)
        self.assertNotIn("backup full --snapshot", commands)
        self.assertLess(commands.index("backup full"), commands.index("backup verify"))
        self.assertIn("check", commands)

    def test_prepare_passes_the_reader_count_to_the_backup_only(self):
        for old in ("", "1"):
            (self.home / "calls").unlink(missing_ok=True)
            r = self.run_script("qt_switch.sh", "to-ee", "--quick", "--readers", "2", STUB_OLD=old)
            self.assertEqual(r.returncode, 0, r.stdout)
            with_readers = [line for line in self.calls() if "--readers" in line]
            self.assertEqual(len(with_readers), 1, self.calls())
            self.assertTrue(with_readers[0].startswith("backup full "), with_readers)
            self.assertIn("--readers 2 ", with_readers[0])
        r = self.run_script("qt_switch.sh", "to-ee")
        self.assertNotIn("--readers", "\n".join(self.calls()[-8:]))  # 不给时不传，用 qt-king 自己的默认值
        for bad in (["to-ee", "--readers", "0"], ["to-ee", "--readers", "17"], ["to-ee", "--readers", "x"],
                    ["to-ee", "--execute", "--readers", "2"], ["to-ce", "--readers", "2"]):
            r = self.run_script("qt_switch.sh", *bad)
            self.assertEqual(r.returncode, 2, (bad, r.stdout))

    def test_prepare_skips_the_backup_only_when_reverse_sync_is_off(self):
        self.env_file("REVERSE_SYNC=off")
        r = self.run_script("qt_switch.sh", "to-ee")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("backup", " ".join(self.commands()))
        self.assertIn("这里不做备份", r.stdout)

    def test_a_failed_step_stops_the_preparation_and_leaves_nothing_to_execute(self):
        r = self.run_script("qt_switch.sh", "to-ee", STUB_FAIL="switch probe")
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有通过", r.stdout)
        self.assertEqual(list(self.home.glob("snapshots/*/prepared-by-qt-switch")), [])
        self.assertNotIn("switch to-ee", " ".join(self.commands()))
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有找到准备并预览通过、还没有用过的快照", r.stdout)

    def test_execute_needs_confirmation_and_uses_the_prepared_snapshot_once(self):
        self.assertEqual(self.run_script("qt_switch.sh", "to-ee").returncode, 0)
        snap = next(self.home.glob("snapshots/*/prepared-by-qt-switch")).parent.name
        r = self.run_script("qt_switch.sh", "to-ee", "--execute")  # 没有终端，也没有 --yes
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有终端可以确认", r.stdout)
        self.assertFalse((self.home / "state" / "cutover.json").exists())

        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(f"switch to-ee --snapshot {snap} --execute --home {self.home}", self.calls())
        self.assertIn("完成", r.stdout)
        self.assertIn('"phase": "ee"', (self.home / "state" / "cutover.json").read_text())

        r = self.run_script("qt_switch.sh", "to-ee")
        self.assertEqual(r.returncode, 1)
        self.assertIn("青藤已经运行在企业版上", r.stdout)

        r = self.run_script("qt_switch.sh", "to-ce", "--execute", "--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(f"switch to-ce --execute --home {self.home}", self.calls())
        self.assertFalse((self.home / "state" / "cutover.json").exists())
        # 用过的快照不能再用来切出。
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有找到准备并预览通过、还没有用过的快照", r.stdout)

    def test_a_failed_switch_reports_the_exit_code_and_keeps_the_output(self):
        self.assertEqual(self.run_script("qt_switch.sh", "to-ee").returncode, 0)
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes", STUB_FAIL="switch to-ee")
        self.assertEqual(r.returncode, 1)
        self.assertIn("模拟的失败", r.stdout)
        self.assertIn("原样重新执行", r.stdout)
        log = next(self.home.glob("logs/qt-switch-to-ee-*.log")).read_text()
        self.assertIn("qt-switch-exit=1", log)
        r = self.run_script("qt_switch.sh", "follow")
        self.assertEqual(r.returncode, 1)
        self.assertIn("最近一次切换已经结束", r.stdout)

    def test_interrupted_rounds_continue_with_the_recorded_snapshot(self):
        self.record("resuming-ee")
        r = self.run_script("qt_switch.sh", "to-ee")
        self.assertEqual(r.returncode, 1)
        self.assertIn("有一轮切换停在阶段 resuming-ee", r.stdout)
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(f"switch to-ee --execute --home {self.home}", self.calls())  # 不指定快照，由 qt-king 用这一轮绑定的

        self.record("publishing-ce")
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("只能先把切回做完", r.stdout)

    def test_return_preview_execute_and_accept_loss(self):
        r = self.run_script("qt_switch.sh", "to-ce")
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有进行中的切换记录", r.stdout)
        self.record("ee")
        r = self.run_script("qt_switch.sh", "to-ce")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("预览通过", r.stdout)
        self.assertNotIn("--execute", "\n".join(self.calls()))
        r = self.run_script("qt_switch.sh", "to-ce", "--execute", "--yes", "--accept-loss")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(f"switch to-ce --accept-loss --execute --home {self.home}", self.calls())
        r = self.run_script("qt_switch.sh", "to-ee", "--accept-loss")
        self.assertEqual(r.returncode, 2)


    def test_check_lists_every_exit_that_failed_not_only_the_last_few(self):
        lines = ["管理机 → 企业版 198.51.100.9:2883", "管理机 通，源地址 192.0.2.1", "业务 Pod → 企业版 198.51.100.9:2883"]
        lines += [f"titan-x{i} Pod网络，候选节点 node1 node2" for i in range(12)]
        lines += [f"候选节点 node{i} 10.0.0.{i}" for i in range(1, 9)]
        lines += [f"node1 Pod网络 titan-x{i} titan-x{i}-abc titan-x{i} OPEN bash" for i in range(12)]
        lines += ["node3 Pod网络 titan-event-srv titan-event-srv-1 titan-event-srv CLOSED bash"]
        lines += [f"node{i} Pod网络 未取得成功结果" for i in range(3, 9)]
        lines += ["结论：不通过，有不通或未测的业务出口。"]
        (self.home / "egress-out").write_text("\n".join(lines) + "\n")
        r = self.run_script("qt_check.sh", EGRESS_RC="1")
        for i in range(3, 9):
            self.assertIn(f"    node{i} Pod网络 未取得成功结果", r.stdout)
        self.assertIn("titan-event-srv CLOSED bash", r.stdout)
        self.assertIn("    管理机 通，源地址 192.0.2.1", r.stdout)
        self.assertIn("    结论：不通过", r.stdout)
        self.assertNotIn(" OPEN bash", r.stdout)
        self.assertNotIn("候选节点 node1", r.stdout)
        self.assertIn("[不通过] 有出口到", r.stdout)
        # 全部通过时仍只显示末尾几行
        (self.home / "egress-out").write_text("\n".join(lines[:35] + ["结论：通过。"]) + "\n")
        r = self.run_script("qt_check.sh")
        self.assertIn("    结论：通过。", r.stdout)
        self.assertNotIn("管理机 通，源地址", r.stdout)
        self.assertIn("[通过]   管理机和所有业务出口均已连通", r.stdout)

    def test_check_tries_a_wrong_password_once_and_then_stays_away_from_that_account(self):
        base = [line if not line.startswith("EE_PASSWORD=") else "EE_PASSWORD=wrong-value" for line in self.base]
        self.env_file("APP_HOST=127.0.0.1", f"APP_PORT={self.port}", "APP_LOGIN=app@t#c", f"APP_PASSWORD='{PASSWORD}'",
                      "PROBE_CONTAINERS='x/y'", base=base)
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 1)
        self.assertIn("企业版的同步账号 root@biz#main 登录被拒绝：登录名或口令不对。只试了这一次", r.stdout)
        self.assertIn("为了不重复试错，这次跳过", r.stdout)
        self.assertEqual(sum("root@biz#main" in line for line in self.logins()), 1)
        self.assertNotIn("check --", "\n".join(self.calls()))  # qt-king check 会再用这个账号登录，所以不执行
        self.assertNotIn("wrong-value", r.stdout)

    def test_check_does_not_log_in_where_it_cannot_connect(self):
        base = [line if not line.startswith("EE_PORT=") else f"EE_PORT={self.closed_port}" for line in self.base]
        self.env_file("APP_HOST=127.0.0.1", f"APP_PORT={self.port}", "APP_LOGIN=app@t#c", f"APP_PASSWORD='{PASSWORD}'",
                      "PROBE_CONTAINERS='x/y'", base=base)
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 1)
        self.assertIn(f"管理机到企业版入口 127.0.0.1:{self.closed_port} 连不上", r.stdout)
        self.assertIn("企业版入口连不上，没有试登录", r.stdout)
        self.assertEqual(sum("root@biz#main" in line for line in self.logins()), 0)
        self.assertIn("CE 的同步账号 root@qt 登录成功", r.stdout)

    def test_the_application_account_is_not_tried_twice_when_it_is_the_sync_account(self):
        self.env_file("APP_HOST=127.0.0.1", f"APP_PORT={self.port}", "APP_LOGIN=root@biz#main", f"APP_PASSWORD={EE_PASSWORD}",
                      "PROBE_CONTAINERS='x/y'")
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("是同一个，口令相同，不重复登录", r.stdout)
        self.assertEqual(len(self.logins()), 2)

    def test_legacy_execution_reopens_the_original_archive_and_never_falls_back(self):
        with (self.home / ".env").open("a") as f:
            f.write("REVERSE_SYNC=on  \r\n")
        old = {"STUB_OLD": "1"}
        self.assertEqual(self.run_script("qt_switch.sh", "to-ee", **old).returncode, 0)
        archive = next(self.home.glob("backups/*.qtb"))
        original = archive.read_bytes()
        archive.unlink()
        for content in (None, b"different valid fixture archive"):
            if content is not None:
                archive.write_bytes(content)
                archive.chmod(0o600)
            self.assertNotEqual(self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes", **old).returncode, 0)
            self.assertFalse(any(c.startswith("switch to-ee") and "--execute" in c for c in self.calls()))
        archive.write_bytes(original)
        self.assertNotEqual(self.run_script("qt_switch.sh", "to-ee", EGRESS_RC="1", **old).returncode, 0)
        self.assertNotEqual(self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes", **old).returncode, 0)

    def test_prepare_with_reverse_off_cannot_execute_after_it_is_enabled(self):
        env = self.home / ".env"
        env.write_text(env.read_text() + "REVERSE_SYNC=off\n")
        self.assertEqual(self.run_script("qt_switch.sh", "to-ee", STUB_OLD="1").returncode, 0)
        self.assertFalse(list(self.home.glob("backups/*.qtb")))
        env.write_text(env.read_text().replace("REVERSE_SYNC=off", "REVERSE_SYNC=on"))
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes", STUB_OLD="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(any(c.startswith("switch to-ee") and "--execute" in c for c in self.calls()))

    def test_full_egress_is_required_before_backup_and_before_a_fresh_stop(self):
        r = self.run_script("qt_switch.sh", "to-ee", "--quick", EGRESS_RC="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(list(self.home.glob("snapshots/*")))
        self.assertFalse(any(c.startswith("backup full") for c in self.calls()))
        self.assertEqual(self.run_script("qt_switch.sh", "to-ee").returncode, 0)
        r = self.run_script("qt_switch.sh", "to-ee", "--execute", "--yes", EGRESS_RC="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(any(c.startswith("switch to-ee") and "--execute" in c for c in self.calls()))
        (self.scripts / "ee_access.sh").unlink()
        self.assertNotEqual(self.run_script("qt_check.sh").returncode, 0)

    def test_egress_receives_cluster_and_both_legs_of_relay(self):
        self.env_file("APP_HOST=127.0.0.2", f"APP_PORT={self.port}", "APP_LOGIN=app@t#c", f"APP_PASSWORD={PASSWORD}",
                      "PROBE_CONTAINERS=x/y", "K8S_CONTEXT=selected", "KUBECONFIG=/selected/config file",
                      "KUBECTL=" + str(self.home / "bin/kubectl"))
        r = self.run_script("qt_switch.sh", "to-ee", K8S_CONTEXT="unrelated", KUBECTL="wrong")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(str(self.home / "bin/kubectl") + f"|--context selected --kubeconfig /selected/config file --relay 127.0.0.2 {self.port} 127.0.0.1 {self.port} qtsa",
                      (self.home / "egress").read_text())

    def test_auth_failure_cannot_retry_same_tenant_account_or_reverse_status(self):
        base = [line if not line.startswith("EE_PASSWORD=") else "EE_PASSWORD=invalidOne" for line in self.base]
        self.env_file("APP_HOST=127.0.0.1", f"APP_PORT={self.port}", "APP_LOGIN=root@biz#main", "APP_PASSWORD=invalidTwo",
                      "PROBE_CONTAINERS=x/y", base=base)
        self.record("ee")
        r = self.run_script("qt_check.sh", "--quick")
        self.assertEqual(r.returncode, 1)
        self.assertEqual(sum("root@biz#main" in line for line in self.logins()), 1)
        self.assertFalse(any(c.startswith("sync status") or c.startswith("check ") for c in self.calls()))
        public = subprocess.check_output(["python3", "-B", str(self.scripts / "qt_guard.py"), "config", str(self.home)])
        for pw in (CE_PASSWORD, "invalidOne", "invalidTwo"):
            self.assertNotIn(pw, r.stdout)
            self.assertNotIn(pw.encode(), public)

    def test_rejects_unsafe_or_unidentified_legacy_builds_on_both_entrypoints(self):
        for rev in ("226e66c", "unknown"):
            env = {"STUB_OLD": "1", "STUB_VERSION": rev}
            self.assertNotEqual(self.run_script("qt_check.sh", "--quick", **env).returncode, 0)
            for args in (["to-ee"], ["to-ee", "--execute", "--yes"], ["to-ce", "--execute", "--yes"]):
                r = self.run_script("qt_switch.sh", *args, **env)
                self.assertNotEqual(r.returncode, 0)
                self.assertIn("回切修复", r.stdout)
            self.assertFalse(any(c.startswith("switch ") for c in self.calls()))

    def test_status_reads_live_routes_and_reports_uncertainty_and_readiness_separately(self):
        r = self.run_script("qt_switch.sh", "status")
        self.assertEqual(r.returncode, 0)
        self.assertIn("均指向 CE (ce-service:2881)", r.stdout)
        r = self.run_script("qt_switch.sh", "status", STUB_FAIL="sync status")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("均指向 CE", r.stdout)
        self.routes("127.0.0.1", str(self.port))
        r = self.run_script("qt_switch.sh", "status")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("均指向 EE", r.stdout)
        self.assertIn("与本地切换记录不符", r.stdout)
        self.record("ee")
        self.assertEqual(self.run_script("qt_switch.sh", "status").returncode, 0)
        for fail in ("0", "1"):
            configs = self.home / "configs"
            configs.write_text(configs.read_text().replace("mysql.ip=127.0.0.1", "mysql.ip=other-host"))
            r = self.run_script("qt_switch.sh", "status", KUBE_FAIL=fail)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("当前数据库指向未知", r.stdout)

    def test_follow_detects_a_supervisor_that_exited_without_an_exit_marker(self):
        self.record("ee")
        shell = self.home / "bin/bash"
        shell.write_text('#!/bin/sh\ncase "$1:$2" in -c:*qt-switch-exit*) echo simulated-launch-failure; exit 81;; esac\nexec /bin/bash "$@"\n')
        shell.chmod(0o700)
        for args in (["to-ce", "--execute", "--yes"], ["follow"]):
            r = self.run_script("qt_switch.sh", *args)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("没有写下结束标记", r.stdout)
            self.assertIn("simulated-launch-failure", r.stdout)
        self.assertFalse(any(c.startswith("switch to-ce") for c in self.calls()))

    def test_detached_switch_keeps_its_lock_after_terminal_exits(self):
        self.record("ee")
        go = self.home / "qt-king"
        waiting = 'touch "$home/running"; while [ ! -f "$home/finish" ]; do sleep 0.1; done; '
        go.write_text(STUB.replace('rm -f "$rec"; echo 完成', waiting + 'rm -f "$rec"; echo 完成'))
        parent = subprocess.Popen(["bash", str(self.scripts / "qt_switch.sh"), "to-ce", "--execute", "--yes",
                                   "--home", str(self.home)], env=self.env, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if (self.home / "running").is_file() or parent.poll() is not None:
                    break
                time.sleep(0.05)
            self.assertTrue((self.home / "running").is_file())
            parent.terminate()
            parent.wait(timeout=4)
            blocked = self.run_script("qt_switch.sh", "to-ce", "--execute", "--yes")
            self.assertNotEqual(blocked.returncode, 0)
            self.assertIn("操作锁", blocked.stdout)
        finally:
            (self.home / "finish").touch()
            if parent.poll() is None:
                parent.terminate()
                parent.wait(timeout=4)
        self.assertEqual(self.run_script("qt_switch.sh", "follow").returncode, 0)
        self.assertFalse((self.home / "state" / "cutover.json").exists())

    def test_scripts_find_the_home_from_where_they_are_installed(self):
        import shutil
        for sub in ("scripts", ""):  # <运行目录>/scripts/ 和 <运行目录>/ 两种放法都不用指定目录
            target = self.home / sub
            target.mkdir(exist_ok=True)
            for name in ("qt_check.sh", "qt_switch.sh", "qt_guard.py", "qtcut.py"):
                shutil.copy(SCRIPTS / name, target / name)
            env = {k: v for k, v in self.env.items() if k != "QT_KING_HOME"}
            r = subprocess.run(["bash", str(target / "qt_switch.sh"), "status"], env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60, cwd="/")
            self.assertEqual(r.returncode, 0, r.stdout)
            self.assertIn("没有进行中的切换", r.stdout)
            self.assertIn(f"sync status --home {self.home}", self.calls()[-1])
            r = subprocess.run(["bash", str(target / "qt_check.sh"), "--quick"], env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60, cwd="/")
            self.assertEqual(r.returncode, 0, r.stdout)
            self.assertIn(f"运行目录 {self.home}", r.stdout)
            self.assertIn(f"{target}/qt_switch.sh to-ee", r.stdout)


    def test_a_sync_round_in_progress_is_waited_for_and_not_reported_as_a_failure(self):
        fast = dict(QT_SYNC_WAIT_STEP="0")
        r = self.run_script("qt_check.sh", "--quick", STUB_ROUND_RUNNING="3", **fast)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("有一轮同步正在进行，等它结束再看", r.stdout)
        self.assertIn("sync status 通过", r.stdout)
        self.assertNotIn("最近一轮没有成功", r.stdout)
        self.assertEqual(sum(1 for c in self.calls() if c.startswith("sync status")), 4)

    def test_preparation_and_status_also_wait_for_a_round_in_progress(self):
        fast = dict(QT_SYNC_WAIT_STEP="0")
        r = self.run_script("qt_switch.sh", "to-ee", STUB_ROUND_RUNNING="2", **fast)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("准备和预览全部通过", r.stdout)
        (self.home / "status-calls").unlink()
        r = self.run_script("qt_switch.sh", "status", STUB_ROUND_RUNNING="1", **fast)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("最近一轮没有成功", r.stdout)

    def test_a_round_that_never_ends_is_still_reported(self):
        r = self.run_script("qt_check.sh", "--quick", STUB_ROUND_RUNNING="99", QT_SYNC_WAIT_STEP="0", QT_SYNC_WAIT_TRIES="2")
        self.assertEqual(r.returncode, 1, r.stdout)
        self.assertIn("最近一轮没有成功（）", r.stdout)
        self.assertIn("sync status 没有通过", r.stdout)
        self.assertEqual(sum(1 for c in self.calls() if c.startswith("sync status")), 3)


if __name__ == "__main__":
    unittest.main()
