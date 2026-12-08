"""qt_deploy.sh 的测试：用替身 ssh 把“管理机”换成本机的一个临时目录，替身程序和替身系统命令记录发生了什么。"""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parent.parent
PASSWORD = "FixtureOnly-ssh#pw"
RUNTIME = ["qt_check.sh", "qt_switch.sh", "qt_guard.py", "qtcut.py", "ee_access.sh"]

# 替身 ssh：不联网。-O 和建立连接的 true 直接成功，其余命令交给本机 bash 执行，PATH 里先找替身系统命令。
SSH = r"""#!/usr/bin/env bash
root="$(cd "$(dirname "$0")/.." && pwd)"
printf '%s\n' "$*" >> "$root/ssh-calls"
[ -z "${QTK_PW:-}" ] || printf '%s\n' "$QTK_PW" > "$root/askpass-env"
control=0
while [ $# -gt 0 ]; do
  case "$1" in
    -O) control=1; shift 2 ;;
    -o|-p|-S|-i|-l|-F|-J) shift 2 ;;
    -*) shift ;;
    *) break ;;
  esac
done
[ $control = 0 ] || exit 0
shift   # 主机
[ $# -gt 0 ] || exit 0
if [ "$*" = "true" ]; then
  [ -z "${STUB_AUTH_FAIL:-}" ] || { echo "Permission denied" >&2; exit 255; }
  if [ -n "${STUB_DROP_FIRST:-}" ]; then
    n=$(cat "$root/drops" 2>/dev/null || echo 0)
    if [ "$n" -lt "$STUB_DROP_FIRST" ]; then echo $((n + 1)) > "$root/drops"; echo "kex_exchange_identification: Connection closed by remote host" >&2; exit 255; fi
  fi
  [ -n "${STUB_KEY_OK:-}" ] || [ -n "${SSH_ASKPASS:-}" ] || exit 255   # 没有密钥时，只有带口令的那一次能登录
  exit 0
fi
exec bash -c "$*"
"""

# 替身程序。版本写在文件内容里，所以不同版本的校验值不同。
PROGRAM = r"""#!/usr/bin/env bash
# qt-king stub @VERSION@
home=""; words=""; execute=0
while [ $# -gt 0 ]; do case "$1" in --home) home="$2"; shift 2;; --execute) execute=1; shift;; --*) shift;; *) words="$words $1"; shift;; esac; done
words="${words# }"; home="${home:-$PWD}"
echo "@VERSION@ $words $execute" >> "$STUB_ROOT/program-calls"
case "$words" in
  version) echo "qt-king @VERSION@";;
  init) mkdir -p "$home/state" "$home/logs"; [ -f "$home/.env" ] || { printf 'CE_HOST=\nCE_PASSWORD=\x27\x27\n' > "$home/.env"; chmod 600 "$home/.env"; echo "已生成模板"; };;
  "service install")
    grep -q '^CE_HOST=.' "$home/.env" 2>/dev/null || { echo "CE_HOST 未填写" >&2; exit 1; }
    [ $execute = 0 ] || { : > "$STUB_ROOT/unit"; : > "$STUB_ROOT/active"; echo "已安装并启动"; };;
  inventory) echo "# 环境清单"; echo "node0 192.0.2.1";;
  tidy) echo "运行目录 $home"; echo "自动整理：开。常驻服务还没有排过时间"; echo; echo "这次要做 1 件事："; echo "  删除 qt-king.0000000（1 KiB）：换下来的旧程序只留最近 2 个"; echo; echo "预览结束，什么都没有动。";;
  *) echo ok;;
esac
"""

SYSTEM = {
    "sha256sum": r"""#!/bin/sh
[ "$1" != -- ] || shift
case "$1" in
  /proc/4242/exe) shasum -a 256 "$STUB_ROOT/king/qt-king" ;;
  *) shasum -a 256 "$@" ;;
esac
""",
    "uname": '#!/bin/sh\n[ "$1" = "-m" ] && { echo "${STUB_ARCH:-x86_64}"; exit 0; }\nexec /usr/bin/uname "$@"\n',
    "id": '#!/bin/sh\n[ "$1" = "-u" ] && { echo "${STUB_UID:-0}"; exit 0; }\nexec /usr/bin/id "$@"\n',
    "hostname": '#!/bin/sh\n[ "$1" = "-I" ] && { echo "192.0.2.1 "; exit 0; }\necho mgmt-stub\n',
    "nproc": "#!/bin/sh\necho 8\n",
    "free": "#!/bin/sh\nprintf 'x\\nMem: 30 2 1\\n'\n",
    "df": "#!/bin/sh\nprintf 'Filesystem 1M-blocks Used Available\\n/dev/x 500000 1000 %s\\n' \"${STUB_FREE_MB:-400000}\"\n",
    "flock": '#!/bin/sh\necho "$*" >> "$STUB_ROOT/flock-calls"\n[ -z "${STUB_LOCK_BUSY:-}" ] || exit 1\nexit 0\n',
    "pgrep": '#!/bin/sh\n[ -z "${STUB_BUSY:-}" ] || echo "123 /data/king/qt-king switch to-ee --execute"\n',
    "journalctl": r"""#!/bin/sh
case "$*" in *"_SYSTEMD_INVOCATION_ID=1234567890abcdef1234567890abcdef _PID=4242"*) ;; *) exit 1 ;; esac
if [ -f "$STUB_ROOT/journal-0" ]; then
  n=0
  for arg do case "$arg" in --after-cursor=step*) n=${arg#--after-cursor=step} ;; esac; done
  cat "$STUB_ROOT/journal-$n" 2>/dev/null || :
  echo "-- cursor: step$((n+1))"
  exit 0
fi
[ -z "${STUB_NEW_PID:-}" ] || touch "$STUB_ROOT/pid-changed"
echo "2026-12-08 09:00:00 ${STUB_ROUND:-增量一轮成功：310 张表 643 块}"
""",
    "mv": r"""#!/bin/sh
if [ -n "${STUB_SWAP_FAIL:-}" ]; then case "$*" in *'/candidate qt-king') exit 1 ;; esac; fi
exec /bin/mv "$@"
""",
    "cp": r"""#!/bin/sh
if [ -n "${STUB_SAVE_FAIL:-}" ]; then case "$*" in *'state/. diagnostics/'*) exit 1 ;; esac; fi
exec /bin/cp "$@"
""",
    "systemctl": r"""#!/bin/sh
echo "$*" >> "$STUB_ROOT/systemctl-calls"
case "$1" in
  cat) [ -f "$STUB_ROOT/unit" ] ;;
  is-active) if [ -f "$STUB_ROOT/active" ]; then echo active; else echo inactive; exit 3; fi ;;
  is-enabled) if [ -f "$STUB_ROOT/unit" ]; then echo enabled; else echo disabled; exit 1; fi ;;
  show) case "$*" in *MainPID*) if [ -f "$STUB_ROOT/pid-changed" ]; then echo 4243; else echo 4242; fi ;; *InvocationID*) echo 1234567890abcdef1234567890abcdef ;; esac ;;
  stop) [ -z "${STUB_STOP_FAIL:-}" ] || exit 1; rm -f "$STUB_ROOT/active" ;;
  start|restart) : > "$STUB_ROOT/active" ;;
esac
""",
    "kubectl": r"""#!/bin/sh
case "$*" in
  *"get namespace"*) [ -z "${STUB_NO_CLUSTER:-}" ] || exit 1; echo namespace/qtsa ;;
  *"get nodes"*) printf 'node0 Ready control-plane,master 9d v1.28 192.0.2.1 <none> os k c\nnode1 Ready <none> 9d v1.28 192.0.2.2 <none> os k c\n' ;;
  *custom-columns*) printf 'titan-web-1 true node1\ntitan-job-0 <none> node0\n' ;;
  *"get pods"*) printf 'ob-0 1/1 Running 0 9d 198.51.100.5 node0 <none> <none>\ntitan-web-1 1/1 Running 0 9d 192.0.2.2 node1 <none> <none>\ntitan-job-0 0/1 Running 0 9d 198.51.100.7 node0 <none> <none>\n' ;;
  *"get svc"*) printf 'ob-svc ClusterIP 198.51.100.9 <none> 2881/TCP,2882/TCP 9d\ntitan-web NodePort 198.51.100.10 <none> 80:30080/TCP 9d\n' ;;
esac
""",
}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class Deploy(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="qtd-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        (self.root / "bin").mkdir()
        for name, text in dict(SYSTEM, ssh=SSH).items():
            path = self.root / "bin" / name
            path.write_text(text)
            path.chmod(0o755)
        # 一个小的“仓库”：部署脚本、五个运行时脚本、程序和发布清单
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        (self.repo / "dist").mkdir()
        shutil.copy(REPO / "scripts" / "qt_deploy.sh", self.repo / "scripts" / "qt_deploy.sh")
        for name in RUNTIME:
            text = "#!/bin/sh\necho '结论：检查通过'\n" if name == "qt_check.sh" else "# %s v1\n" % name
            (self.repo / "scripts" / name).write_text(text)
        self.program("1.0")
        self.release("1.0")
        self.home = self.root / "king"
        self.env = dict(os.environ, PATH=f"{self.root / 'bin'}:{os.environ['PATH']}", STUB_ROOT=str(self.root), QT_DEPLOY_PASSWORD=PASSWORD)

    def program(self, version):
        path = self.repo / "dist" / "qt-king-linux-amd64"
        path.write_text(PROGRAM.replace("@VERSION@", version))
        path.chmod(0o755)

    def release(self, version):
        lines = [f"# version {version}", f"{sha(self.repo / 'dist' / 'qt-king-linux-amd64')}  dist/qt-king-linux-amd64"]
        lines += [f"{sha(self.repo / 'scripts' / n)}  scripts/{n}" for n in RUNTIME]
        (self.repo / "RELEASE.sha256").write_text("\n".join(lines) + "\n")

    def deploy(self, *args, **env):
        cmd = ["bash", str(self.repo / "scripts" / "qt_deploy.sh"), "--host", "192.0.2.1", "--port", "2222", "--user", "root", "--home", str(self.home), *args]
        return subprocess.run(cmd, env=dict(self.env, **env), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120, start_new_session=True)

    def calls(self, name):
        path = self.root / name
        return path.read_text().splitlines() if path.exists() else []

    def installed(self):
        (self.home / "scripts").mkdir(parents=True, exist_ok=True)
        os.chmod(self.home, 0o700)
        shutil.copy(self.repo / "dist" / "qt-king-linux-amd64", self.home / "qt-king")
        for name in RUNTIME:
            shutil.copy(self.repo / "scripts" / name, self.home / "scripts" / name)
            (self.home / "scripts" / name).chmod(0o700)
        (self.home / ".env").write_text("CE_HOST=198.51.100.9\n")
        (self.home / "state").mkdir(exist_ok=True)
        (self.root / "unit").touch()
        (self.root / "active").touch()

    def test_check_identifies_the_host_and_cluster_and_changes_nothing(self):
        r = self.deploy("--check")
        self.assertEqual(r.returncode, 0, r.stdout)
        for text in ("主机名 mgmt-stub", "架构 x86_64", "程序：还没有", "同步服务：还没有安装", "节点 2 个，其中 Ready 2 个；Pod 3 个，其中就绪 2 个",
                     "这台机器在集群里是：node0（control-plane,master）", "数据库入口（Service ob-svc）：198.51.100.9  端口 2881/TCP,2882/TCP",
                     "titan-web", "NodePort", "直接用节点网络的 Pod 1 个：titan-web-1@node1", "只做了识别，没有改动任何东西"):
            self.assertIn(text, r.stdout)
        self.assertFalse(self.home.exists())
        self.assertEqual(self.calls("program-calls"), [])

    def test_a_new_host_with_a_settings_file_gets_everything_and_a_running_service(self):
        settings = self.root / "site.env"
        settings.write_text("CE_HOST=198.51.100.9\n")
        r = self.deploy("--yes", "--env", str(settings), "--inventory-out", str(self.root / "inv.md"))
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), sha(self.repo / "dist" / "qt-king-linux-amd64"))
        for name in RUNTIME:
            self.assertEqual(sha(self.home / "scripts" / name), sha(self.repo / "scripts" / name))
            self.assertEqual((self.home / "scripts" / name).stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.home / ".env").stat().st_mode & 0o777, 0o600)
        self.assertEqual((self.home / ".env").read_text(), "CE_HOST=198.51.100.9\n")
        self.assertTrue((self.root / "active").exists())
        self.assertIn("1.0 service install 1", self.calls("program-calls"))
        self.assertIn("增量一轮成功", r.stdout)
        self.assertIn("结论：检查通过", r.stdout)
        self.assertIn("部署完成", r.stdout)
        self.assertIn("# 环境清单", (self.root / "inv.md").read_text())
        # 部署结束时给出自动整理的预览，而且只是预览：不带 --execute
        self.assertIn("  自动整理：开。常驻服务还没有排过时间", r.stdout)
        self.assertIn("    删除 qt-king.0000000（1 KiB）", r.stdout)
        self.assertNotIn("预览结束", r.stdout)
        self.assertIn("1.0 tidy 0", self.calls("program-calls"))
        self.assertNotIn("1.0 tidy 1", self.calls("program-calls"))
        self.assertIn("程序 无 → 1.0", (self.home / "logs" / "qt-deploy.log").read_text())

    def test_a_new_host_without_settings_stops_before_the_service(self):
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 3, r.stdout)
        self.assertTrue((self.home / "qt-king").exists())
        self.assertTrue((self.home / ".env").exists())
        self.assertFalse((self.root / "unit").exists())
        self.assertIn("CE_HOST 未填写", r.stdout)
        self.assertIn("同步服务没有启动", r.stdout)

    def test_an_update_waits_for_the_lock_keeps_the_old_program_and_restarts(self):
        self.installed()
        self.program("2.0")
        self.release("2.0")
        (self.repo / "scripts" / "qt_switch.sh").write_text("# qt_switch.sh v2\n")
        self.release("2.0")
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("换程序：1.0 → 2.0", r.stdout)
        self.assertIn("更新脚本： qt_switch.sh", r.stdout)
        self.assertIn("qt-king 2.0", subprocess.run([str(self.home / "qt-king"), "version"], env=self.env, stdout=subprocess.PIPE, text=True).stdout)
        self.assertTrue((self.home / "qt-king.1.0").exists())
        self.assertTrue(list((self.home / "diagnostics").glob("state-before-2.0/state-*")))
        self.assertTrue(any(c.startswith("-w 300") for c in self.calls("flock-calls")))
        systemctl = self.calls("systemctl-calls")
        self.assertIn("stop qt-king-sync.service", systemctl)
        self.assertTrue((self.root / "active").exists())
        self.assertEqual((self.home / "scripts" / "qt_switch.sh").read_text(), "# qt_switch.sh v2\n")
        self.assertIn("qt-king.1.0", r.stdout)   # 变更表那一行里的回退办法

    def test_the_same_release_changes_nothing_and_does_not_stop_the_service(self):
        self.installed()
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("程序已经是要部署的这一份，不动", r.stdout)
        self.assertIn("五个脚本已经相同，不动", r.stdout)
        self.assertNotIn("stop qt-king-sync.service", self.calls("systemctl-calls"))
        self.assertNotIn("-w 300 8", self.calls("flock-calls"))

    def test_no_update_in_the_middle_of_a_switch_or_while_one_is_running(self):
        self.installed()
        self.program("2.0")
        self.release("2.0")
        (self.home / "state" / "cutover.json").write_text('{\n  "phase": "stopping-ee"\n}\n')
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("有一次切换停在中途（阶段 stopping-ee）", r.stdout)
        (self.home / "state" / "cutover.json").write_text('{\n  "phase": "ee"\n}\n')
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("加 --during-ee", r.stdout)
        self.assertFalse((self.home / "qt-king.new").exists())
        r = self.deploy("--yes", "--during-ee")
        self.assertEqual(r.returncode, 0, r.stdout)
        (self.home / "state" / "cutover.json").unlink()
        self.program("3.0")
        self.release("3.0")
        r = self.deploy("--yes", STUB_BUSY="1")
        self.assertEqual(r.returncode, 1)
        self.assertIn("正在运行，等它结束再部署", r.stdout)
        r = self.deploy("--yes", STUB_LOCK_BUSY="1")
        self.assertEqual(r.returncode, 1)
        self.assertIn("没有等到", r.stdout)
        self.assertFalse((self.home / "qt-king.new").exists())
        self.assertIn("qt-king 2.0", subprocess.run([str(self.home / "qt-king"), "version"], env=self.env, stdout=subprocess.PIPE, text=True).stdout)

    def test_only_the_released_files_are_deployed_unless_told_otherwise(self):
        (self.repo / "scripts" / "qt_check.sh").write_text("#!/bin/sh\necho '结论：检查通过'\n# changed\n")
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("与发布清单 RELEASE.sha256 里记的不是同一份： qt_check.sh", r.stdout)
        self.assertFalse(self.home.exists())
        r = self.deploy("--yes", "--unreleased")
        self.assertEqual(r.returncode, 3, r.stdout)
        self.assertIn("按 --unreleased 继续", r.stdout)

    def test_the_password_stays_out_of_command_lines_and_output_and_is_tried_once(self):
        r = self.deploy("--check")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn(PASSWORD, r.stdout)
        self.assertNotIn(PASSWORD, "\n".join(self.calls("ssh-calls")))
        self.assertEqual((self.root / "askpass-env").read_text().strip(), PASSWORD)   # 口令只经环境变量交给询问口令的小程序
        r = self.deploy("--password", "x")
        self.assertEqual(r.returncode, 2)
        self.assertIn("口令不能写在命令行上", r.stdout)
        (self.root / "ssh-calls").unlink()
        r = self.deploy("--check", STUB_AUTH_FAIL="1")
        self.assertEqual(r.returncode, 1)
        self.assertIn("口令只提交了这一次，没有重试", r.stdout)
        self.assertEqual(sum(1 for c in self.calls("ssh-calls") if c.endswith(" true")), 1)
        (self.root / "ssh-calls").unlink()
        r = self.deploy("--check", STUB_DROP_FIRST="2")   # 握手前被对面关掉两次，不算登录失败，第三次连上
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("在认证之前断了", r.stdout)
        self.assertEqual(sum(1 for c in self.calls("ssh-calls") if c.endswith(" true")), 3)
        pwfile = self.root / "pw"
        pwfile.write_text("FromFile-pw\n")
        r = self.deploy("--check", "--password-file", str(pwfile), QT_DEPLOY_PASSWORD="")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual((self.root / "askpass-env").read_text().strip(), "FromFile-pw")

    def test_scripts_only_leave_an_interrupted_upload_and_service_untouched(self):
        self.installed()
        original = sha(self.home / "qt-king")
        stale = self.home / "qt-king.new"
        stale.write_text(PROGRAM.replace("@VERSION@", "0.9"))
        stale.chmod(0o700)
        (self.repo / "scripts/qt_switch.sh").write_text("# maintenance update\n")
        self.release("1.0")
        r = self.deploy("--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), original)
        self.assertNotIn("stop qt-king-sync.service", self.calls("systemctl-calls"))

    def test_failed_stop_backup_or_atomic_replacement_preserves_old_installation(self):
        self.installed()
        original = sha(self.home / "qt-king")
        self.program("2.0")
        self.release("2.0")
        for fault in ("STUB_SAVE_FAIL", "STUB_STOP_FAIL", "STUB_SWAP_FAIL"):
            with self.subTest(fault=fault):
                r = self.deploy("--yes", **{fault: "1"})
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertEqual(sha(self.home / "qt-king"), original)
                self.assertTrue((self.root / "active").exists())
                self.assertNotIn("部署完成", r.stdout)

    def test_failed_or_wrong_direction_first_round_and_core_check_fail_deployment(self):
        self.installed()
        previous = sha(self.home / "qt-king")
        for i, message in enumerate(("增量一轮未成功：失败 1", "本轮跳过：测试", "反向增量一轮成功：一块")):
            version = "2." + str(i)
            self.program(version)
            self.release(version)
            r = self.deploy("--yes", STUB_ROUND=message)
            self.assertNotEqual(r.returncode, 0, r.stdout)
            self.assertNotIn("部署完成", r.stdout)
            self.assertEqual(sha(self.home / "qt-king"), previous)
            self.assertTrue((self.root / "active").exists())
        for code in (1, 4):
            (self.repo / "scripts/qt_check.sh").write_text(f"#!/bin/sh\nexit {code}\n")
            self.release(version)
            r = self.deploy("--yes")
            self.assertEqual(r.returncode, 0 if code == 4 else 1, r.stdout)

    def test_first_round_waits_while_current_process_makes_progress(self):
        self.installed()
        self.program("2.0")
        self.release("2.0")
        for i, line in enumerate(("同步进度 正向 rid 1", "同步进度 正向 rid 2", "同步进度 正向 rid 3", "全量一轮成功：完成")):
            (self.root / f"journal-{i}").write_text(line + "\n")
        r = self.deploy("--yes", "--round-idle-timeout", "1")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("首轮已验收", r.stdout)

    def test_repeated_progress_and_other_direction_do_not_extend_wait(self):
        self.installed()
        previous = sha(self.home / "qt-king")
        self.program("2.0")
        self.release("2.0")
        (self.root / "journal-0").write_text("同步进度 正向 rid 1\n")
        (self.root / "journal-1").write_text("同步进度 正向 rid 1\n同步进度 反向 rid 2\n同步进度 正向 other 3\n")
        (self.root / "journal-2").write_text("全量一轮成功：不应等到这里\n")
        r = self.deploy("--yes", "--round-idle-timeout", "1")
        self.assertEqual(r.returncode, 1, r.stdout)
        self.assertIn("没有首轮同步进度", r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), previous)

    def test_replaced_pid_invalidates_even_a_successful_first_round(self):
        self.installed()
        previous = sha(self.home / "qt-king")
        self.program("2.0")
        self.release("2.0")
        r = self.deploy("--yes", STUB_NEW_PID="1")
        self.assertEqual(r.returncode, 1, r.stdout)
        self.assertIn("首轮完成前同步进程已退出", r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), previous)

    def test_a_key_login_needs_no_password(self):
        r = self.deploy("--check", STUB_KEY_OK="1", QT_DEPLOY_PASSWORD="")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("已用密钥登录管理机", r.stdout)
        self.assertFalse((self.root / "askpass-env").exists())

    def test_a_key_login_is_retried_when_the_connection_drops_before_authentication(self):
        r = self.deploy("--check", STUB_KEY_OK="1", STUB_DROP_FIRST="2", QT_DEPLOY_PASSWORD="")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("在认证之前断了", r.stdout)
        self.assertIn("已用密钥登录管理机", r.stdout)
        self.assertNotIn("/dev/tty", r.stdout)
        r = self.deploy("--check", QT_DEPLOY_PASSWORD="")   # 没有密钥、没有口令、也没有终端：说清楚，不报终端的错
        self.assertEqual(r.returncode, 1)
        self.assertIn("也没有可用的密钥", r.stdout)
        self.assertNotIn("/dev/tty", r.stdout)

    def test_it_refuses_a_wrong_architecture_a_non_root_login_and_a_full_disk(self):
        r = self.deploy("--yes", STUB_ARCH="aarch64")
        self.assertEqual(r.returncode, 1)
        self.assertIn("架构是 aarch64", r.stdout)
        r = self.deploy("--yes", STUB_UID="1000")
        self.assertEqual(r.returncode, 1)
        self.assertIn("要用 root 登录", r.stdout)
        r = self.deploy("--yes", STUB_FREE_MB="100")
        self.assertEqual(r.returncode, 1)
        self.assertIn("可用空间不到 2 GiB", r.stdout)
        self.assertFalse(self.home.exists())

    def buildable(self):
        """把小仓库变成能编译的：带一次提交的 git 仓库、编译脚本、替身 go（编出来的就是替身程序）。"""
        from tests.test_qt_build import GO, commit, git
        shutil.copy(REPO / "scripts" / "qt_build.sh", self.repo / "scripts" / "qt_build.sh")
        (self.root / "bin" / "go").write_text(GO)
        (self.root / "bin" / "go").chmod(0o755)
        (self.root / "program-template").write_text(PROGRAM)
        (self.repo / "cmd" / "qt-king").mkdir(parents=True)
        (self.repo / "cmd" / "qt-king" / "main.go").write_text("v1")
        (self.repo / "go.mod").write_text("module qt-king\n\ngo 1.24.5\n")
        (self.repo / ".gitignore").write_text("dist/\n")
        (self.repo / "dist" / "qt-king-linux-amd64").unlink()
        git(self.repo, "init", "-q")
        return commit(self.repo, "first")

    def test_build_compiles_the_commit_and_then_deploys_it(self):
        version = self.buildable()
        r = self.deploy("--build", "--yes")
        self.assertEqual(r.returncode, 1, r.stdout)   # 现编的不是清单里的定版，不加 --unreleased 不部署
        self.assertIn(f"编译提交 {version}", r.stdout)
        self.assertIn("与发布清单 RELEASE.sha256 里记的不是同一份： 程序", r.stdout)
        self.assertFalse(self.home.exists())
        self.assertEqual(self.calls("ssh-calls"), [])

        settings = self.root / "site.env"
        settings.write_text("CE_HOST=198.51.100.9\n")
        r = self.deploy("--build", "--unreleased", "--yes", "--env", str(settings))
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), sha(self.repo / "dist" / "qt-king-linux-amd64"))
        self.assertIn(f"# qt-king stub {version}", (self.home / "qt-king").read_text())
        self.assertIn(f"{version} service install 1", self.calls("program-calls"))
        self.assertIn("部署完成", r.stdout)

        # 把现编的这一份记进清单之后，它就是定版，不用再加 --unreleased
        self.release(version)
        (self.home / "qt-king").write_text(PROGRAM.replace("@VERSION@", "0.9"))
        r = self.deploy("--build", "--yes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn(f"这就是定版 {version}", r.stdout)
        self.assertEqual(sha(self.home / "qt-king"), sha(self.repo / "dist" / "qt-king-linux-amd64"))

    def test_a_failed_build_stops_before_connecting(self):
        self.buildable()
        (self.root / "build-fails").touch()
        r = self.deploy("--build", "--unreleased", "--yes")
        self.assertEqual(r.returncode, 1)
        self.assertIn("编译没有成功，没有部署", r.stdout)
        self.assertEqual(self.calls("ssh-calls"), [])
        self.assertFalse(self.home.exists())

    def test_build_options_that_do_not_go_together(self):
        for args in (["--rev", "abc"], ["--build", "--binary", "x"], ["--build", "--check"]):
            r = self.deploy(*args)
            self.assertEqual(r.returncode, 2, args)
        self.assertEqual(self.calls("ssh-calls"), [])

    def test_the_temporary_directory_is_removed(self):
        before = set(Path("/tmp").glob("qtkd.*"))
        self.deploy("--check")
        self.assertEqual(set(Path("/tmp").glob("qtkd.*")), before)


if __name__ == "__main__":
    unittest.main()
