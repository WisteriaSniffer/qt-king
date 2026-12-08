"""Shared checks for the two management scripts. Compatible with the hosts' Python 3.7."""
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

import qtcut

HERE = Path(__file__).resolve().parent
LEGACY = "50168d145eac45c4ca3d7401afb2187451499050"
MARKER = "prepared-by-qt-switch"
ACTIVE = "qt-switch-prepared"
SEAL = re.compile(r"^归档 CE (.+?)，版本 (.+?)，快照 ([1-9][0-9]*)，.*，业务库 (.+?)，校验值 ([a-f0-9]{64})。$", re.M)


def private(path, mode):
    info = path.lstat()
    kind = stat.S_ISDIR if mode == 0o700 else stat.S_ISREG
    if not kind(info.st_mode) or stat.S_IMODE(info.st_mode) != mode or info.st_uid != os.geteuid():
        raise ValueError("{} 应由当前账号持有，权限应为 {:o}".format(path, mode))
    return info


def config(home):
    private(home, 0o700)
    path = home / ".env"
    private(path, 0o600)
    values = {}
    for n, line in enumerate(path.read_bytes().decode().split("\n"), 1):
        if line.endswith("\r"):
            line = line[:-1]
        if not line.strip() or line.strip().startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key) or key in values or "\0" in value:
            raise ValueError(".env 第 {} 行格式错误或键重复".format(n))
        if not key.endswith("_PASSWORD"):
            value = value.strip()
        if value.startswith("'"):
            if len(value) < 2 or not value.endswith("'") or "'" in value[1:-1]:
                raise ValueError(".env 第 {} 行的单引号不成对".format(n))
            value = value[1:-1]
        values[key] = value
    return values


# The shell needs presence flags for secrets. Authentication reads the value here and
# passes it directly to the client via its environment.
PUBLIC_KEYS = ("CE_HOST CE_PORT CE_USER CE_TENANT CE_CLUSTER EE_HOST EE_PORT EE_USER EE_TENANT EE_CLUSTER "
               "APP_HOST APP_PORT APP_LOGIN PROBE_CONTAINERS REVERSE_SYNC K8S_NAMESPACE K8S_CONTEXT KUBECTL KUBECONFIG").split()


def shell_config(cfg):
    public = {key: cfg.get(key, "") for key in PUBLIC_KEYS}
    for key in ("CE_PASSWORD", "EE_PASSWORD", "APP_PASSWORD"):
        public[key] = "filled" if cfg.get(key) else ""
    public["MATCHING_EE_APP_PASSWORD"] = "yes" if cfg.get("EE_PASSWORD") == cfg.get("APP_PASSWORD") else "no"
    for key, value in public.items():
        sys.stdout.buffer.write((key + "\0" + value + "\0").encode())
    sys.stdout.buffer.write(b".\0ok\0")


def login(cfg, client, host, port, user, key):
    cmd = [client, "--no-defaults", "--protocol=TCP", "--connect-timeout=8", "-h", host, "-P", port,
           "-u" + user, "-N", "-B", "-e", "SELECT VERSION()"]
    env = os.environ.copy()
    env["MYSQL_PWD"] = cfg[key]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env, timeout=20)
    if result.returncode:
        if b"Access denied" in result.stdout or b"1045" in result.stdout:
            return 3
        return 1
    version = result.stdout.decode(errors="replace").strip().splitlines()
    if version and re.fullmatch(r"[a-zA-Z0-9._+-]{1,80}", version[-1]):
        print(version[-1])
    return 0


def reverse(cfg):
    mode = cfg.get("REVERSE_SYNC") or "on"
    if mode not in ("on", "off"):
        raise ValueError("REVERSE_SYNC 只能是 on 或 off")
    return mode


def build(home):
    binary = str(home / "qt-king")
    version = subprocess.check_output([binary, "version"], universal_newlines=True).split()
    if len(version) != 2 or version[0] != "qt-king":
        raise ValueError("无法识别 qt-king 构建版本")
    rev = version[1]
    help_text = subprocess.check_output([binary, "help"], universal_newlines=True)
    if "--pause-for-backup" in help_text:
        return "bound"
    if len(rev) >= 7 and LEGACY.startswith(rev):
        return "legacy"
    raise ValueError("构建 {} 未确认具有归档轮转后的回切修复，请使用已验证的 50168d1 或具备归档绑定的构建".format(rev))


def egress(cfg):
    helper = HERE / "ee_access.sh"
    if not helper.is_file():
        raise ValueError("缺少 ee_access.sh，无法核对所有业务出口")
    env = os.environ.copy()
    env["KUBECTL"] = cfg.get("KUBECTL") or "kubectl"
    env.pop("K8S_CONTEXT", None)
    cmd = ["bash", str(helper)]
    if cfg.get("K8S_CONTEXT"):
        cmd += ["--context", cfg["K8S_CONTEXT"]]
    if cfg.get("KUBECONFIG"):
        cmd += ["--kubeconfig", cfg["KUBECONFIG"]]
    ee = [cfg["EE_HOST"], cfg["EE_PORT"]]
    app = [cfg.get("APP_HOST"), cfg.get("APP_PORT")]
    if all(app) and app != ee:
        cmd += ["--relay"] + app
    subprocess.run(cmd + ee + [cfg.get("K8S_NAMESPACE") or "qtsa"], env=env, check=True)


def endpoint(host, port):
    host = host.strip("[]").lower()
    return ("[{}]:{}" if ":" in host else "{}:{}").format(host, port)


def route(cfg):
    cmd = [cfg.get("KUBECTL") or "kubectl", "--request-timeout=12s", "--namespace", cfg.get("K8S_NAMESPACE") or "qtsa"]
    for key, flag in (("K8S_CONTEXT", "--context"), ("KUBECONFIG", "--kubeconfig")):
        if cfg.get(key):
            cmd += [flag, cfg[key]]
    # Fetch the related live configs together. Never print file contents or a DSN.
    names = ["configmap/" + name for name in qtcut.FILES]
    data = json.loads(subprocess.check_output(cmd + ["get"] + names + ["-o", "json"], stderr=subprocess.DEVNULL, timeout=20))
    files = {o["metadata"]["name"]: o["data"][qtcut.FILES[o["metadata"]["name"]]] for o in data["items"]}
    java, web, patrol = qtcut.db_fields(files)
    actual = {endpoint(java[0], java[1]), java[2].lower(), endpoint(web[0], web[1]), endpoint(web[2], web[3]), patrol.lower()}
    ce = cfg["CE_ENDPOINT"].lower()
    app = endpoint(cfg["APP_HOST"], cfg["APP_PORT"]) if cfg.get("APP_HOST") and cfg.get("APP_PORT") else None
    if actual == {ce} and ce != app:
        return "CE", ce
    if app and actual == {app} and ce != app:
        return "EE", app
    raise ValueError("活动配置的五处地址不一致、未匹配配置的端点或两端相同")


def read_record(home):
    try:
        rec = qtcut.read_json(home / "state" / "cutover.json")
    except FileNotFoundError:
        return None
    if (not isinstance(rec, dict) or rec.get("phase") not in ("ee", "stopping-ee", "publishing-ee", "resuming-ee",
            "stopping-ce", "publishing-ce", "resuming-ce") or not isinstance(rec.get("reverse", False), bool)
            or not isinstance(rec.get("snapshot"), str) or not rec["snapshot"]):
        raise ValueError("切换记录不完整")
    return rec


def read_snap(home, name):
    if not re.fullmatch(r"[\w.-]+", name) or name in (".", ".."):
        raise ValueError("快照名无效")
    dest = home / "snapshots" / name
    if dest.is_symlink():
        raise ValueError("快照不是原目录")
    meta = qtcut.read_json(dest / "snapshot.json")
    if not meta.get("changeId") or not meta.get("namespaceUID"):
        raise ValueError("快照缺少轮次或命名空间标识")
    return dest, meta


def binding(cfg, meta, mode):
    schemas = sorted({s for s in re.split(r"[,\s]+", cfg["SCHEMAS"]) if s})
    keys = ("CE_HOST", "CE_PORT", "CE_USER", "CE_TENANT", "CE_CLUSTER", "CE_VERSION", "CE_ENDPOINT",
            "EE_HOST", "EE_PORT", "EE_USER", "EE_TENANT", "EE_CLUSTER", "EE_VERSION", "APP_HOST", "APP_PORT",
            "APP_LOGIN", "K8S_NAMESPACE", "K8S_CONTEXT", "KUBECONFIG")
    return {"change": meta["changeId"], "namespaceUID": meta["namespaceUID"], "schemas": schemas,
            "route": [cfg.get(k, "") for k in keys], "reverse": mode}


def archive_summary(text, cfg, schemas):
    matches = SEAL.findall(text)
    if len(matches) != 1:
        raise ValueError("无法识别唯一的 CE 全量归档校验结果")
    tenant, version, scn, scope, seal = matches[0]
    if tenant != cfg["CE_TENANT"] or version != cfg["CE_VERSION"] or sorted(scope.split(",")) != schemas:
        raise ValueError("归档的租户、版本或业务库与本次切出不符")
    return [scn, seal]


def verify_legacy(home, name, cfg, proof):
    archive = home / "backups" / (name + ".qtb")
    before = private(archive, 0o600)
    out = subprocess.check_output([str(home / "qt-king"), "backup", "verify", "--archive", str(archive), "--home", str(home)],
                                  universal_newlines=True)
    after = private(archive, 0o600)
    if (archive_summary(out, cfg, proof["binding"]["schemas"]) != proof["archive"] or not os.path.samestat(before, after)
            or before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns):
        raise ValueError("归档与本轮备份的 SCN、校验值或文件状态不符")
    print("本轮 CE 归档已完整回读，SCN {}，校验值与创建时一致".format(proof["archive"][0]), flush=True)


def prepare_proof(home, cfg, name, log, kind, mode):
    dest, meta = read_snap(home, name)
    proof = {"binding": binding(cfg, meta, mode), "kind": kind}
    if kind == "legacy" and mode == "on":
        proof["archive"] = archive_summary(Path(log).read_text(encoding="utf-8"), cfg, proof["binding"]["schemas"])
        verify_legacy(home, name, cfg, proof)
    qtcut.write_json(dest / (MARKER + ".pending"), proof)


def current(home):
    try:
        name = (home / "state" / ACTIVE).read_text().strip()
        dest, _ = read_snap(home, name)
        if (dest / MARKER).is_file() and not (dest / "release.json").exists():
            return name
    except FileNotFoundError:
        pass
    raise ValueError("没有找到准备并预览通过、还没有用过的快照。请重新执行 to-ee")


def worker(home, phase, snapshot, args):
    cfg = config(home)
    kind = build(home)
    rec = read_record(home)
    if ((rec or {}).get("phase", ""), (rec or {}).get("snapshot", "")) != (phase, snapshot):
        raise ValueError("确认后本轮切换记录发生变化，请重新查看 status")
    if args[0] == "to-ce" and rec is None:
        raise ValueError("已没有本轮切回记录，请核对 status")
    if args[0] == "to-ee":
        fresh = "--snapshot" in args
        if fresh != (rec is None):
            raise ValueError("确认后本轮切换记录发生变化，请重新查看 status")
        mode = reverse(cfg) if fresh else ("on" if rec.get("reverse") else "off")
        if fresh:
            name = current(home)
            if name != args[args.index("--snapshot") + 1]:
                raise ValueError("准备快照已变化，请重新确认")
            egress(cfg)
        # Native builds verify the bound archive under their recovery lock.
        # Some pods have already stopped at a saved checkpoint, so do not repeat their network probes.
        legacy_resume = not fresh and kind == "legacy" and mode == "on" and rec["phase"] in ("stopping-ee", "publishing-ee")
        if fresh or legacy_resume:
            if not fresh:
                name = Path(rec["snapshot"]).name
                if Path(rec["snapshot"]) != home / "snapshots" / name:
                    raise ValueError("断点中的快照不在本运行目录")
            dest, meta = read_snap(home, name)
            proof = qtcut.read_json(dest / MARKER)
            if proof.get("binding") != binding(cfg, meta, mode) or proof.get("kind") != kind:
                raise ValueError("本轮快照、配置或归档验证方式已经变化，请核对本轮恢复点")
            if kind == "legacy" and mode == "on":
                verify_legacy(home, name, cfg, proof)
            if cfg != config(home) or rec != read_record(home):
                raise ValueError("核对期间配置或本轮断点发生变化，请重新确认")
    binary = str(home / "qt-king")
    cmd = [binary, "switch"] + args + ["--execute", "--home", str(home)]
    if args[0] == "to-ce":
        subprocess.run(cmd, check=True)
        try:
            (home / "state" / ACTIVE).unlink()
        except FileNotFoundError:
            pass
    else:
        os.execv(binary, cmd)


def launch(home, log, args):
    # The detached supervisor and its children retain the log lock and wrapper lock.
    with open(log, "x", encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        supervisor = '"$@"; rc=$?; printf "\\nqt-switch-exit=%d\\n" "$rc"; exit "$rc"'
        subprocess.Popen(["bash", "-c", supervisor, "_", sys.executable, "-B", str(HERE / "qt_guard.py"),
                          "worker", str(home)] + args, cwd=str(home), stdin=subprocess.DEVNULL, stdout=stream,
                         stderr=subprocess.STDOUT, start_new_session=True, pass_fds=(9,))


def follow(log):
    with open(log, encoding="utf-8", errors="replace") as stream:
        while True:
            # Once this succeeds the supervisor can no longer append to its log.
            ended = True
            try:
                fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                ended = False
            for line in stream:
                marker = re.fullmatch(r"qt-switch-exit=(\d{1,3})\n", line)
                if marker and int(marker[1]) <= 255:
                    return int(marker[1])
                print(line, end="", flush=True)
            if ended:
                raise ValueError("后台进程已退出，但没有写下结束标记。请用 status 核对本轮断点")
            time.sleep(0.5)


def main(action, home, args):
    if action == "lock":
        try:
            fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("另一条准备或切换命令正在运行")
    elif action == "build":
        print(build(home))
    elif action == "config":
        shell_config(config(home))
    elif action == "login":
        return login(config(home), *args)
    elif action == "reverse":
        print(reverse(config(home)))
    elif action == "egress":
        egress(config(home))
    elif action == "route":
        try:
            side, addr = route(config(home))
        except (OSError, ValueError, KeyError, qtcut.Stop, subprocess.SubprocessError) as exc:
            raise ValueError("当前数据库指向未知，无法核对三份活动配置：{}".format(type(exc).__name__))
        print("活动配置：青藤三份配置的五处地址均指向 {} ({})".format(side, addr), flush=True)
        rec = read_record(home)
        phase = rec["phase"] if rec else ""
        expected = {"": "CE", "stopping-ee": "CE", "resuming-ee": "EE", "ee": "EE", "stopping-ce": "EE", "resuming-ce": "CE"}
        if phase in expected and expected[phase] != side:
            raise ValueError("实际指向与本地切换记录不符")
    elif action == "record":
        rec = read_record(home)
        if rec:
            print(rec["phase"], "on" if rec.get("reverse") else "off", rec["snapshot"], sep="\n")
    elif action == "proof":
        prepare_proof(home, config(home), *args)
    elif action == "current":
        print(current(home))
    elif action == "launch":
        launch(home, args[0], args[1:])
    elif action == "worker":
        worker(home, args[0], args[1], args[2:])
    elif action == "running":
        with open(args[0], "rb") as stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return 0
            return 1
    elif action == "follow":
        return follow(args[0])
    else:
        raise ValueError("未知的管理脚本操作")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1], Path(sys.argv[2]), sys.argv[3:]))
    except subprocess.CalledProcessError as exc:
        # Never log argv or configuration contents.
        print("检查未通过，子命令退出码 {}".format(exc.returncode), file=sys.stderr)
        sys.exit(exc.returncode if 0 < exc.returncode < 126 else 1)
    except (OSError, ValueError, KeyError, TypeError, qtcut.Stop, subprocess.TimeoutExpired) as exc:
        print("检查未通过：{}".format(exc), file=sys.stderr)
    sys.exit(1)
