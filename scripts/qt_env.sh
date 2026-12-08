#!/usr/bin/env bash
# 补全 .env 里切换要用的配置：青藤切到企业版后连哪里、用什么账号、从哪些容器做登录探测。
# 人只需要提供企业版的地址、端口、租户、账号和口令（同步那一组，已经在 .env 里），其余的由它推出来。
# 在管理机执行。只用 Python 3 标准库和 kubectl，也可以通过 bash -s 直接传入。
#
#   qt_env.sh              预览：哪些项是空的，打算填什么，依据是什么。只读
#   qt_env.sh --execute    把空着的项填上。已经填了的不动
#   qt_env.sh --audit      已填的也重新推一遍，和现有的值对照。只读
#
# 选项：--home 目录（默认 /data/king）
#
# 推导的规则，与测试环境验证过的写法相同：
#   APP_HOST、APP_PORT    直连企业版入口，等于 EE_HOST、EE_PORT。经中转时要人改成中转地址
#   APP_LOGIN             沿用企业版的同步账号：EE_USER@EE_TENANT#EE_CLUSTER
#   APP_PASSWORD          该账号的口令，等于 EE_PASSWORD
#   PROBE_CONTAINERS      连库组件里自带 SQL 客户端的容器，Pod 网络和主机网络各取一个。CE 管理客户端 obclient
#                         只有位于连库组件可以调度到的节点上才算：别的节点不是业务出口，也不在放通范围内
#   CE_PROBE_CONTAINERS   同上，去掉使用共享凭据的 obclient
# 口令不出现在输出里。有切换记录（切换进行中或在企业版期间）时不写；写入前等同步锁，写完让程序重读一遍，读不过就还原。
# 填好之后用 scripts/qt_check.sh 和 scripts/qt_switch.sh to-ee 的预览验证账号和探测容器。
# 退出码：0 必填的五项都已填好；3 还有要人决定的项；1 失败；2 用法错误。
exec python3 -B - "$@" <<'PY'
import argparse
import datetime
import fcntl
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import time

REQUIRED = ["APP_HOST", "APP_PORT", "APP_LOGIN", "APP_PASSWORD", "PROBE_CONTAINERS"]
KEYS = REQUIRED + ["CE_PROBE_CONTAINERS"]
CONFIG_MAPS = {"titan-java-config", "titan-php-config", "patrol-config"}   # 与 ee_access.sh 相同
CLIENT = "statefulset/obclient"            # CE 管理客户端，凭据与业务共享
BACKUP = "deployment/titan-backup"         # 备份服务读共享文件里的连库配置，不挂上面三份配置，按名字认（与 ee_access.sh 相同）
CLIENTS = ["mysql", "mariadb", "obclient"]  # 程序接受的三种客户端，按这个顺序优先
KEY = re.compile(r"^[A-Z][A-Z0-9_]*$")
PASSWORD = re.compile(r"^[A-Za-z0-9!@#_.-]{8,64}$")   # 程序对 APP_PASSWORD 的要求
PLAIN = re.compile(r"^[A-Za-z0-9._:/-]*$")
FIND = "for c in mysql mariadb obclient; do if command -v $c >/dev/null 2>&1; then echo $c; exit 0; fi; done; echo none"


class Problem(Exception):
    pass


def parse(text):
    """与程序读 .env 的规则相同：每行 键=值，值可用单引号包住，不做展开，# 只在行首是注释。"""
    values = {}
    for n, line in enumerate(text.split("\n"), 1):
        if not line.strip() or line.strip().startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not KEY.match(key):
            raise Problem(".env 第 %d 行不是“键=值”的形式" % n)
        if key in values:
            raise Problem(".env 第 %d 行重复定义了 %s" % (n, key))
        if not key.endswith("_PASSWORD"):
            value = value.strip()
        if value.startswith("'"):
            if len(value) < 2 or not value.endswith("'") or "'" in value[1:-1]:
                raise Problem(".env 第 %d 行 %s 的单引号不成对" % (n, key))
            value = value[1:-1]
        values[key] = value
    return values


def render(key, value):
    if "'" in value or "\n" in value:
        raise Problem("%s 的值里有单引号或换行，写不进 .env" % key)
    return "%s=%s" % (key, value if PLAIN.match(value) and not key.endswith("_PASSWORD") else "'" + value + "'")


def merged(text, updates):
    """把 updates 写进 .env 的文本：已有的空行原地替换，没有的追加在末尾，其余各行一字不动。"""
    lines, done = text.split("\n"), set()
    for i, line in enumerate(lines):
        key = line.partition("=")[0].strip()
        if key in updates and not line.strip().startswith("#"):
            lines[i] = render(key, updates[key])
            done.add(key)
    rest = [k for k in KEYS if k in updates and k not in done]
    if rest:
        while lines and lines[-1] == "":
            lines.pop()
        lines += ["", "# ---- 切换要用的配置，由 qt_env.sh 补全 ----"] + [render(k, updates[k]) for k in rest] + [""]
    return "\n".join(lines)


def kubectl(cfg, args, timeout=45):
    cmd = [cfg.get("KUBECTL") or "kubectl", "--request-timeout=30s", "--namespace", cfg.get("K8S_NAMESPACE") or "qtsa"]
    if cfg.get("K8S_CONTEXT"):
        cmd += ["--context", cfg["K8S_CONTEXT"]]
    if cfg.get("KUBECONFIG"):
        cmd += ["--kubeconfig", cfg["KUBECONFIG"]]
    try:
        return subprocess.run(cmd + args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise Problem("kubectl 没有执行成功：%s" % e)


def uses_database(spec):
    for volume in spec.get("volumes", []):
        for source in [volume] + volume.get("projected", {}).get("sources", []):
            if source.get("configMap", {}).get("name") in CONFIG_MAPS:
                return True
    for container in spec.get("containers", []) + spec.get("initContainers", []):
        for entry in container.get("envFrom", []):
            if entry.get("configMapRef", {}).get("name") in CONFIG_MAPS:
                return True
        for entry in container.get("env", []):
            if entry.get("valueFrom", {}).get("configMapKeyRef", {}).get("name") in CONFIG_MAPS:
                return True
    return False


def matches_requirement(requirement, attributes):
    key, op = requirement["key"], requirement["operator"]
    values = requirement.get("values", [])
    if op == "Exists":
        return key in attributes
    if op == "DoesNotExist":
        return key not in attributes
    value = attributes.get(key)
    if op == "In":
        return value in values
    if op == "NotIn":
        return value not in values
    if op in ("Gt", "Lt") and len(values) == 1:
        try:
            actual, limit = int(value), int(values[0])
        except (TypeError, ValueError):
            return False
        return actual > limit if op == "Gt" else actual < limit
    raise Problem("无法识别节点亲和条件 " + op)


def candidate_node(node, spec):
    """组件能不能调度到这个节点：节点名、节点选择条件和必需的节点亲和，规则与 ee_access.sh 相同。"""
    name = node["metadata"]["name"]
    labels = node["metadata"].get("labels", {})
    if spec.get("nodeName") and spec["nodeName"] != name:
        return False
    if any(labels.get(k) != v for k, v in spec.get("nodeSelector", {}).items()):
        return False
    affinity = spec.get("affinity", {}).get("nodeAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution")
    if affinity is None:
        return True
    for term in affinity["nodeSelectorTerms"]:
        expressions, fields = term.get("matchExpressions", []), term.get("matchFields", [])
        if (expressions or fields) and all(matches_requirement(r, labels) for r in expressions) and all(
                matches_requirement(r, {"metadata.name": name}) for r in fields):
            return True
    return False


def ready(pod):
    if pod.get("metadata", {}).get("deletionTimestamp") or pod.get("status", {}).get("phase") != "Running":
        return False
    return any(c.get("type") == "Ready" and c.get("status") == "True" for c in pod.get("status", {}).get("conditions", []))


def listing(cfg, resource):
    got = kubectl(cfg, ["get", resource, "-o", "json"])
    if got.returncode:
        raise Problem("读不到集群里的清单 %s：%s" % (resource, got.stderr.decode("utf-8", "replace").strip()[:200]))
    try:
        return json.loads(got.stdout).get("items", [])
    except (ValueError, AttributeError):
        raise Problem("集群清单 %s 的格式读不懂" % resource)


def discover(cfg, notes, alias):
    """在业务出口上找自带 SQL 客户端的容器，Pod 网络和主机网络各取一个。只读。alias 记下每个 Pod 属于哪个组件。"""
    items = listing(cfg, "deployments,statefulsets,daemonsets,replicasets,pods")
    nodes = listing(cfg, "nodes")
    by_uid = {o["metadata"]["uid"]: o for o in items}
    # 业务出口所在的节点：连库组件可以调度到哪些节点，按 Pod 网络和主机网络分开。
    business_nodes = {False: set(), True: set()}
    for o in items:
        if o.get("kind") not in ("Deployment", "StatefulSet", "DaemonSet") or o.get("spec", {}).get("replicas", 1) == 0:
            continue
        spec = o.get("spec", {}).get("template", {}).get("spec", {})
        if uses_database(spec) or o["kind"].lower() + "/" + o["metadata"]["name"] == BACKUP:
            business_nodes[bool(spec.get("hostNetwork"))].update(n["metadata"]["name"] for n in nodes if candidate_node(n, spec))

    def top(obj):
        while True:
            owner = next((r["uid"] for r in obj["metadata"].get("ownerReferences", []) if r.get("controller")), None)
            if owner not in by_uid:
                return obj
            obj = by_uid[owner]

    found = {False: [], True: []}   # 是否主机网络 -> [(排序键, 写法)]
    seen = set()
    for pod in sorted((o for o in items if o.get("kind") == "Pod" and ready(o)), key=lambda o: o["metadata"]["name"]):
        owner = top(pod)
        ref = owner["kind"].lower() + "/" + owner["metadata"]["name"]
        alias[pod["metadata"]["name"]] = ref
        if owner["kind"] not in ("Deployment", "StatefulSet", "DaemonSet") or ref in seen:
            continue
        business = uses_database(pod["spec"]) or ref == BACKUP
        if not business and ref != CLIENT:
            continue
        host_network, node = bool(pod["spec"].get("hostNetwork")), pod["spec"].get("nodeName", "")
        if not business and node not in business_nodes[host_network]:
            notes.append("obclient 在节点 %s 上，连库组件调度不到那里，它不是业务出口，不用它做登录探测" % (node or "?"))
            seen.add(ref)
            continue
        seen.add(ref)   # 同一个组件的副本用同一个镜像，看一个就够
        for container in sorted((c["name"] for c in pod["spec"]["containers"]), key=lambda c: c != owner["metadata"]["name"]):
            out = kubectl(cfg, ["exec", pod["metadata"]["name"], "-c", container, "--", "sh", "-c", FIND], timeout=20)
            client = out.stdout.decode("utf-8", "replace").strip().splitlines()[-1:] if out.returncode == 0 else []
            if client and client[0] in CLIENTS:
                # 业务组件优先于管理客户端，mysql 优先于其他客户端，其余按名字，保证每次推出来的一样。
                key = (not business, CLIENTS.index(client[0]), ref)
                found[host_network].append((key, "%s/%s=%s" % (ref, container, client[0])))
                break
    chosen = []
    for host_network, label in ((False, "Pod 网络"), (True, "主机网络")):
        if found[host_network]:
            pick = sorted(found[host_network])[0][1]
            chosen.append(pick)
            notes.append("%s的登录探测用 %s（这一类里自带 SQL 客户端的容器共 %d 个）" % (label, pick, len(found[host_network])))
        else:
            notes.append("%s这一类出口里没有自带 SQL 客户端的容器，登录探测覆盖不到它；它到企业版通不通由出口检查（ee_access.sh）覆盖" % label)
    return chosen


def propose(cfg, want_all, notes, alias):
    """返回 {键: 建议值} 和 {键: 不能自动确定的原因}。want_all 为假时只管现在空着的键。"""
    out, manual = {}, {}
    for k in ("EE_HOST", "EE_PORT", "EE_USER", "EE_TENANT", "EE_PASSWORD"):
        if not cfg.get(k):
            raise Problem(".env 里的 %s 还没有填。先把企业版同步那一组填好，这几项才推得出来" % k)
    need = lambda k: want_all or not cfg.get(k)
    ee_login = "%s@%s" % (cfg["EE_USER"], cfg["EE_TENANT"]) + ("#" + cfg["EE_CLUSTER"] if cfg.get("EE_CLUSTER") else "")

    if need("APP_HOST") or need("APP_PORT"):
        if not want_all and (cfg.get("APP_HOST") or cfg.get("APP_PORT")):
            manual["APP_HOST" if not cfg.get("APP_HOST") else "APP_PORT"] = "APP_HOST 和 APP_PORT 只填了一个，另一个请人确认后补上"
        else:
            out["APP_HOST"], out["APP_PORT"] = cfg["EE_HOST"], cfg["EE_PORT"]
    if need("APP_LOGIN"):
        out["APP_LOGIN"] = ee_login
    if need("APP_PASSWORD"):
        login = cfg.get("APP_LOGIN") if cfg.get("APP_LOGIN") and not want_all else ee_login
        if login != ee_login:
            manual["APP_PASSWORD"] = "APP_LOGIN 填的不是企业版的同步账号，它的口令只能由人提供"
        elif not PASSWORD.match(cfg["EE_PASSWORD"]):
            manual["APP_PASSWORD"] = "企业版同步账号的口令不符合青藤配置的要求（8 到 64 位，只含字母、数字和 !@#_.-），不能沿用，需要另定应用账号"
        else:
            out["APP_PASSWORD"] = cfg["EE_PASSWORD"]
    probes = cfg.get("PROBE_CONTAINERS", "").split()
    if need("PROBE_CONTAINERS"):
        found = discover(cfg, notes, alias)
        if found:
            out["PROBE_CONTAINERS"] = " ".join(found)
            probes = found
        else:
            manual["PROBE_CONTAINERS"] = "集群里没有找到自带 mysql、mariadb 或 obclient 客户端的连库容器，需要人指定"
            probes = []
    if need("CE_PROBE_CONTAINERS") and probes:
        independent = [p for p in probes if not p.startswith(CLIENT + "/") and not re.match(r"obclient-\d+/", p)]
        if independent and len(independent) != len(probes):
            out["CE_PROBE_CONTAINERS"] = " ".join(independent)
            notes.append("CE 一侧的探测不用 obclient：它和业务共用凭据，企业版期间重建后可能登不上 CE")
        elif not independent:
            notes.append("探测容器只有 obclient，CE 一侧没有独立的探测出口，CE_PROBE_CONTAINERS 留空；切出预览会提示是否需要 switch isolate-client")
    return out, manual


def shown(key, value):
    return "（不显示）" if key.endswith("_PASSWORD") else value


def record(home, statement, before, after, verified):
    """在变更记录里追加一条，格式与程序写的相同。"""
    by = os.environ.get("SUDO_USER") or os.environ.get("USER") or "?"
    entry = {"id": secrets.token_hex(13).upper(), "time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
             "where": "管理机 " + os.path.join(home, ".env"), "statement": statement, "before": before, "after": after,
             "by": "qt_env.sh（%s@%s）" % (by, socket.gethostname()), "verified": verified,
             "rollback": "把这几项在 .env 里改回空", "status": "done"}
    os.makedirs(os.path.join(home, "logs"), mode=0o700, exist_ok=True)
    fd = os.open(os.path.join(home, "logs", "changes.jsonl"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def write(path, text):
    tmp = path + ".qt-env.%d" % os.getpid()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def main():
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--home", default="/data/king")
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--audit", action="store_true")
    try:
        args = ap.parse_args()
    except SystemExit:
        print("用法：qt_env.sh [--home 目录] [--execute | --audit]", file=sys.stderr)
        return 2
    if args.execute and args.audit:
        print("--audit 只读，不能和 --execute 一起用", file=sys.stderr)
        return 2
    home = os.path.abspath(args.home)
    path = os.path.join(home, ".env")
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read()
    except OSError as e:
        raise Problem("读不了 %s：%s" % (path, e.strerror))
    cfg = parse(text)
    empty = [k for k in REQUIRED if not cfg.get(k)]
    print("运行目录 %s" % home)
    if not empty and not args.audit:
        print("切换要用的五项都已填写：APP_HOST、APP_PORT、APP_LOGIN、APP_PASSWORD、PROBE_CONTAINERS。没有要补的。")
        return 0

    notes, alias = [], {}
    proposed, manual = propose(cfg, args.audit, notes, alias)

    def same(k):
        """探测容器可以写 Pod 名，也可以写它所属的组件，指的是同一个容器时算一致。"""
        if cfg.get(k) == proposed[k]:
            return True
        if not k.endswith("PROBE_CONTAINERS"):
            return False
        expand = lambda v: sorted((alias.get(e.split("/")[0], e.split("/")[0]) + "/" + e.split("/", 1)[1]) if e.count("/") == 1 else e for e in v.split())
        return expand(cfg.get(k, "")) == expand(proposed[k])
    if args.audit:
        print("把已填的重新推了一遍，和现有的值对照（只读）：")
        for k in KEYS:
            if k in manual:
                print("  %-20s 推不出来：%s" % (k, manual[k]))
            elif k not in proposed:
                print("  %-20s 现有 %s；按规则这一项留空" % (k, shown(k, cfg.get(k) or "空")) if cfg.get(k) else "  %-20s 空，按规则也留空" % k)
            elif same(k):
                print("  %-20s 一致：%s" % (k, shown(k, cfg[k])))
            elif not cfg.get(k):
                print("  %-20s 现在是空的，按规则应为 %s" % (k, shown(k, proposed[k])))
            else:
                print("  %-20s 不同：现有 %s，按规则是 %s" % (k, shown(k, cfg[k]), shown(k, proposed[k])))
        for n in notes:
            print("  说明：" + n)
        return 0

    updates = {k: v for k, v in proposed.items() if not cfg.get(k)}
    print("现在空着的：%s" % "、".join(empty))
    why = {"APP_HOST": "直连企业版入口，同 EE_HOST", "APP_PORT": "同 EE_PORT", "APP_LOGIN": "沿用企业版的同步账号",
           "APP_PASSWORD": "同步账号的口令，同 EE_PASSWORD", "PROBE_CONTAINERS": "集群里自带 SQL 客户端的容器",
           "CE_PROBE_CONTAINERS": "去掉共用凭据的 obclient"}
    for k in KEYS:
        if k in updates:
            print("  %-20s 填 %s    （%s）" % (k, shown(k, updates[k]), why[k]))
        elif k in manual:
            print("  %-20s 不能自动确定：%s" % (k, manual[k]))
    for n in notes:
        print("  说明：" + n)
    left = [k for k in REQUIRED if not cfg.get(k) and k not in updates]
    if not args.execute:
        print("预览结束，什么都没有改。加 --execute 把上面这些填进 .env；已经填了的不会动。")
        return 3 if left else 0
    if not updates:
        print("没有能自动填的项。")
        return 3

    if os.path.lexists(os.path.join(home, "state", "cutover.json")):
        raise Problem("有切换记录（切换进行中或青藤在企业版上）。这一轮用的配置已经定了，等切回 CE 之后再补")
    os.makedirs(os.path.join(home, "state"), mode=0o700, exist_ok=True)
    lock = open(os.path.join(home, "state", "lock"), "a+")
    deadline = time.time() + 300
    while True:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError:
            if time.time() > deadline:
                raise Problem("等了 5 分钟没有拿到同步锁，没有改 .env。稍后再试")
            time.sleep(2)
    try:
        with open(path, encoding="utf-8") as f:
            current = f.read()
        if current != text:
            raise Problem(".env 在预览之后被改过，没有写。重新执行一次")
        new = merged(text, updates)
        if parse(new) != dict(cfg, **updates):
            raise Problem("合并后的 .env 与预期不符，没有写")
        write(path, new)
        # 让程序自己重读一遍。它不认这份配置就还原，免得同步服务下次启动时读不了。
        verified = "脚本按程序的规则重读通过"
        program = os.path.join(home, "qt-king")
        if os.access(program, os.X_OK):
            check = subprocess.run([program, "tidy", "--home", home], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
            err = check.stderr.decode("utf-8", "replace")
            if check.returncode and "不认识的命令" not in err:
                write(path, text)
                raise Problem("程序不接受补全后的 .env，已还原：" + err.strip()[:300])
            if not check.returncode:
                verified = "程序重读 .env 通过"
        record(home, "补全切换要用的配置：" + " ".join(k for k in KEYS if k in updates), "空",
               "；".join("%s=%s" % (k, shown(k, updates[k])) for k in KEYS if k in updates), verified)
    finally:
        lock.close()
    print("已写入 %s：%s。%s，已记进 logs/changes.jsonl。" % (path, "、".join(k for k in KEYS if k in updates), verified))
    if left:
        print("还要人决定的：%s" % "、".join(left))
        return 3
    print("接下来用 scripts/qt_check.sh 验证账号，用 scripts/qt_switch.sh to-ee 的预览验证探测容器（都不停服）。")
    return 0


try:
    sys.exit(main())
except Problem as e:
    print("错误： %s" % e, file=sys.stderr)
    sys.exit(1)
PY
