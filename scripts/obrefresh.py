#!/usr/bin/env python3
"""定时把 CE 的业务库整库刷新到企业版副本。Python 3.6+，标准库、kubectl、mysql 客户端和导数工具。

run 默认只做只读检查；加 --execute 才导出 CE、清空企业版的业务库并导入。
青藤照常运行时执行，各表导出时刻相差几分钟，副本不是严格的同一时刻。
保险：三份活动配置不全指向 CE、企业版上有业务会话、或目标身份不符时拒绝运行，避免清空正在使用的库。

连接参数沿用 obfull.py 的 CE_* / EE_* 环境变量，另需 CE_VERSION、CE_CLIENT_CNF。
口令只放在 0600 的 mysql 客户端配置文件和导数工具自身的受保护配置里，不经过命令行。
"""
import argparse
import contextlib
import fcntl
import hashlib
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import obfull  # noqa: E402
import qtcut  # noqa: E402

NAME = re.compile(r"[A-Za-z0-9_$]+")
RUN = re.compile(r"run-\d{8}-\d{6}(?:-\d{4,})?")
MARK = ".obrefresh"
STATUS = "last-refresh.json"
ACTIVE = "active-cutover.json"
# 近似数值列在两个版本里转成文本的写法可能不同，不能逐字节比较
APPROX = re.compile(r"(float|double|real)\b", re.I)
# 大对象列在库里取长度和 MD5。现场有 45 MB 的 longblob，逐字节取回会超出客户端的包上限，
# 一张 1.8 GB 的表转成十六进制还要占掉数倍的工作盘。
LARGE = re.compile(r"(tiny|medium|long)?(blob|text)\b", re.I)
IDENTITY = ("SELECT OB_VERSION(), VERSION(), "
            "(SELECT TENANT_NAME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE='USER')")


def side(label, tool=True):
    info = obfull.route(label)
    version = os.environ.get(label + "_VERSION", "").strip()
    cnf = os.environ.get(label + "_CLIENT_CNF", "").strip()
    path = Path(os.environ.get(label + "_TOOL", ""))
    if not version or not cnf:
        raise ValueError("缺少 {0}_VERSION 或 {0}_CLIENT_CNF。".format(label))
    cnf = Path(cnf).absolute()
    if not cnf.is_file() or cnf.stat().st_mode & 0o077:
        raise ValueError(label + "_CLIENT_CNF 须为仅属主可读的 mysql 客户端配置文件。")
    if tool and (not path.is_absolute() or not path.is_file() or not os.access(str(path), os.X_OK)):
        raise ValueError(label + "_TOOL 须为导数工具的绝对路径。")
    info.update(version=version, cnf=cnf, tool=path, label=label)
    return info


def sql(target, query, db=None, script=None, raw=True, output=None):
    login = target["user"] + "@" + target["tenant"] + ("#" + target["cluster"] if target["cluster"] else "")
    args = ["mysql", "--defaults-file=" + str(target["cnf"]), "--protocol=TCP", "--connect-timeout=8",
            "-h", target["host"], "-P", target["port"], "-u", login, "--batch", "--skip-column-names",
            # 表定义里有中文默认值和注释。客户端字符集落到 latin1 时（例如 cron 里没有 LANG），
            # SHOW CREATE TABLE 会报 ERROR 1366，所以不依赖运行环境的区域设置。
            "--default-character-set=utf8mb4"]
    if output is not None:
        args.extend(("--quick", "--max-allowed-packet=1073741824"))   # 客户端默认只收 16 MB 的行
    if raw:
        args.append("--raw")  # 不加时结果里的换行被转义，每行一条记录
    if db:
        args += ["-D", db]
    if query is not None:
        args += ["-e", query]
    try:
        result = subprocess.run(args, input=script if script is not None else b"",
                                stdout=output if output is not None else subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=900)
    except subprocess.TimeoutExpired:
        raise ValueError(target["label"] + " 的 SQL 超时。")
    if result.returncode:
        reason = (result.stderr.decode("utf-8", "replace").strip().splitlines() or ["无错误输出"])[-1]
        raise ValueError("{} 的 SQL 失败：{}".format(target["label"], reason[:200]))
    if output is None:
        return [line.split("\t") for line in result.stdout.decode("utf-8").splitlines() if line]


def identity(target):
    """源端必须是社区版，被清空的目标必须不是社区版。这一条不依赖具体环境的版本号和租户名。"""
    check_identity(target, sql(target, IDENTITY))


def check_identity(target, rows):
    if len(rows) != 1 or len(rows[0]) != 3 or [rows[0][0], rows[0][2]] != [target["version"], target["tenant"]]:
        raise ValueError("{0} 的版本或租户与 {0}_VERSION、{0}_TENANT 不符，已停止。".format(target["label"]))
    edition = rows[0][1].lower()
    if "oceanbase" not in edition or ("oceanbase_ce" in edition) != (target["label"] == "CE"):
        raise ValueError("{} 的发行版不对：源端应为社区版，目标应为企业版。".format(target["label"]))


def database_route(side):
    return {key: side[key] for key in ("host", "port", "tenant", "cluster", "version")}


def replica_scope(ce, ee, dbs, ce_endpoint):
    return {"ce": database_route(ce), "ee": database_route(ee), "schemas": sorted(dbs), "ceEndpoint": ce_endpoint}


def guard_config(context, ce_endpoint):
    """青藤的三份活动配置必须全部指向 CE。指向企业版或中转地址时，企业版正在被使用。"""
    cl = qtcut.Cluster(context or qtcut.command(["config", "current-context"]).strip())
    current = {cm: cl.get("configmap/" + cm)["data"][key] for cm, key in qtcut.FILES.items()}
    try:
        qtcut.require_ce(current, ce_endpoint)
    except qtcut.Stop as exc:
        raise ValueError("拒绝刷新：" + str(exc))


def guard_sessions(target, dbs):
    quoted = ", ".join("'" + db + "'" for db in dbs)
    rows = sql(target, "SELECT `DB`, `USER`, COUNT(*) FROM oceanbase.GV$OB_PROCESSLIST WHERE `DB` IN ({}) "
                   "GROUP BY `DB`, `USER`".format(quoted))
    if rows:
        raise ValueError("{} 的业务库上有会话（{}），已停止。".format(
            target["label"], "；".join("{} {} {} 个".format(*r) for r in rows)))


def tables(target, db):
    rows = sql(target, "SELECT TABLE_NAME FROM information_schema.TABLES "
                       "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'", db)
    names = sorted(r[0] for r in rows)
    if any(not NAME.fullmatch(n) for n in names):
        raise ValueError("{} 的 {} 有含特殊字符的表名，需人工处理。".format(target["label"], db))
    return names


def counts(target, db, names):
    if not names:
        return {}
    script = "".join("SELECT '{0}', COUNT(*) FROM `{0}`;\n".format(n) for n in names)
    rows = sql(target, None, db, script.encode("utf-8"))
    totals = {r[0]: int(r[1]) for r in rows if len(r) == 2}
    if set(totals) != set(names) or len(rows) != len(names):
        raise ValueError("{} 的 {} 表计数返回不完整。".format(target["label"], db))
    return totals


def active_tables(ce, db, days):
    """近几天有写入的表。统计视图不可用时返回空集，由前后两次计数的差异兜底。"""
    try:
        rows = sql(ce, "SELECT DISTINCT TABLE_NAME FROM oceanbase.DBA_TAB_MODIFICATIONS WHERE TABLE_OWNER = DATABASE() "
                       "AND `TIMESTAMP` >= DATE_SUB(CURDATE(), INTERVAL {} DAY)".format(int(days)), db)
    except ValueError:
        return set()
    return {r[0] for r in rows}


def reset_script(ce, dbs):
    lines = ["SET SESSION recyclebin = OFF;\n"]
    for db in dbs:
        rows = sql(ce, "SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA "
                       "WHERE SCHEMA_NAME = DATABASE()", db)
        if len(rows) != 1 or len(rows[0]) != 2 or not all(re.fullmatch(r"[A-Za-z0-9_]+", v) for v in rows[0]):
            raise ValueError("无法读取 CE 上 {} 的默认字符集。".format(db))
        lines.append("DROP DATABASE IF EXISTS `{0}`;\nCREATE DATABASE `{0}` DEFAULT CHARACTER SET {1} COLLATE {2};\n"
                     .format(db, rows[0][0], rows[0][1]))
    return "".join(lines).encode("utf-8")


def compare(db, before, after, loaded, active, slack, tolerance):
    """静态表要求行数完全一致；有写入的表只要求落在前后两次计数的范围附近。"""
    problems, moving = [], 0
    for table, first in sorted(before.items()):
        last, got = after.get(table), loaded.get(table)
        if got is None:
            problems.append("{}.{} 企业版缺少计数".format(db, table))
        elif last == first and table not in active:
            if got != first:
                problems.append("{}.{} CE={} 企业版={}".format(db, table, first, got))
        else:
            moving += 1
            pair = [first] if last is None else [first, last]
            low, high = min(pair) * (1 - tolerance) - slack, max(pair) * (1 + tolerance) + slack
            if not low <= got <= high:
                problems.append("{}.{} CE={}..{} 企业版={}".format(db, table, min(pair), max(pair), got))
    return problems, moving


def prune(root, keep):
    runs = sorted(p for p in root.iterdir()
                  if RUN.fullmatch(p.name) and p.is_dir() and not p.is_symlink() and (p / MARK).is_file())
    for old in runs[:-keep]:
        shutil.rmtree(str(old))


def note(root, text):
    with (root / "history.log").open("a", encoding="utf-8") as f:
        f.write("{} {}\n".format(time.strftime("%Y-%m-%d %H:%M:%S"), text))


@contextlib.contextmanager
def work_lock(root):
    configured = os.environ.get("QT_WORK_ROOT")
    if configured and root.resolve() != Path(configured).resolve():
        raise ValueError("--work-root 与本环境的 QT_WORK_ROOT 不一致。")
    if not root.is_dir():
        raise ValueError("--work-root 须为已有的私有目录。")
    fd = os.open(str(root / ".lock"), os.O_RDWR | os.O_CREAT, 0o600)
    with os.fdopen(fd, "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("本环境有刷新或切换正在运行，请等它结束后重试。")
        yield


def critical_tables(path, listed):
    available = {(db, name) for db, names in listed.items() for name in names}
    if path is None:
        return available
    rows = [line.strip().split(".") for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not rows or any(tuple(row) not in available for row in rows):
        raise ValueError("关键表清单须逐行填写 CE 上实际存在的 业务库.表名，且不能为空。")
    return {tuple(row) for row in rows}


def quote_name(name):
    return "`" + name.replace("`", "``") + "`"


def digest_query(columns, table):
    """逐行摘要用的查询，以及不参与逐行比较的近似数值列。两端必须用同一条语句。"""
    fields, loose = [], []
    for name, kind in columns:
        if APPROX.match(kind):
            loose.append(name)
        elif LARGE.match(kind):
            fields.append("CONCAT(LENGTH({0}), ':', MD5({0}))".format(quote_name(name)))
        else:
            # HEX 的字母表不含制表符、换行或 mysql 对 NULL 输出的标记。二进制、空串和重复行均可区分。
            fields.append("HEX(CAST({} AS BINARY))".format(quote_name(name)))
    query = "SET SESSION time_zone='+00:00'; SELECT {} FROM {}".format(", ".join(fields or ["1"]), quote_name(table))
    return query, loose


def approx_query(loose, table):
    parts = ", ".join("COUNT({0}), SUM({0}), MIN({0}), MAX({0})".format(quote_name(name)) for name in loose)
    return "SELECT {} FROM {}".format(parts, quote_name(table))


def table_digest(target, db, table, directory):
    """一张表的内容摘要。精确类型的列逐行转成十六进制后排序取摘要；近似数值列只比较计数、合计和最值。"""
    columns = sql(target, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS "
                  "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='{}' ORDER BY ORDINAL_POSITION".format(table), db)
    if not columns or any(len(row) != 2 for row in columns):
        raise ValueError("读不到 {} 的 {}.{} 列定义。".format(target["label"], db, table))
    query, loose = digest_query(columns, table)
    with tempfile.TemporaryFile(dir=str(directory)) as rows, tempfile.TemporaryFile(dir=str(directory)) as ordered:
        sql(target, query, db, output=rows)
        rows.seek(0)
        result = subprocess.run(["sort"], stdin=rows, stdout=ordered, stderr=subprocess.PIPE,
                                env=dict(os.environ, LC_ALL="C", TMPDIR=str(directory)))
        if result.returncode:
            raise ValueError("关键表排序失败，请核对管理机工作盘空间。")
        ordered.seek(0)
        digest, count = hashlib.sha256(), 0
        for block in iter(lambda: ordered.read(1024 * 1024), b""):
            count += block.count(b"\n")
            digest.update(block)
    totals = []
    if loose:
        found = sql(target, approx_query(loose, table), db)
        if len(found) != 1 or len(found[0]) != 4 * len(loose):
            raise ValueError("读不到 {} 的 {}.{} 近似数值列汇总。".format(target["label"], db, table))
        totals = [None if value == "NULL" else float(value) for value in found[0]]
    return {"columns": [name for name, _ in columns], "types": dict(columns), "rows": count,
            "digest": digest.hexdigest(), "approx": totals}


def same_content(a, b):
    """列名和顺序、行数、精确列摘要必须相同；近似数值列的汇总允许百万分之一的相对误差。"""
    if (a["columns"], a["rows"], a["digest"], len(a["approx"])) != (b["columns"], b["rows"], b["digest"], len(b["approx"])):
        return False
    return all((x is None and y is None) or
               (x is not None and y is not None and math.isclose(x, y, rel_tol=1e-6, abs_tol=1e-9))
               for x, y in zip(a["approx"], b["approx"]))


def type_notes(db, table, a, b):
    return ["{}.{}.{} CE={} 企业版={}".format(db, table, name, a["types"][name], b["types"].get(name))
            for name in a["columns"] if a["types"][name] != b["types"].get(name)]


def refresh(a):
    with work_lock(a.work_root):
        if (a.work_root / ACTIVE).exists():
            raise ValueError("本轮切换尚未完成回切，拒绝刷新企业版。")
        refresh_locked(a)


def refresh_locked(a, strict=False, critical_file=None):
    dbs = obfull.schema_list(a.schemas)
    if len(dbs) != a.expected_count:
        raise ValueError("清单库数与 --expected-count 不一致。")
    if not 1 <= a.threads <= 16 or a.keep < 1 or not 0 <= a.row_tolerance < 1 or a.row_slack < 0:
        raise ValueError("请核对 --threads（1–16）、--keep（≥1）、--row-tolerance（0–1）和 --row-slack（≥0）。")
    root = a.work_root.absolute()
    if not root.is_dir():
        raise ValueError("--work-root 须为已有的私有目录。")
    ce, ee = side("CE"), side("EE")
    if all(ce[k].lower() == ee[k].lower() for k in ("host", "port", "tenant", "cluster")):
        raise ValueError("CE_* 与 EE_* 指向同一个入口。")

    def guards():
        guard_config(a.context, a.ce_endpoint)
        identity(ce)
        identity(ee)
        guard_sessions(ee, dbs)
        if strict:
            qtcut.stopped_writers(qtcut.Cluster(a.context))
            guard_sessions(ce, dbs)

    guards()
    print("只读检查通过：青藤指向 {}，企业版 {}@{} 上没有业务会话。".format(a.ce_endpoint, ee["tenant"], ee["host"]))
    if not a.execute:
        print("预览结束。加 --execute 才会导出 {} 个库、清空企业版对应的库并导入。".format(len(dbs)))
        return
    os.umask(0o077)
    stem = time.strftime("run-%Y%m%d-%H%M%S")
    run = root / stem
    sequence = 0
    while os.path.lexists(str(run)):
        sequence += 1
        run = root / "{}-{:04d}".format(stem, sequence)
    run.mkdir(mode=0o700)
    (run / MARK).touch()
    status = {"run": run.name, "started": time.strftime("%Y-%m-%d %H:%M:%S"), "seconds": {},
              "verification": "strict" if strict else "online", "scope": replica_scope(ce, ee, dbs, a.ce_endpoint)}
    touched = False
    clock = time.time()

    def lap(stage):
        nonlocal clock
        status["seconds"][stage] = round(time.time() - clock)
        clock = time.time()

    try:
        listed = {db: tables(ce, db) for db in dbs}
        if not any(listed.values()):
            raise ValueError("CE 的业务库清单中看不到任何基础表，请核对权限和库名。")
        critical = critical_tables(critical_file, listed) if strict else set()
        before = {db: counts(ce, db, listed[db]) for db in dbs}
        wipe = reset_script(ce, dbs)
        for fmt in ("ddl", "csv"):
            for db in dbs:
                data = run / "dump" / db / fmt
                data.mkdir(parents=True)
                obfull.transfer(ce["tool"], ce, db, fmt, data, run / "export-logs" / db / fmt, False, a.threads)
        for db in dbs:
            if listed[db] and not any((run / "dump" / db / "ddl").rglob("*")):
                raise ValueError("{} 的表定义导出为空。".format(db))
        lap("export")
        guards()  # 导出期间青藤可能已被切走，清空前再核对一次
        touched = True
        qtcut.write_json(root / STATUS, dict(status, result="running"))
        sql(ee, None, script=wipe)
        lap("reset")
        for fmt in ("ddl", "csv"):
            for db in dbs:
                obfull.transfer(ee["tool"], ee, db, fmt, run / "dump" / db / fmt,
                                run / "import-logs" / db / fmt, True, a.threads)
        lap("import")
        problems, moving, type_diffs = [], 0, []
        for db in dbs:
            if tables(ee, db) != listed[db] or (strict and tables(ce, db) != listed[db]):
                problems.append("{} 的表清单与 CE 不一致".format(db))
                continue
            after, loaded = counts(ce, db, listed[db]), counts(ee, db, listed[db])
            if strict:
                for name in listed[db]:
                    if not before[db][name] == after[name] == loaded[name]:
                        problems.append("{}.{} CE 导出前={} 导入后={} 企业版={}".format(
                            db, name, before[db][name], after[name], loaded[name]))
                    elif (db, name) in critical:
                        source, loaded_copy = table_digest(ce, db, name, run), table_digest(ee, db, name, run)
                        if source["rows"] != after[name] or not same_content(source, loaded_copy):
                            problems.append("{}.{} 列或行内容不一致".format(db, name))
                        type_diffs.extend(type_notes(db, name, source, loaded_copy))
            else:
                found, changing = compare(db, before[db], after, loaded, active_tables(ce, db, a.active_days),
                                          a.row_slack, a.row_tolerance)
                problems += found
                moving += changing
        if strict:
            guards()
            status["critical_tables"] = sorted(".".join(pair) for pair in critical)
            # 两个版本对同一列类型的写法可能不同，只记录供人工查看，不作为失败条件
            status["column_type_differences"] = type_diffs[:50]
        lap("verify")
        status.update(tables=sum(len(v) for v in listed.values()), moving_tables=moving)
        if problems:
            status["problems"] = problems[:50]
            raise ValueError("导入后核对未通过，共 {} 项，详见 {}。".format(len(problems), STATUS))
    except BaseException as exc:
        status.update(finished=time.strftime("%Y-%m-%d %H:%M:%S"), result="failed", error=str(exc)[:500])
        if touched:
            qtcut.write_json(root / STATUS, status)
        note(root, "{} 失败（企业版{}）：{}".format(run.name, "已被改动" if touched else "未改动", str(exc)[:200]))
        raise
    status.update(finished=time.strftime("%Y-%m-%d %H:%M:%S"), result="ok")
    qtcut.write_json(root / STATUS, status)
    note(root, "{} 成功，{} 张表，耗时 {}".format(run.name, status["tables"], status["seconds"]))
    prune(root, a.keep)
    print("刷新完成：{} 张表，其中 {} 张按有写入的表核对。各阶段秒数 {}".format(
        status["tables"], moving, status["seconds"]))


def rehearse(a):
    """对现有副本试跑内容比对。只读两端，不改任何数据。近期没有写入却内容不同的表说明比对方法有问题。"""
    dbs = obfull.schema_list(a.schemas)
    if len(dbs) != a.expected_count:
        raise ValueError("清单库数与 --expected-count 不一致。")
    root = a.work_root.absolute()
    ce, ee = side("CE", False), side("EE", False)
    identity(ce)
    identity(ee)
    report(a)
    listed = {db: tables(ce, db) for db in dbs}
    chosen = critical_tables(a.critical_tables, listed)
    started, same, skipped, expected, suspicious = time.time(), 0, 0, [], []
    with tempfile.TemporaryDirectory(dir=str(root)) as scratch:
        for db in dbs:
            names = [n for n in listed[db] if (db, n) in chosen]
            on_ee = set(tables(ee, db))
            active = active_tables(ce, db, a.active_days)
            have, got = counts(ce, db, names), counts(ee, db, [n for n in names if n in on_ee])
            for name in names:
                if have[name] != got.get(name):
                    skipped += 1
                elif same_content(table_digest(ce, db, name, Path(scratch)), table_digest(ee, db, name, Path(scratch))):
                    same += 1
                else:
                    (expected if name in active else suspicious).append("{}.{}".format(db, name))
    print("内容一致 {} 张；行数不同未比对 {} 张；近期有写入且内容不同 {} 张；用时 {} 秒。".format(
        same, skipped, len(expected), round(time.time() - started)))
    for line in suspicious:
        print("  近期没有写入却内容不同：" + line)
    if suspicious:
        raise ValueError("有 {} 张静态表比对不一致，停服后的严格对账会因此失败，先查明原因。".format(len(suspicious)))


def report(a):
    path = a.work_root.absolute() / STATUS
    if not path.is_file():
        raise ValueError("还没有刷新记录。")
    status = qtcut.read_json(path)
    age = (time.time() - time.mktime(time.strptime(status["started"], "%Y-%m-%d %H:%M:%S"))) / 3600
    print("最近一次改动企业版的刷新：{}，结果 {}，开始于 {}（{:.1f} 小时前），各阶段秒数 {}".format(
        status["run"], status["result"], status["started"], age, status.get("seconds", {})))
    for line in status.get("problems", []):
        print("  " + line)
    if status["result"] != "ok":
        raise ValueError("企业版副本不可用：" + status.get("error", "上一次刷新没有跑完"))
    if not math.isfinite(a.max_age_hours) or a.max_age_hours < 0 or age < 0:
        raise ValueError("请核对管理机时钟及副本允许的有效期。")
    if age > a.max_age_hours:
        raise ValueError("企业版副本已超过 {} 小时没有刷新。".format(a.max_age_hours))
    return status


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subs = p.add_subparsers(dest="action")
    run = subs.add_parser("run", help="只读检查；加 --execute 才刷新企业版副本")
    run.add_argument("--schemas", type=Path, required=True, help="业务库清单，与 obfull.py 相同")
    run.add_argument("--expected-count", type=int, default=os.environ.get("QT_EXPECTED_COUNT", "7"))
    run.add_argument("--work-root", type=Path, required=True, help="已有的私有目录，存放每次导出、日志和状态")
    run.add_argument("--context", help="kubectl 上下文，默认取当前上下文")
    run.add_argument("--ce-endpoint", default=os.environ.get("QT_CE_ENDPOINT") or qtcut.SOURCE,
                     help="从环境盘点独立确认的 CE 业务地址，默认 QT_CE_ENDPOINT")
    run.add_argument("--threads", type=int, default=2)
    run.add_argument("--keep", type=int, default=2, help="保留最近几次的导出目录，默认 2")
    run.add_argument("--active-days", type=int, default=2, help="近几天有写入的表按范围核对，默认 2")
    run.add_argument("--row-slack", type=int, default=1000, help="有写入的表允许的行数绝对偏差，默认 1000")
    run.add_argument("--row-tolerance", type=float, default=0.05, help="有写入的表允许的行数相对偏差，默认 0.05")
    run.add_argument("--execute", action="store_true")
    status = subs.add_parser("status", help="查看企业版副本的状态；可用且够新时退出码为 0")
    status.add_argument("--work-root", type=Path, required=True)
    status.add_argument("--max-age-hours", type=float, default=36)
    verify = subs.add_parser("verify", help="只读演练停服后的内容比对：量出耗时，提前发现两个版本的格式差异")
    verify.add_argument("--schemas", type=Path, required=True)
    verify.add_argument("--expected-count", type=int, default=os.environ.get("QT_EXPECTED_COUNT", "7"))
    verify.add_argument("--work-root", type=Path, required=True)
    verify.add_argument("--max-age-hours", type=float, default=36)
    verify.add_argument("--active-days", type=int, default=2)
    verify.add_argument("--critical-tables", type=Path, default=os.environ.get("QT_CRITICAL_TABLES") or None,
                        help="只比对其中的 库.表，默认全部表")
    a = p.parse_args()
    if a.action == "run":
        refresh(a)
    elif a.action in ("status", "verify"):
        with work_lock(a.work_root):
            if (a.work_root / ACTIVE).exists():
                raise ValueError("本轮切换仍在进行或企业版正在承载业务，请查看 active-cutover.json。")
            (report if a.action == "status" else rehearse)(a)
    else:
        p.print_help()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, qtcut.Stop) as exc:
        sys.exit("操作终止：" + str(exc))
