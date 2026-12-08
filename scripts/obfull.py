#!/usr/bin/env python3
"""按经 DBA 确认的业务库清单调度 OBDUMPER / OBLOADER。默认预览，不连接数据库。"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

SYSTEM = {"oceanbase", "information_schema", "mysql", "sys", "performance_schema"}


def schema_list(path):
    names = [n.strip() for n in path.read_text(encoding="utf-8").splitlines() if n.strip()]
    if not names or any(not re.fullmatch(r"[A-Za-z0-9_]+", n) or n.lower() in SYSTEM for n in names):
        raise ValueError("清单须逐行填写经核对的业务库名，含特殊字符的库须由 DBA 单独适配。")
    if len({n.lower() for n in names}) != len(names) or not {"agent_monitor_db", "qt_patrol"}.issubset(names):
        raise ValueError("库名重复或缺少已知业务库 agent_monitor_db、qt_patrol。")
    return names


def route(side):
    def field(key):
        value = os.environ.get(side + "_" + key, "").strip()
        if not value:
            raise ValueError("缺少 " + side + "_" + key)
        return value
    host, port, tenant, user = (field(k) for k in ("HOST", "PORT", "TENANT", "USER"))
    cluster = os.environ.get(side + "_CLUSTER", "").strip()
    if tenant.lower() == "sys" or not port.isdigit() or not 1 <= int(port) <= 65535 or "@" in user:
        raise ValueError("请核对业务租户、数字端口及不含路由后缀的工具账号。")
    return {"host": host, "port": port, "tenant": tenant, "user": user, "cluster": cluster}


def inventory(path):
    files = {}
    for p in sorted(path.rglob("*")):
        if p.is_symlink():
            raise ValueError("导出目录含符号链接，请核对归档内容。")
        if p.is_file():
            digest = hashlib.sha256()
            with p.open("rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    digest.update(chunk)
            files[str(p.relative_to(path))] = digest.hexdigest()
    if not files:
        raise ValueError("导出目录为空。")
    return files


def transfer(tool, target, db, fmt, data_dir, log_dir, importing, threads=2):
    log_dir.mkdir(parents=True)
    args = [str(tool), "--no-sys", "-h", target["host"], "-P", target["port"], "-u", target["user"], "-t", target["tenant"]]
    if target["cluster"]:
        args += ["-c", target["cluster"]]
    args += ["-D", db, "--" + fmt, "--table", "*", "--thread", str(threads),
             "-f", str(data_dir), "--log-path", str(log_dir)]
    if importing and fmt == "csv":
        args += ["--max-errors", "0", "--max-discards", "0", "--strict=true"]
    with (log_dir / "console.txt").open("xb") as out:
        result = subprocess.run(args, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
    if result.returncode != 0:
        raise ValueError("{} / {} 失败，请在私有目录核对工具日志和已完成对象。".format(db, fmt))
    print("{} / {} 工具已返回，逐表结果见私有日志。".format(db, fmt), flush=True)


def empty_databases(dbs, target, client_file):
    # 使用与导入工具相同的账号与网络路径。由 DBA 确认其具有这些库全部对象的可见权限。
    if not client_file.is_file() or client_file.stat().st_mode & 0o077:
        raise ValueError("目标 mysql 客户端配置文件须仅属主可读。")
    login = target["user"] + "@" + target["tenant"] + ("#" + target["cluster"] if target["cluster"] else "")
    query = """SELECT DATABASE(), OB_VERSION(),
        (SELECT TENANT_NAME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE='USER'),
        (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()),
        (SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA=DATABASE()),
        (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=DATABASE())"""
    expected_version = os.environ.get("EE_VERSION", "").strip()
    if not expected_version:
        raise ValueError("EE_VERSION 需填写已核对的目标 OB_VERSION() 值。")
    for db in dbs:
        args = ["mysql", "--defaults-file=" + str(client_file), "--protocol=TCP", "--connect-timeout=8",
                "-h", target["host"], "-P", target["port"], "-u", login, "-D", db,
                "--batch", "--raw", "--skip-column-names", "-e", query]
        result = subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if result.returncode or result.stdout.decode("utf-8").strip().split("\t") != [
                db, expected_version, target["tenant"], "0", "0", "0"]:
            raise ValueError("目标库 {} 的身份、元数据可见权限或空库条件未通过。".format(db))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("export", "import"))
    parser.add_argument("--schemas", type=Path, required=True)
    parser.add_argument("--expected-count", type=int, default=7, help="DBA 独立盘点的业务库数，上次为 7")
    parser.add_argument("--work", type=Path, required=True, help="本次独占的新目录，导入使用同一目录")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--source-fenced", action="store_true", help="源业务写入已隔离，在途事务已排空")
    parser.add_argument("--export-reviewed", action="store_true", help="已审查导出及目标，两端业务写入保持隔离")
    parser.add_argument("--threads", type=int, default=2,
                        help="单库导数并发，1–16，默认 2。停服窗口内源端无业务负载，按演练实测选值")
    a = parser.parse_args()
    if not 1 <= a.threads <= 16:
        raise ValueError("--threads 须在 1–16 之间。")
    dbs = schema_list(a.schemas)
    if len(dbs) != a.expected_count:
        raise ValueError("清单库数与独立盘点数不一致；核实所有差异后再填写 --expected-count。")
    work = a.work.absolute()
    importing = a.action == "import"
    print("{}，{} 个业务库：{}".format(a.action, len(dbs), ", ".join(dbs)))
    if not a.execute:
        print("预览完成。执行时按清单逐库处理表定义和 CSV 数据，导入前先检查所有目标库。")
        return
    os.umask(0o077)
    side = "EE" if importing else "CE"
    target = route(side)
    tool = Path(os.environ.get(side + "_TOOL", ""))
    if not tool.is_absolute() or not tool.is_file() or not os.access(str(tool), os.X_OK):
        raise ValueError(side + "_TOOL 须为已演练的导数工具绝对路径。")
    archive = work / "dump"
    manifest = work / "export.json"
    if importing:
        if not a.export_reviewed:
            raise ValueError("先核对完整导出、日志、目标身份和业务隔离，再使用 --export-reviewed。")
        saved = json.loads(manifest.read_text(encoding="utf-8"))
        if saved["schemas"] != dbs or saved["files"] != inventory(archive):
            raise ValueError("库清单或导出文件 SHA-256 与完成时不符。")
        source = saved["source"]
        if all(target[k].lower() == source[k].lower() for k in ("host", "port", "tenant", "cluster")):
            raise ValueError("目标与导出记录中的源路由相同。")
        empty_databases(dbs, target, Path(os.environ.get("EE_CLIENT_CNF", "")).absolute())
        # 原子创建，防止并发导入及向部分成功的目标盲目重放。
        logs = work / "import-logs"
        logs.mkdir()
    else:
        if not a.source_fenced:
            raise ValueError("正式导出前先隔离所有源端业务写入并排空事务，再使用 --source-fenced。")
        work.mkdir(mode=0o700)
        archive.mkdir()
        logs = work / "export-logs"
    for fmt in ("ddl", "csv"):
        for db in dbs:
            data_dir = archive / db / fmt
            if not importing:
                data_dir.mkdir(parents=True)
            transfer(tool, target, db, fmt, data_dir, logs / db / fmt, importing, a.threads)
    if not importing:
        values = {"schemas": dbs, "source": target, "files": inventory(archive)}
        with manifest.open("x", encoding="utf-8") as out:
            json.dump(values, out, ensure_ascii=False, indent=2)
        print("已记录导出文件校验值，请按库核对工具逐表汇总并完成隔离恢复。")
    else:
        print("导入工具已返回。继续核对所有逐表日志、结构、行数、业务行值和自增位置后再开放业务。")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as exc:
        sys.exit("操作终止：" + str(exc))
