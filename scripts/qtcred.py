#!/usr/bin/env python3
"""把人工拿到的明文数据库口令变成各处可用的形式。口令只经隐藏输入或 0600 文件，不出现在命令行和输出里。

cnf     隐藏输入口令，写成 0600 的 mysql 客户端配置，转义已处理。供 obrefresh.py、qtswitch.py 和对账命令使用。
cipher  从上述配置读出口令，调用本环境青藤自带的加密函数生成产品密文，供 qtcut.py prepare-auth 使用。
        密文与本环境的加密配置绑定，换一个环境必须在那个环境里重新生成。
"""
import argparse
import getpass
import os
from pathlib import Path
import re
import subprocess
import sys

HELPER = Path(__file__).resolve().parent / "db_cipher.sh"


def quoted(value):
    """mysql 选项文件的双引号写法：反斜杠和双引号需要转义，# 在引号内按字面保留。"""
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def write_cnf(a):
    first = getpass.getpass("输入口令：")
    if first != getpass.getpass("再输入一次："):
        raise ValueError("两次输入不一致。")
    if not first or any(c in first for c in "\r\n\0"):
        raise ValueError("口令不能为空，也不能含换行。")
    lines = ["[client]\n"]
    for key in ("host", "port", "user"):
        value = getattr(a, key)
        if value:
            lines.append("{}={}\n".format(key, quoted(str(value))))
    lines.append("password={}\n".format(quoted(first)))
    # 独占创建，权限从一开始就是 0600，不覆盖已有文件
    fd = os.open(str(a.output), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.writelines(lines)
    print("已写入 {}（权限 0600）。".format(a.output))


def read_password(path):
    if not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError("口令配置须为仅属主可读的文件。")
    section, found = None, []
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if text.startswith("[") and text.endswith("]"):
            section = text[1:-1].strip().lower()
        elif section == "client" and "=" in text and text.split("=", 1)[0].strip() == "password":
            found.append(text.split("=", 1)[1].strip())
    if len(found) != 1:
        raise ValueError("口令配置的 [client] 段里需要恰好一行 password=。")
    value = found[0]
    if len(value) >= 2 and value[0] == value[-1] == '"':
        out, chars = [], iter(value[1:-1])
        escapes = {'"': '"', "\\": "\\", "t": "\t", "s": " ", "r": "\r", "n": "\n", "b": "\b"}
        for c in chars:
            if c == "\\":
                code = next(chars, "")
                if code not in escapes:
                    raise ValueError("口令配置含无法确认的转义，请用 cnf 子命令重新生成。")
                c = escapes[code]
            out.append(c)
        return "".join(out)
    if not value or any(c in value for c in "#\"' \t"):
        raise ValueError("口令含 # 或引号、空白时，配置里要用双引号包住。用本工具的 cnf 子命令生成最稳妥。")
    return value


def app_password(cnf):
    password = read_password(cnf)
    if not re.fullmatch(r"[A-Za-z0-9!@#_.-]{8,64}", password):
        raise ValueError("青藤应用口令须为 8–64 位，仅含字母、数字和 ! @ # _ . -，请检查原始输入。")
    return password


def cipher(a):
    password = app_password(a.cnf)
    command = ["bash", str(HELPER)] + (["--snapshot", str(a.snapshot)] if a.snapshot else []) + [str(a.output)]
    # 口令经标准输入交给加密助手，字符范围和回解校验都由它完成
    result = subprocess.run(command, input=((password + "\n") * 2).encode("utf-8"))
    if result.returncode:
        raise ValueError("未生成密文，原因见上面的提示。")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subs = p.add_subparsers(dest="action")
    cnf = subs.add_parser("cnf", help="隐藏输入口令，写成 0600 的 mysql 客户端配置")
    cnf.add_argument("output", type=Path, help="新文件，不能已存在")
    cnf.add_argument("--host")
    cnf.add_argument("--port", type=int)
    cnf.add_argument("--user", help="完整登录名，例如 用户@租户#集群")
    enc = subs.add_parser("cipher", help="从配置读出口令，生成本环境青藤可用的产品密文")
    enc.add_argument("output", type=Path, help="新的密文文件，不能已存在")
    enc.add_argument("--cnf", type=Path, required=True, help="青藤将要使用的那个企业版账号的口令配置")
    enc.add_argument("--snapshot", type=Path, help="qtcut.py backup --with-db-auth 生成的快照目录，用来固定集群身份")
    a = p.parse_args()
    if a.action == "cnf":
        write_cnf(a)
    elif a.action == "cipher":
        cipher(a)
    else:
        p.print_help()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as exc:
        sys.exit("操作终止：" + str(exc))
