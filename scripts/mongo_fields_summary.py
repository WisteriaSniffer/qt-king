#!/usr/bin/env python3
"""汇总 mongo_fields.sh 的输出：名字像编号的字段各是什么类型、出现在多少个集合里。

汇总按字段名和类型筛选的候选项。字符串也可能保存业务编号的文本形式。
每个集合只抽一条文档。退出码 0 表示清单内集合均完成抽样，2 表示部分覆盖，
1 表示认证失败、输出损坏或没有可用的业务集合。
用法：python3 scripts/mongo_fields_summary.py fields.tsv
"""
import collections
import re
import sys

ID_LIKE = re.compile(r"(id|Id|ID|uuid|Uuid|group|Group)$")
# 操作系统的进程号、用户号、组号，与数据库无关
OS_IDS = re.compile(r"^(p?pid|[es]?[ug]id|nspid|.*[Pp]id|.*process_id|sessionId)$")


def main(path):
    with open(path, encoding="utf-8") as source:
        lines = [line.rstrip("\n") for line in source if line.strip()]
    if any(line == "AUTH_FAILED" for line in lines):
        sys.exit("采集时登录 Mongo 失败，没有可以汇总的内容。")
    if not lines or lines[-1] != "DONE":
        sys.exit("采集的输出没有以 DONE 结尾，是不完整的，不能用来下结论。请重新采集。")
    collections_seen, with_docs = 0, 0
    types = collections.defaultdict(collections.Counter)
    places = collections.defaultdict(set)
    unread, uncovered, unknown_counts = [], [], []
    expected, seen, skipped = {}, collections.defaultdict(set), {}
    for line in lines:
        part = line.split("\t")
        tag = part[0]
        if tag not in ("DB", "COL", "ERR", "MORE"):
            continue
        if len(part) < 3 or not part[1] or not part[2]:
            sys.exit("采集记录缺少库、集合或数量。")
        db = part[1]
        if tag == "DB":
            if db in expected or not part[2].isdigit():
                sys.exit("采集的库清单重复或数量无效。")
            expected[db] = int(part[2])
            continue
        if db not in expected:
            sys.exit("采集记录缺少对应的库清单。")
        if tag == "MORE":
            if db in skipped or not part[2].isdigit() or int(part[2]) <= 0:
                sys.exit("跳过集合的清单重复或数量无效。")
            skipped[db] = int(part[2])
            missing = part[3:]
            if missing and len(set(missing)) != skipped[db]:
                sys.exit("跳过集合的数量与名单不符。")
            uncovered.append("{} 共 {} 个{}".format(db, skipped[db], "：" + "、".join(missing) if missing else ""))
            continue
        if part[2] in seen[db]:
            sys.exit("采集清单内有重复的集合。")
        seen[db].add(part[2])
        if tag == "ERR":
            unread.append(part[1] + "." + part[2])
            continue
        if len(part) != 5 or (part[3] != "-1" and not part[3].isdigit()):
            sys.exit("集合抽样记录损坏。")
        if part[3] == "-1":
            unknown_counts.append(db + "." + part[2])
        collections_seen += 1
        fields = part[4].split(" ") if len(part) > 4 and part[4] else []
        with_docs += bool(fields)
        family = part[1] + "." + re.sub(r"\d{2,}", "#", part[2])
        for field in fields:
            name, _, kind = field.rpartition(":")
            leaf = name.split(".")[-1].replace("[]", "")
            if leaf != "_id" and ID_LIKE.search(leaf):
                types[leaf][kind] += 1
                places[(leaf, kind)].add(family)
    print("抽样的集合 {} 个，其中有文档的 {} 个。每个集合只看了一条文档。".format(collections_seen, with_docs))
    if unread:
        print("没有读到的集合 {} 个：{}".format(len(unread), "、".join(unread)))
    if unknown_counts:
        print("取到了样本、但未能读取文档数的集合：" + "、".join(unknown_counts))
    for db, count in expected.items():
        reported = len(seen[db]) + skipped.get(db, 0)
        if count != reported:
            uncovered.append("{} 声明 {} 个集合，收到 {} 个结果或跳过标记".format(db, count, reported))
    if uncovered:
        print("覆盖不完整：" + "；".join(uncovered))
    partial = bool(unread or uncovered or unknown_counts)
    if not collections_seen and not partial:
        sys.exit("一个集合都没有抽到，不能下结论。")
    print("\n名字像编号的字段（按出现的集合数排序）：")
    for leaf, kinds in sorted(types.items(), key=lambda kv: -sum(kv[1].values()))[:40]:
        print("  {:<22} {}".format(leaf, "  ".join("{} {}".format(k, n) for k, n in kinds.most_common())))
    print("\n样本中整数类型、且不是操作系统进程号或用户号的：")
    for (leaf, kind), where in sorted(places.items(), key=lambda kv: -len(kv[1])):
        if kind in ("int", "long") and not OS_IDS.match(leaf):
            print("  {:<18} {:<5} {:>3} 个集合，例如 {}".format(leaf, kind, len(where), "、".join(sorted(where)[:3])))
    if partial:
        print("部分覆盖，以上结果仅来自已取得的样本。", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
