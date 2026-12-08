#!/usr/bin/env bash
# 只读。在管理机上运行，用来回答“OceanBase 里的整数编号有没有被 Mongo 保存”。
#
# 做法：用青藤应用自己的 Mongo 账号登录，列出每个库的集合，每个集合取一条文档，
#       只输出字段名和类型，不输出任何字段的值。形如数据的键名（IP、主机名等）记为 <key>。
# 口令：从共享 Secret 读到的是产品密文。它在部署容器里用产品自带的函数解密，
#       直接经标准输入交给同一个容器里的 mongo 客户端。明文不离开那个容器，也不出现在命令行上。
# 负载：每个集合一次 count 和一次 findOne，读取优先走从节点。
#
# 用法：scripts/mongo_fields.sh > fields.tsv
#       python3 scripts/mongo_fields_summary.py fields.tsv
# 可调：NS（默认 qtsa）、MONGO_HOST（默认 mongos-0.mongos-hs:27017）、MONGO_USER（默认 qingteng）、
#       SECRET_KEY（默认 mongo_passwd）。主机和账号见共享配置 java.json 的 mongodb 一节。
# 输出：DB <库> <集合数>；COL <库> <集合> <文档数> <字段:类型 ...>；ERR <库> <集合> 表示这个集合没读到；
#       MORE <库> <数量> <集合名...> 表示超过抽样上限。DONE 表示采集结束。
# 退出码：0 业务集合全部抽到；2 部分覆盖，保留样本；1 登录、客户端或完整性检查失败或无业务集合。
# 每个集合只抽一条文档，所以结论只能是“样本中没有发现”，不是“一定没有”。
set -euo pipefail
ns=${NS:-qtsa}
host=${MONGO_HOST:-mongos-0.mongos-hs:27017}
user=${MONGO_USER:-qingteng}
key=${SECRET_KEY:-mongo_passwd}
k() { kubectl --namespace "$ns" --request-timeout=30s "$@"; }

js=$(cat <<'JS'
var conn = new Mongo(HOST);
var adm = conn.getDB("admin");
if (!adm.auth(USER, PWD)) { print("AUTH_FAILED"); quit(1); }
conn.setReadPref("secondaryPreferred");
var okKey = /^[A-Za-z_$][A-Za-z0-9_$]{0,40}$/;
function ty(v) {
  if (v === null) return "null";
  if (v === undefined) return "undef";
  if (v instanceof NumberLong) return "long";
  if (typeof NumberInt !== "undefined" && v instanceof NumberInt) return "int";
  if (typeof NumberDecimal !== "undefined" && v instanceof NumberDecimal) return "decimal";
  if (v instanceof ObjectId) return "oid";
  if (v instanceof Date) return "date";
  if (typeof BinData !== "undefined" && v instanceof BinData) return "bin";
  if (Array.isArray(v)) return "array";
  var t = typeof v;
  if (t === "number") return (Math.floor(v) === v) ? "int" : "double";
  return t;
}
function walk(obj, prefix, depth, out) {
  for (var k in obj) {
    if (out.length >= 70) return;
    var v = obj[k], t = ty(v), name = okKey.test(k) ? k : "<key>";
    out.push(prefix + name + ":" + t);
    if (name === "<key>") continue;
    if (t === "object" && depth < 2) walk(v, prefix + name + ".", depth + 1, out);
    if (t === "array" && v.length && depth < 2) {
      var e = ty(v[0]);
      if (e === "object") walk(v[0], prefix + name + "[].", depth + 1, out); else out.push(prefix + name + "[]:" + e);
    }
  }
}
var skip = {admin: 1, config: 1, local: 1};
conn.getDBNames().forEach(function (dbn) {
  if (skip[dbn]) return;
  var d = conn.getDB(dbn), names = d.getCollectionNames().filter(function(cn) { return cn.indexOf("system.") !== 0; });
  print(["DB", dbn, names.length].join("\t"));
  names.slice(0, 400).forEach(function (cn) {
    var c = d.getCollection(cn), n = -1, doc = null, out = [];
    try { n = c.count(); } catch (e1) { n = -1; }
    try { doc = c.findOne(); } catch (e2) { print(["ERR", dbn, cn].join("\t")); return; }
    if (doc) walk(doc, "", 0, out);
    print(["COL", dbn, cn, n, out.join(" ")].join("\t"));
  });
  if (names.length > 400) print(["MORE", dbn, names.length - 400].concat(names.slice(400)).join("\t"));
});
print("DONE");
JS
)

program=$(cat <<'PY'
import base64, collections, contextlib, json, os, subprocess, sys
cipher, config, js_b64, host, user = [x.strip() for x in sys.stdin.read().split("\n")[:5]]
decode = lambda v: base64.b64decode(v, validate=True).decode("utf-8")
try:
    sys.path.insert(0, "/data/filter_plugins")
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
        from titan_utils import decrypt_string
        pwd = decrypt_string(decode(cipher), decode(config))
    pwd = pwd.decode("utf-8") if isinstance(pwd, bytes) else pwd
    if not pwd:
        raise ValueError()
except Exception:
    sys.exit("DECRYPT_FAILED")
# mongo 从标准输入逐行读脚本，所以把脚本压成一行。脚本里不能有 // 注释。
js = " ".join(l.strip() for l in decode(js_b64).split("\n") if l.strip())
script = "var HOST=%s, USER=%s, PWD=%s; %s\n" % (json.dumps(host), json.dumps(user), json.dumps(pwd), js)
try:
    p = subprocess.run(["mongo", "--nodb", "--quiet", "--norc"], input=script.encode("utf-8"),
                       stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=150)
except Exception:
    sys.exit("MONGO_FAILED")
lines = [l for l in p.stdout.decode("utf-8", "replace").splitlines() if l.strip()]
if "AUTH_FAILED" in lines:
    print("AUTH_FAILED")
    sys.exit("AUTH_FAILED")
if p.returncode != 0 or not lines or lines[-1] != "DONE":
    print("MONGO_INCOMPLETE")
    sys.exit("MONGO_INCOMPLETE")
# 只转发采集协议的记录，客户端的回显和诊断留在容器内。
expected, seen, skipped = {}, collections.defaultdict(set), {}
partial, sampled = False, False
for line in lines:
    r = line.split("\t")
    tag = r[0]
    if tag not in ("DB", "COL", "ERR", "MORE"):
        continue
    if len(r) < 3 or not r[1] or not r[2]:
        sys.exit("MONGO_INVALID_RECORD")
    db = r[1]
    if tag == "DB":
        if db in expected or not r[2].isdigit():
            sys.exit("MONGO_INVALID_RECORD")
        expected[db] = int(r[2])
    elif db not in expected:
        sys.exit("MONGO_INVALID_RECORD")
    elif tag == "MORE":
        if db in skipped or not r[2].isdigit() or int(r[2]) <= 0:
            sys.exit("MONGO_INVALID_RECORD")
        skipped[db] = int(r[2])
        partial = True
    else:
        if r[2] in seen[db] or (tag == "COL" and (len(r) != 5 or (r[3] != "-1" and not r[3].isdigit()))):
            sys.exit("MONGO_INVALID_RECORD")
        seen[db].add(r[2])
        if tag == "COL":
            sampled = True
        if tag == "ERR" or r[3] == "-1":
            partial = True
    print(line.replace(pwd, "***"))
print("DONE")
if partial or any(len(seen[db]) + skipped.get(db, 0) != n for db, n in expected.items()):
    sys.exit(2)
if not sampled:
    sys.exit("NO_COLLECTIONS")
PY
)

cipher=$(k get secret/titan-all-secrets -o "jsonpath={.data.$key}" </dev/null)
config=$(k get secret/titan-all-secrets -o 'jsonpath={.data.pbeconfig}' </dev/null)
if [ -z "$cipher" ] || [ -z "$config" ]; then
  echo "共享 Secret 里没有 $key 或 pbeconfig。" >&2
  exit 1
fi
printf '%s\n%s\n%s\n%s\n%s\n' "$cipher" "$config" "$(printf '%s' "$js" | base64 | tr -d '\n')" "$host" "$user" |
  k exec -i titan-deploy-0 -c titan-deploy -- timeout 170 python3 -B -c "$program"
