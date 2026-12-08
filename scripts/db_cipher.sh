#!/usr/bin/env bash
# 由青藤发布管理员生成单个新密码的产品密文。在受信管理机上使用。
# 用法：scripts/db_cipher.sh --snapshot "$BK" "$BK/target-mysql.b64"
# 旧的一参数调用仍可使用；此时固定启动时的 kubectl 上下文。
set +x
set -euo pipefail
umask 077
export LC_ALL=C

if [ "$#" -eq 3 ] && [ "$1" = "--snapshot" ]; then
  snapshot=$2
  output=$3
  identity=$(python3 -B - "$snapshot" <<'PY'
import json, os, sys
with open(os.path.join(sys.argv[1], "snapshot.json"), encoding="utf-8") as f:
    data = json.load(f)
if data.get("format") != 1 or data.get("namespace") != "qtsa" or not data.get("dbAuth"):
    sys.exit("请使用本次 backup --with-db-auth 生成的 qtsa 快照。")
parts = [data.get("context"), data.get("namespaceUID")]
if not all(isinstance(v, str) and v and not any(c in v for c in "\t\r\n") for v in parts):
    sys.exit("快照缺少有效的集群上下文或命名空间 UID。")
print("\t".join(parts))
PY
)
  IFS=$'\t' read -r context expected_uid <<< "$identity"
  namespace=qtsa
elif [ "$#" -eq 1 ]; then
  output=$1
  namespace=${NS:-qtsa}
  context=$(kubectl config current-context)
  expected_uid=""
else
  echo "用法：$0 [--snapshot 备份目录] 新的密文文件路径" >&2
  exit 64
fi
if [ -e "$output" ] || [ -L "$output" ]; then
  echo "密文输出路径已被使用。" >&2
  exit 1
fi
if [ -z "$context" ]; then
  echo "缺少 kubectl 上下文。" >&2
  exit 1
fi
k() { kubectl --context "$context" --namespace "$namespace" --request-timeout=30s "$@"; }
if [ -n "$expected_uid" ]; then
  actual_uid=$(k get "namespace/$namespace" -o 'jsonpath={.metadata.uid}')
  if [ "$expected_uid" != "$actual_uid" ]; then
    echo "命名空间 UID 与快照不符，已取消密文生成。" >&2
    exit 1
  fi
fi
echo "使用集群上下文 ${context}，命名空间 ${namespace}。" >&2
# 按原字节校验，再交给 shell。read 会忽略 NUL，默认 IFS 也会裁掉首尾空白。
new_password=$(python3 -B -c '
import getpass, re, sys
if sys.stdin.isatty():
    first = getpass.getpass("输入企业版的新应用密码：").encode("utf-8")
    second = getpass.getpass("重复新密码：").encode("utf-8")
else:
    lines = sys.stdin.buffer.read().split(b"\n")
    if len(lines) != 3 or lines[-1]:
        sys.exit("请通过标准输入提供两行完整的口令。")
    first, second = lines[:2]
if first != second:
    sys.exit("两次输入不一致。")
if not re.fullmatch(rb"[A-Za-z0-9!@#_.-]{8,64}", first):
    sys.exit("口令须为 8–64 位，只含字母、数字和 ! @ # _ . - 。请使用青藤备份程序支持的应用口令。")
sys.stdout.buffer.write(first)
')

# 产品加密材料从受限单键流入指定上下文中的部署容器。只回解校验本次新密文。
program='
import base64, contextlib, os, sys
password = sys.stdin.readline().rstrip("\n")
try:
    config = base64.b64decode(sys.stdin.read().strip(), validate=True).decode("utf-8")
    if not config:
        raise ValueError()
    sys.path.insert(0, "/data/filter_plugins")
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
        from titan_utils import encrypt_string, decrypt_string
        def text(value):
            return value.decode("utf-8") if isinstance(value, bytes) else value
        cipher = text(encrypt_string(password, config))
        if not cipher or cipher == password or text(decrypt_string(cipher, config)) != password:
            raise ValueError()
    print(base64.b64encode(cipher.encode("utf-8")).decode("ascii"))
except Exception:
    sys.exit("产品密文生成或新密码回解校验失败，请核对部署版本及加密配置。")
'
encoded=$(
  { printf '%s\n' "$new_password"; k get secret/titan-all-secrets -o 'jsonpath={.data.pbeconfig}'; } |
    k exec -i titan-deploy-0 -c titan-deploy -- python3 -B -c "$program"
)
unset new_password

printf '%s' "$encoded" | python3 -B -c '
import base64, binascii, os, sys
value = sys.stdin.buffer.read()
try:
    raw = base64.b64decode(value, validate=True)
    if not raw or base64.b64encode(raw) != value:
        raise ValueError()
except (ValueError, binascii.Error):
    sys.exit("部署容器未返回预期的密文格式。")
with open(sys.argv[1], "xb") as f:
    try:
        f.write(value + b"\n")
        f.flush()
        os.fsync(f.fileno())
    except BaseException:
        os.unlink(sys.argv[1])
        raise
' "$output"
echo "已写入新密文文件 ${output}。目标身份和实际连接请用企业版账户核对。"
