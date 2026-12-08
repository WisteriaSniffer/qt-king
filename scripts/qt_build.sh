#!/usr/bin/env bash
# 从一个提交编译 qt-king，放到 dist/ 下，并说明它是不是发布清单里的定版。在自己的电脑上执行，需要 git 和 go。
#
#   qt_build.sh                 编译当前提交
#   qt_build.sh --rev 提交      编译指定的提交，例如定版的提交号
#   qt_build.sh --test          编译之前先跑一遍 go test ./...
#
# 选项：
#   --rev 提交     要编译的提交，默认 HEAD
#   --arch 架构    amd64（默认）或 arm64。管理机 uname -m 是 x86_64 用 amd64，是 aarch64 用 arm64
#   --out 文件     输出文件，默认 dist/qt-king-linux-<架构>
#   --test         先跑单元测试，不通过就不编译
#
# 只从提交编译：把这个提交的源码导出到临时目录再编译。工作区里还没有提交的改动不会进去，
# 程序的版本号就是提交号，不会出现“不知道是哪份代码”的程序。
# 编译参数固定，Go 的版本取自这个提交的 go.mod，不读本机的 Go 环境变量。所以同一个提交在哪台电脑上
# 编出来的文件都逐字节相同：校验值可以直接和 RELEASE.sha256 对照，定版也可以随时重新编出来。
# 退出码：0 编译完成；1 失败；2 用法错误。
set -u

here="$(cd "$(dirname "$0")" 2>/dev/null && pwd)"
repo="$(cd "$here/.." 2>/dev/null && pwd)"
rev="HEAD"; arch="amd64"; out=""; run_tests=0

usage() { sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; }
while [ $# -gt 0 ]; do
  case "$1" in
    --rev|--arch|--out)
      [ $# -ge 2 ] || { echo "$1 后面要跟一个值" >&2; exit 2; }
      case "$1" in --rev) rev="$2" ;; --arch) arch="$2" ;; --out) out="$2" ;; esac
      shift 2 ;;
    --test) run_tests=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "不认识的参数：$1。用 --help 看用法" >&2; exit 2 ;;
  esac
done
case "$arch" in amd64|arm64) ;; *) echo "--arch 只能是 amd64 或 arm64" >&2; exit 2 ;; esac
[ -n "$out" ] || out="$repo/dist/qt-king-linux-$arch"
case "$out" in /*) ;; *) out="$PWD/$out" ;; esac

say() { printf '%s %s\n' "$(date '+%F %T')" "$*"; }
die() { printf '错误： %s\n' "$*" >&2; exit 1; }
sha256_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -c1-64; else shasum -a 256 "$1" | cut -c1-64; fi; }

command -v git >/dev/null 2>&1 || die "这台电脑上没有 git"
go="$(command -v go 2>/dev/null)" || die "这台电脑上没有 go。装上 Go 之后再执行（版本不用自己对，脚本按 go.mod 里写的取）"
git -C "$repo" rev-parse --git-dir >/dev/null 2>&1 || die "${repo} 不是 git 仓库。程序只从提交编译"
commit="$(git -C "$repo" rev-parse --verify --quiet "$rev^{commit}")" || die "找不到提交 ${rev}"
version="$(git -C "$repo" rev-parse --short=7 "$commit")"

# 没有提交的源码改动不会进这次编译，说清楚，免得以为改动已经带上了。
if [ "$commit" = "$(git -C "$repo" rev-parse HEAD)" ]; then
  pending="$(git -C "$repo" status --porcelain --untracked-files=all -- cmd internal go.mod go.sum 2>/dev/null)"
  if [ -n "$pending" ]; then
    say "注意：下面这些源码改动还没有提交，不会进这次编译。要带上就先提交："
    printf '%s\n' "$pending" | head -n 10 | sed 's/^/    /'
  fi
fi

tmp="$(mktemp -d /tmp/qtkb.XXXXXX)" || die "建不了临时目录"
trap 'rm -rf "$tmp"' EXIT
trap 'exit 130' INT TERM
mkdir "$tmp/src" || die "建不了临时目录"
git -C "$repo" archive --format=tar "$commit" | tar -x -C "$tmp/src" || die "导出提交 ${version} 的源码没有成功"
[ -f "$tmp/src/go.mod" ] && [ -d "$tmp/src/cmd/qt-king" ] || die "提交 ${version} 里没有 qt-king 的源码"

# Go 的版本以这个提交的 go.mod 为准：本机正好是它就直接用，不是的话 go 命令会自己取这个版本。
toolchain="$(awk '$1 == "toolchain" {print $2; exit}' "$tmp/src/go.mod")"
[ -n "$toolchain" ] || toolchain="go$(awk '$1 == "go" {print $2; exit}' "$tmp/src/go.mod")"
case "$toolchain" in go[0-9]*) ;; *) die "从 go.mod 里读不出 Go 的版本" ;; esac

# 只把找得到依赖所必需的变量带进去，其余的（GOFLAGS、GOAMD64、GOEXPERIMENT 等）一律不继承，
# 免得同一个提交在不同电脑上编出不同的文件。
envs=()
for k in PATH HOME TMPDIR GOPATH GOMODCACHE GOCACHE GOPROXY GOSUMDB GONOSUMDB GONOSUMCHECK GOPRIVATE GONOPROXY GOINSECURE \
         http_proxy https_proxy no_proxy HTTP_PROXY HTTPS_PROXY NO_PROXY; do
  if printenv "$k" >/dev/null 2>&1; then envs+=("$k=$(printenv "$k")"); fi
done
run_go() {
  ( cd "$tmp/src" && env -i "${envs[@]}" GOTOOLCHAIN="$toolchain" GOFLAGS= GOWORK=off CGO_ENABLED=0 \
      GOOS=linux GOARCH="$arch" GOAMD64=v1 GOARM64=v8.0 "$go" "$@" )
}

if [ $run_tests = 1 ]; then
  say "跑单元测试（提交 ${version}）"
  # 测试在本机运行，不交叉编译。
  ( cd "$tmp/src" && env -i "${envs[@]}" GOTOOLCHAIN="$toolchain" GOFLAGS= GOWORK=off "$go" test ./... ) > "$tmp/test.out" 2>&1 \
    || { grep -v '^ok\|no test files' "$tmp/test.out" | tail -n 40; die "单元测试没有通过，没有编译"; }
  echo "  $(grep -c '^ok' "$tmp/test.out") 个包的测试通过"
fi

say "编译提交 ${version}，目标 linux/${arch}，Go ${toolchain#go}"
run_go build -trimpath -buildvcs=false -ldflags "-s -w -X main.version=$version" -o "$tmp/qt-king" ./cmd/qt-king \
  || die "编译没有成功"
[ -s "$tmp/qt-king" ] || die "编译没有生成文件"

mkdir -p "$(dirname "$out")" || die "建不了目录 $(dirname "$out")"
chmod 755 "$tmp/qt-king"
cp "$tmp/qt-king" "$out.new.$$" && mv -f "$out.new.$$" "$out" || { rm -f "$out.new.$$"; die "写不了 ${out}"; }
sum="$(sha256_of "$out")"
say "已生成 ${out}"
echo "  版本 ${version}，$(( $(wc -c < "$out") / 1024 )) KiB，SHA-256 ${sum}"

# 和发布清单对照。清单里记的是 linux/amd64 的那一份。
manifest="$repo/RELEASE.sha256"
if [ "$arch" != amd64 ]; then
  echo "  发布清单 RELEASE.sha256 只记 amd64 的程序，这一份是 ${arch}，没有可对照的校验值"
elif [ ! -f "$manifest" ]; then
  echo "  仓库里没有发布清单 RELEASE.sha256，无从对照"
else
  frozen="$(sed -n 's/^# version //p' "$manifest" | head -n 1)"
  want="$(awk '$2 == "dist/qt-king-linux-amd64" {print $1}' "$manifest")"
  if [ "$want" = "$sum" ]; then
    echo "  与发布清单 RELEASE.sha256 一致：这就是定版 ${frozen}"
  elif [ "$frozen" = "$version" ]; then
    echo "  注意：发布清单里的定版也是提交 ${frozen}，但校验值不同（清单里是 ${want}）。"
    echo "  清单里那一份不是用本脚本编出来的，或者清单在别的 Go 版本下生成。部署定版时仍以清单为准，那一份可以从正在运行它的管理机取回。"
  else
    echo "  这不是发布清单里的定版（清单里是 ${frozen:-未注明}）。只能往测试环境部署：qt_deploy.sh 加 --unreleased。"
    echo "  要把它定为新定版：先在测试环境用它完整往返一次，再把上面的校验值和版本写进 RELEASE.sha256。"
  fi
fi
