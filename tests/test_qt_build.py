"""qt_build.sh 的测试：一个临时 git 仓库和一个替身 go，替身记录收到的参数、环境和它看到的源码。"""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parent.parent

# 替身 go。脚本用干净的环境调用它，所以开关用它旁边的文件，不用环境变量。
GO = r"""#!/usr/bin/env bash
root="$(cd "$(dirname "$0")/.." && pwd)"
{
  echo "args: $*"
  echo "source: $(cat cmd/qt-king/main.go 2>/dev/null)"
  echo "env: GOOS=${GOOS:-} GOARCH=${GOARCH:-} CGO_ENABLED=${CGO_ENABLED:-} GOTOOLCHAIN=${GOTOOLCHAIN:-} GOFLAGS=[${GOFLAGS-unset}] GOAMD64=${GOAMD64:-} GOWORK=${GOWORK:-} LEAK=${QTK_LEAK:-none} GIT=$([ -e .git ] && echo yes || echo no)"
} >> "$root/go-calls"
case "$1" in
  test) if [ -f "$root/test-fails" ]; then echo "--- FAIL: TestX (0.00s)"; exit 1; fi; echo "ok  	qt-king/x	0.1s" ;;
  build)
    if [ -f "$root/build-fails" ]; then echo "compile error" >&2; exit 1; fi
    out=""; version=""
    while [ $# -gt 0 ]; do case "$1" in -o) out="$2"; shift 2 ;; -ldflags) version="${2##*main.version=}"; shift 2 ;; *) shift ;; esac; done
    if [ -f "$root/program-template" ]; then sed "s/@VERSION@/$version/g" "$root/program-template" > "$out"
    else printf 'program %s built from %s\n' "$version" "$(cat cmd/qt-king/main.go)" > "$out"; fi ;;
esac
"""


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def make_repo(root, with_go=True):
    """在 root 下建替身 go 和一个带一次提交的小仓库，返回仓库路径。"""
    (root / "bin").mkdir(exist_ok=True)
    if with_go:
        (root / "bin" / "go").write_text(GO)
        (root / "bin" / "go").chmod(0o755)
    repo = root / "repo"
    (repo / "scripts").mkdir(parents=True, exist_ok=True)
    (repo / "cmd" / "qt-king").mkdir(parents=True)
    shutil.copy(REPO / "scripts" / "qt_build.sh", repo / "scripts" / "qt_build.sh")
    (repo / "go.mod").write_text("module qt-king\n\ngo 1.24.5\n")
    (repo / "cmd" / "qt-king" / "main.go").write_text("v1")
    (repo / ".gitignore").write_text("dist/\n")
    git(repo, "init", "-q")
    commit(repo, "first")
    return repo


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *args],
                          check=True, stdout=subprocess.PIPE, text=True).stdout.strip()


def commit(repo, message):
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "--short=7", "HEAD")


class Build(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="qtb-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.repo = make_repo(self.root)
        self.first = git(self.repo, "rev-parse", "--short=7", "HEAD")
        self.out = self.repo / "dist" / "qt-king-linux-amd64"
        self.env = dict(os.environ, PATH=f"{self.root / 'bin'}:{os.environ['PATH']}")

    def build(self, *args, **env):
        return subprocess.run(["bash", str(self.repo / "scripts" / "qt_build.sh"), *args], env=dict(self.env, **env), stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60)

    def calls(self):
        path = self.root / "go-calls"
        return path.read_text().splitlines() if path.exists() else []

    def test_it_builds_the_commit_and_leaves_uncommitted_changes_out(self):
        (self.repo / "cmd" / "qt-king" / "main.go").write_text("v2 not committed")
        r = self.build()
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(self.out.read_text(), f"program {self.first} built from v1\n")
        self.assertEqual(self.out.stat().st_mode & 0o777, 0o755)
        self.assertIn("还没有提交，不会进这次编译", r.stdout)
        self.assertIn("cmd/qt-king/main.go", r.stdout)
        self.assertIn(f"版本 {self.first}", r.stdout)
        self.assertIn(f"SHA-256 {sha(self.out)}", r.stdout)
        self.assertEqual((self.repo / "cmd" / "qt-king" / "main.go").read_text(), "v2 not committed")
        self.assertEqual(list(Path("/tmp").glob("qtkb.*")), [])

    def test_a_clean_tree_gets_no_warning(self):
        r = self.build()
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("还没有提交", r.stdout)

    def test_the_flags_are_fixed_and_the_local_go_settings_are_not_inherited(self):
        r = self.build(GOFLAGS="-mod=mod", GOAMD64="v3", GOOS="darwin", GOWORK="/x/go.work", QTK_LEAK="leaked")
        self.assertEqual(r.returncode, 0, r.stdout)
        args, _, env = self.calls()
        for flag in ("build", "-trimpath", "-buildvcs=false", f"-X main.version={self.first}", "./cmd/qt-king"):
            self.assertIn(flag, args)
        self.assertEqual(env, "env: GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOTOOLCHAIN=go1.24.5 GOFLAGS=[] GOAMD64=v1 GOWORK=off LEAK=none GIT=no")

    def test_the_toolchain_line_of_go_mod_wins(self):
        (self.repo / "go.mod").write_text("module qt-king\n\ngo 1.24.5\n\ntoolchain go1.24.9\n")
        commit(self.repo, "toolchain")
        self.assertEqual(self.build().returncode, 0)
        self.assertIn("GOTOOLCHAIN=go1.24.9 ", self.calls()[2])

    def test_rev_builds_an_older_commit(self):
        (self.repo / "cmd" / "qt-king" / "main.go").write_text("v2")
        second = commit(self.repo, "second")
        r = self.build("--rev", self.first)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(self.out.read_text(), f"program {self.first} built from v1\n")
        self.assertEqual(self.build().returncode, 0)
        self.assertEqual(self.out.read_text(), f"program {second} built from v2\n")
        r = self.build("--rev", "no-such-commit")
        self.assertEqual(r.returncode, 1)
        self.assertIn("找不到提交 no-such-commit", r.stdout)

    def test_the_result_is_compared_with_the_release_manifest(self):
        self.assertIn("仓库里没有发布清单", self.build().stdout)
        manifest = self.repo / "RELEASE.sha256"
        manifest.write_text(f"# version {self.first}\n{sha(self.out)}  dist/qt-king-linux-amd64\n")
        self.assertIn(f"与发布清单 RELEASE.sha256 一致：这就是定版 {self.first}", self.build().stdout)
        manifest.write_text(f"# version {self.first}\n{'0' * 64}  dist/qt-king-linux-amd64\n")
        r = self.build()
        self.assertIn("但校验值不同", r.stdout)
        self.assertIn("部署定版时仍以清单为准", r.stdout)
        manifest.write_text(f"# version abc1234\n{'0' * 64}  dist/qt-king-linux-amd64\n")
        r = self.build()
        self.assertEqual(r.returncode, 0)
        self.assertIn("这不是发布清单里的定版（清单里是 abc1234）", r.stdout)
        self.assertIn("--unreleased", r.stdout)

    def test_a_failed_build_keeps_the_previous_binary(self):
        self.out.parent.mkdir()
        self.out.write_text("previous")
        (self.root / "build-fails").touch()
        r = self.build()
        self.assertEqual(r.returncode, 1)
        self.assertIn("编译没有成功", r.stdout)
        self.assertEqual(self.out.read_text(), "previous")
        self.assertEqual([p.name for p in self.out.parent.iterdir()], ["qt-king-linux-amd64"])

    def test_tests_run_first_and_a_failure_stops_the_build(self):
        r = self.build("--test")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("1 个包的测试通过", r.stdout)
        self.assertEqual([c for c in self.calls() if c.startswith("args:")], ["args: test ./...", self.calls()[3]])
        self.assertIn("GOOS= GOARCH= ", self.calls()[2])   # 测试在本机跑，不交叉编译
        self.out.unlink()
        (self.root / "test-fails").touch()
        r = self.build("--test")
        self.assertEqual(r.returncode, 1)
        self.assertIn("--- FAIL: TestX", r.stdout)
        self.assertIn("单元测试没有通过，没有编译", r.stdout)
        self.assertFalse(self.out.exists())

    def test_arm64_goes_to_its_own_file(self):
        r = self.build("--arch", "arm64")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertTrue((self.repo / "dist" / "qt-king-linux-arm64").exists())
        self.assertFalse(self.out.exists())
        self.assertIn("GOARCH=arm64 ", self.calls()[2])
        self.assertIn("只记 amd64 的程序", r.stdout)

    def test_out_and_usage_errors(self):
        target = self.root / "elsewhere" / "king"
        self.assertEqual(self.build("--out", str(target)).returncode, 0)
        self.assertTrue(target.exists())
        for args in (["--arch", "mips"], ["--rev"], ["--nope"]):
            self.assertEqual(self.build(*args).returncode, 2, args)

    def test_without_go_it_says_so(self):
        (self.root / "bin" / "go").unlink()
        path = ":".join(p for p in self.env["PATH"].split(":") if not (Path(p) / "go").exists())
        r = self.build(PATH=path)
        self.assertEqual(r.returncode, 1)
        self.assertIn("这台电脑上没有 go", r.stdout)


if __name__ == "__main__":
    unittest.main()
