# qt-king

> [!CAUTION]
> **适用版本：本项目仅支持青藤 3.x 版本，其他版本切勿直接使用！**
>
> **免责声明 / 重要提示：本项目为非青藤官方维护与修改的第三方迁移切换工具，并非青藤官方提供或认可的变更方案。**
> 数据库同步、配置改写、组件停启与数据源切换均属于高风险变更操作，**在任何生产或准生产环境使用前，请务必充分评审源码、在隔离测试环境完整演练并做好全量备份，谨慎评估风险与操作后果，相关风险与责任由使用者自行承担。**

面向青藤安可信改造场景的 OceanBase 数据库迁移与切换工具集（Go 主程序 + 运维/部署脚本 + SQL 核对脚本），用于在 OceanBase 社区版（CE）与企业版（EE）之间实现持续同步、在线一致性备份、平滑切换、企业版期间反向同步以及无损回切。

> **安全说明**：仓库内不包含任何真实环境地址、集群名、账号口令或私钥。所有文档与测试用例均使用 RFC 5737 示例网段（`192.0.2.0/24`、`198.51.100.0/24`、`203.0.113.0/24`）和占位口令。

---

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `cmd/qt-king/` | 主程序入口（`init`、`check`、`inventory`、`tenant`、`sync`、`backup`、`switch`、`service`、`tidy` 等子命令） |
| `internal/` | 核心实现：配置解析、数据库连接、分块同步与反向同步、在线备份/校验/恢复、K8s 切换编排、环境清单、systemd 服务与目录清理 |
| `scripts/qt_build.sh` | 可复现编译脚本（仅编译已提交代码，可选先跑单元测试） |
| `scripts/qt_deploy.sh` | 一键部署脚本（编译/上传、校验、安装服务与部署后检查） |
| `scripts/qt_check.sh` | 运行环境、权限、连通性、登录态、同步状态与切换前条件综合检查 |
| `scripts/qt_switch.sh` | 切换/回切交互式封装脚本 |
| `scripts/ee_access.sh` | 管理机及全部业务节点出口到企业版数据库的连通性探测 |
| `scripts/qt_guard.py` | 凭据隔离与运行保护辅助脚本 |
| `scripts/db_cipher.sh` / `scripts/qtcred.py` | 数据库密文与私有 `.cnf` 凭据生成辅助脚本 |
| `sql/` | 只读核对 SQL（库表概况、结构对账、租户连接分布、目标核对、字符集与大对象尺寸等） |
| `examples/` | 环境变量配置示例 |
| `tests/` | Python 自动化测试套件（与 Go 单元测试配套） |
| `RELEASE.sha256` | 定版二进制与运行时脚本的 SHA-256 校验清单 |

---

## 编译与部署

### 1. 本地编译与一键部署

```bash
# 仅编译（先运行单元测试），不部署
scripts/qt_build.sh --test

# 编译当前提交并部署到测试环境管理机
scripts/qt_deploy.sh --host 192.0.2.10 --build --unreleased

# 使用定版产物部署到生产环境（严格校验 RELEASE.sha256）
scripts/qt_deploy.sh --host 192.0.2.10
```

编译与发布规则：

- **只编译已提交的代码**：未提交的工作区改动不会被编进产物，程序版本号即对应 Git 提交号。
- **构建结果可复现**：同一提交重复编译产生的二进制 SHA-256 校验值完全一致。
- **定版与测试版隔离**：现场编译的产物属于未定版，往测试环境部署需显式加 `--unreleased`；生产部署默认仅接受与 `RELEASE.sha256` 校验一致的定版产物。
- **失败即止**：单元测试或编译失败时不会连接远端服务器。
- **口令传递安全**：部署脚本禁止在命令行直接传 `--password`，支持 SSH 密钥登录、交互式输入、`--password-file` 或环境变量 `QT_DEPLOY_PASSWORD`。

---

## 部署拓扑与网络要求

### 为什么只装在单台管理节点（如 `master1`）

**每个环境只能安装一台**（通常为具备集群管理权限的 `master1`），切勿在同一环境部署第二份：

1. 该节点位于集群内，可直接访问社区版（CE）集群内 Service 地址（如 `198.51.100.15:2881`）。
2. 该节点具备管理员权限的 `kubectl`，切换阶段需要由它备份/修改配置并按序停启业务组件。
3. 同步状态、锁文件、快照与备份均保存在本机运行目录（默认 `/data/king`）；若同一环境运行两份同步服务，会产生并发写入冲突。

### 哪些节点需要开通到企业版的网络

并非集群中所有 Master 和 Worker 节点都需要访问企业版，仅需放通以下源地址到企业版 SQL 入口（如 `203.0.113.44:2883`）：

- **管理机**（运行 `qt-king` 的控制节点，用于同步与切换探测）
- **所有可能调度到连库业务 Pod 的工作节点**（如业务节点、事件处理节点等）
- 其他 Master 节点、纯数据库/存储节点**无需开通**。

可使用以下脚本逐一检查管理机及全部业务出口的连通性（脚本会完整列出所有出口节点结果）：

```bash
# 在管理机上检查全部出口到企业版的连通性
scripts/ee_access.sh <企业版入口IP> <端口> <命名空间>

# 或运行完整环境巡检
scripts/qt_check.sh
```

---

## 运行目录结构（自动创建）

默认运行目录为 `/data/king`（权限 `0700`，可通过 `--home` 或 `QT_KING_HOME` 指定）。所有子目录和文件均由部署脚本或程序自动创建，无需手工建立：

| 条目 | 创建时机 / 维护者 |
| --- | --- |
| `qt-king`、`scripts/` | 部署脚本上传 |
| `state/`、`snapshots/`、`logs/`、`.env` 模板 | 程序初始化（`qt-king init`，部署脚本自动调用） |
| `backups/` | 首次备份或切换前备份时创建 |
| `inventory/`、`diagnostics/` | 生成环境清单或升级替换程序时创建 |
| `rehearsals/`、`reverse/` | 执行同步演练或企业版期间反向同步时创建 |

---

## `.env` 配置说明

首次初始化会自动生成权限为 `0600` 的 `.env` 模板，地址和口令需人工填写；**后续重复部署不会覆盖已有的 `.env`**。

| 用途 | 必填项 |
| --- | --- |
| **同步必填**（未填时同步服务不会启动） | `CE_HOST`、`CE_TENANT`、`CE_PASSWORD`、`CE_VERSION`、`EE_HOST`、`EE_TENANT`、`EE_CLUSTER`、`EE_PASSWORD`、`EE_VERSION`、`SCHEMAS` |
| **切换必填**（切换前补齐即可） | `APP_HOST`、`APP_PORT`、`APP_LOGIN`、`APP_PASSWORD`、`PROBE_CONTAINERS` |
| **其余配置** | 端口、账号短名、同步间隔、反向同步（默认开启，`REVERSE_SYNC=off` 可关闭）、目录自动整理等均有默认值，通常无需修改 |

> **安全提示**：请勿将包含真实口令的 `.env` 内容提交到仓库、粘贴到聊天记录或写入公开文档；日常排查仅需核对键名与状态输出即可。

---

## 切换与回切流程（`qt_switch.sh`）

日常切换推荐使用封装脚本 `scripts/qt_switch.sh`（按固定顺序调用 `qt-king`，并将完整日志写入 `logs/`）：

```bash
# 查看当前数据源指向、切换阶段、反向同步与基线核对状态
bash scripts/qt_switch.sh status

# 1. 切到企业版前的准备与预览（不停服：出口探测、配置快照、CE 在线归档、登录探测、核对耗时预算）
bash scripts/qt_switch.sh to-ee

# 2. 执行切到企业版（停服约 10 分钟，后台运行；需先完成上一步预览）
bash scripts/qt_switch.sh to-ee --execute

# 终端断开或按 Ctrl-C 后，重新跟踪仍在后台运行的切换日志
bash scripts/qt_switch.sh follow

# 3. 切回社区版（预览 / 执行）
bash scripts/qt_switch.sh to-ce
bash scripts/qt_switch.sh to-ce --execute
```

### `qt_switch.sh` 常用选项

| 选项 | 说明 |
| --- | --- |
| `--home <目录>` | 指定运行目录（脚本在运行目录或其 `scripts/` 下时可省略，默认 `/data/king`） |
| `--yes` | 执行前跳过交互式 `yes` 确认 |
| `--quick` | `to-ee` 准备阶段跳过会全表扫描的检查项 |
| `--readers <1-16>` | `to-ee` 备份 CE 时单张大表的并发读取连接数（默认 `8`；管理机负载高时调小，数据量大担心超过 `undo_retention` 时调大） |
| `--accept-loss` | 仅用于 `to-ce`：CE 尚未追上企业版时仍强制切回，丢弃未写回 CE 的改动 |

### 切换执行阶段与特性

1. **全流程自动编排**：出口连通性校验（涵盖主机网络与 Pod 网络）→ 业务账号/租户登录验证 → 在线核对耗时预算 → 按依赖顺序停止业务组件 → 停服后逐块精确核对并修正企业版 → 对齐自增序列 → 更新配置与 Secret 并等待发布钩子校验 → 按序恢复业务组件并等待全部就绪 → 校验备份组件登录态。
2. **后台防中断与断点续跑**：带 `--execute` 的切换在后台运行，SSH 断开或 `Ctrl-C` 不会中断流程；若中途异常退出，排查原因后原样重跑同一命令即可从断点继续。
3. **自动反向同步**：默认开启反向同步（`REVERSE_SYNC=on`）。业务切到企业版运行期间，常驻服务会自动将企业版改动写回 CE，确保随时可无损切回。
4. **凭据隔离与备份验收**：
   - 若 CE 与企业版口令不同，建议在切出前执行 `qt-king switch isolate-client --execute`，避免企业版期间 `obclient` 重建后无法登录 CE。
   - 切换完成且首轮定时备份结束后，可运行 `qt-king switch backup-status` 验收备份任务。

---

## 常用底层子命令（`qt-king`）

所有会改动数据库或集群状态的命令默认均为只读预览，需显式传入 `--execute` 才会执行：

```bash
# 查看子命令说明
qt-king --help

# 只读环境检查与地址清单
qt-king check
qt-king inventory

# 租户变量对比与对齐
qt-king tenant diff
qt-king tenant align --execute

# 同步计划、状态查看与常驻服务管理
qt-king sync plan
qt-king sync status
qt-king service status

# 在线备份与离线校验
qt-king backup plan
qt-king backup verify --archive /data/king/backups/<archive-file>

# 切换准备、探测与执行（或通过 scripts/qt_switch.sh 引导执行）
qt-king switch snapshot
qt-king switch plan
qt-king switch probe
```

---

## 本地测试

在仓库根目录直接运行 Go 单元测试和 Python 测试套件：

```bash
# 运行全部 Go 单元测试
go test ./...

# 运行全部 Python 测试（不生成 __pycache__）
python3 -B -m unittest discover -s tests
```
