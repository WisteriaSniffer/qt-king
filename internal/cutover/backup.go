package cutover

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"
	"time"
)

//go:embed probes/backup.py
var backupProbe string

type schedulerState struct {
	Started, FileTime, Now, Archive float64
	Backup, Clean                   bool
	Schema, ArchiveName             string
	Problem                         string `json:",omitempty"` // 探针认不出或对不上的那一项
}

// 备份探针报出的各项，对应给操作人看的说法。探针解析的是产品脚本的写法，换一个产品版本可能认不出。
var backupProblems = map[string]string{
	"credential": "共享文件里的数据库密文或加密配置与已发布的凭据不一致",
	"scheduler":  "容器里找不到唯一的 schedule.py 调度进程",
	"image":      "容器不是工具认识的 Kubernetes 备份镜像（没有 mysqldump-ob，或调度进程不在集群环境里启动）",
	"cleanup":    "认不出定时清理程序的写法，无法确定它清理的是哪个库。这个产品版本的备份脚本与工具认识的不同，需要先适配工具",
	"archive":    "调度进程的归档目录不存在",
}

var archiveFile = regexp.MustCompile(`mysql-backup-[0-9]{14}\.tar\.gz`)
var summaryLine = regexp.MustCompile(`(?i)(?:^|[^[:alnum:]_])mysql\s*[:：]\s*(成功|失败)`)
var hostOption = regexp.MustCompile(`(?:^|\s)(?:-h\s*|--host(?:=|\s+))['"]?([A-Za-z0-9.:\[\]_-]+)`)
var portOption = regexp.MustCompile(`(?:^|\s)(?:-P\s*|--port(?:=|\s+))['"]?([0-9]+)`)
var userOption = regexp.MustCompile(`(?:^|\s)(?:-u\s*|--user(?:=|\s+))['"]?([A-Za-z0-9.@_#-]+)`)

type lastJob struct {
	at                        time.Time
	ok, routeSeen, wrongRoute bool
	archive                   string
}

// Product command lines may include a password. Examine only host, port and account,
// and never return a line of the product log to a caller.
func scheduledJob(raw string, r appRoute, started float64) lastJob {
	var result lastJob
	var routeSeen, wrong bool
	var archive string
	for _, line := range strings.Split(raw, "\n") {
		ts, body, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil || at.Unix() < int64(started) {
			continue
		}
		if strings.Contains(body, "开始MySQL备份") {
			routeSeen, wrong, archive = false, false, ""
			result = lastJob{}
		}
		if strings.Contains(body, "mysqldump-ob ") || strings.Contains(body, "mysqldump ") {
			h, p, u := hostOption.FindStringSubmatch(body), portOption.FindStringSubmatch(body), userOption.FindStringSubmatch(body)
			if len(h) == 2 && len(p) == 2 && len(u) == 2 {
				if strings.EqualFold(strings.Trim(h[1], "[]"), r.host) && p[1] == r.port && u[1] == r.login {
					routeSeen = true
				} else {
					wrong = true
				}
			}
		}
		if strings.Contains(body, "mysql's backup file is created as ") {
			archive = archiveFile.FindString(body)
		}
		m := summaryLine.FindStringSubmatch(body)
		switch {
		case strings.Contains(body, "MySQL备份失败"), len(m) == 2 && m[1] == "失败":
			result = lastJob{at: at, wrongRoute: wrong}
		case strings.Contains(body, "MySQL备份完成"):
			result = lastJob{at, true, routeSeen, wrong, archive}
		case len(m) == 2 && m[1] == "成功" && result.at.IsZero():
			// A later multi-database summary must not move MySQL completion to the time Mongo finished.
			result = lastJob{at, true, routeSeen, wrong, archive}
		}
	}
	return result
}
func hashSecret(encoded string) (string, error) {
	b, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(b) == 0 {
		return "", errors.New("业务密文或加密配置无效")
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

// backupRuntime also checks the actual login from the backup container. The scheduler
// path is separate from the other application egress and selects the actual cleanup database.
func (s *Switch) backupRuntime(ctx context.Context, desired map[string]string, toEE, baseline, requireJob bool) error {
	r, err := s.appRoute(ctx, toEE, desired)
	if err != nil {
		return err
	}
	key, err := s.Cl.pbeConfig(ctx)
	if err != nil {
		return err
	}
	cipherHash, err := hashSecret(desired[DBSecret])
	if err != nil {
		return err
	}
	keyHash, err := hashSecret(key)
	if err != nil {
		return err
	}
	items, err := s.Cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	var pods []Obj
	for _, o := range items {
		if ref(o) == Backup {
			pods, err = readyPods(items, o)
			break
		}
	}
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return errors.New("没有就绪的备份服务")
	}
	for _, p := range pods {
		raw, err := s.Cl.K(ctx, nil, "exec", name(p), "-c", "titan-backup", "--", "python", "-B", "-c", backupProbe, sharedJSON, cipherHash, keyHash)
		var st schedulerState
		if err == nil && json.Unmarshal([]byte(raw), &st) == nil && st.Problem != "" {
			why := backupProblems[st.Problem]
			if why == "" {
				why = "探针报告了未知的问题"
			}
			return fmt.Errorf("%s 的备份服务没有通过核对：%s", ref(p), why)
		}
		if err != nil || json.Unmarshal([]byte(raw), &st) != nil || st.Started <= 0 || st.FileTime <= 0 || st.Now < st.Started {
			return fmt.Errorf("%s 的备份探针没有返回可用的结果，请核对容器里的 python 和共享文件", ref(p))
		}
		if st.Clean && (st.Schema == "" || !slices.Contains(s.Cfg.Schemas, st.Schema)) {
			return errors.New("定时清理目标超出 SCHEMAS 或无法识别")
		}
		schema := ""
		if st.Clean {
			schema = st.Schema
		}
		if err := r.probe(ctx, s.Cl, name(p), "titan-backup", "mysql", schema); err != nil {
			return err
		}
		s.Logf("%s 的业务账号 %s 经 %s 登录 %s/%s 成功", ref(p), r.login, net.JoinHostPort(r.host, r.port), r.side.Label, r.side.Tenant)
		if st.Clean {
			s.Logf("%s 的定时清理使用启动时的 db_config，已选库验证 %s", ref(p), schema)
		} else {
			s.Logf("%s 的定时清理已禁用", ref(p))
		}
		var job lastJob
		if st.Backup {
			logs, err := s.Cl.K(ctx, nil, "logs", name(p), "-c", "titan-backup", "--timestamps=true", "--since=48h", "--tail=15000")
			if err != nil {
				return errors.New("无法读取备份服务近期任务结果")
			}
			job = scheduledJob(logs, r, st.Started)
		}
		if job.wrongRoute {
			return errors.New("最近一轮产品备份实际使用了其他数据库地址或账号")
		}
		if st.Started <= st.FileTime && (!baseline || !job.routeSeen || !job.ok) {
			return errors.New("共享文件晚于进程启动，尚无该进程以预期地址和账号成功备份的记录，无法确认缓存的连接目标")
		}
		if !st.Backup {
			s.Logf("%s 的产品定时备份已禁用", ref(p))
			continue
		}
		if job.at.IsZero() {
			if requireJob || st.Now-st.Started > 25*3600 {
				return errors.New("近期未找到当前调度进程的 MySQL 备份成功记录")
			}
			s.Logf("%s 本次启动后尚无定时备份结果，首轮完成后运行 switch backup-status 验收", ref(p))
			continue
		}
		age := float64(job.at.Unix()) - st.Archive
		if !job.ok || st.ArchiveName == "" || job.archive != st.ArchiveName || st.Archive <= 0 || age < -300 || age > 4*3600 || st.Now-float64(job.at.Unix()) > 48*3600 {
			return errors.New("最近一次 MySQL 任务失败、过期或与非空归档不匹配")
		}
		s.Logf("%s 最近一次 MySQL 备份于 %s 成功，已找到对应时段的非空归档", ref(p), job.at.Format(time.RFC3339))
	}
	latest, err := s.Cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	checked := map[string]bool{Backup: true}
	a, err := runtimeTopology(items, checked)
	if err != nil {
		return err
	}
	b, err := runtimeTopology(latest, checked)
	if err != nil || a != b {
		return errors.New("备份状态检查期间 Pod 或容器发生更替，请重试")
	}
	return nil
}

func (s *Switch) BackupStatus(ctx context.Context) error {
	if _, err := Open(ctx, s.Cl, s.Dest); err != nil {
		return err
	}
	rec, err := LoadRecord(s.Home)
	if err != nil {
		return err
	}
	direction, err := s.state(ctx, rec)
	if err != nil {
		return err
	}
	if direction != forward && direction != rollback {
		return errors.New("配置正在变更，无法核对备份方向")
	}
	desired, err := directionConfig(s.Dest, direction)
	if err != nil {
		return err
	}
	if err := checkPublished(ctx, s.Cl, desired); err != nil {
		return err
	}
	items, err := s.Cl.Items(ctx, runtimeGroup)
	if err != nil {
		return err
	}
	if _, err := backupInputs(ctx, s.Cl, items, desired, true, false); err != nil {
		return err
	}
	return s.backupRuntime(ctx, desired, direction == forward, rec == nil && direction == rollback, true)
}
