// Package tenant 逐项比较两端的租户变量，并把必须一致的项对齐到 CE。
package tenant

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	"qt-king/internal/db"
	"qt-king/internal/record"
)

// Kind 说明一处差异该怎么对待。
type Kind string

const (
	Inherent Kind = "与实例本身有关"
	MustFix  Kind = "必须对齐"
	Blocker  Kind = "无法调整"
	Review   Kind = "需要人工判断"
)

// inherent 里的变量在两个实例之间天然不同。
var inherent = map[string]bool{"datadir": true, "server_uuid": true, "version": true, "version_comment": true,
	"have_profiling": true, "optimizer_features_enable": true, "parallel_servers_target": true, "hostname": true, "server_id": true}

// atLeast 里的变量企业版不小于 CE 即可；equal 里的必须相同。
// 前两项是产品安装时在自己的租户上执行的设置，新建的企业版租户不会自带。
var (
	atLeast = map[string]bool{"max_allowed_packet": true, "ob_query_timeout": true}
	equal   = map[string]bool{"ob_trx_timeout": true, "ob_trx_idle_timeout": true, "sql_mode": true, "time_zone": true,
		"tx_isolation": true, "character_set_server": true, "collation_server": true, "character_set_database": true,
		"collation_database": true, "auto_increment_increment": true, "auto_increment_offset": true,
		"explicit_defaults_for_timestamp": true}
	// 建租户时确定，之后改不了。
	fixed = map[string]bool{"lower_case_table_names": true}
)

// Diff 是一个在两端取值不同的同名变量。
type Diff struct {
	Name string
	CE   string
	EE   string
	Kind Kind
}

// Variables 读出一端的全部全局变量。
func Variables(ctx context.Context, d db.DB) (map[string]string, error) {
	rows, err := d.Query(ctx, "SHOW GLOBAL VARIABLES")
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(rows))
	for _, r := range rows {
		if len(r) >= 2 {
			out[db.Str(r[0])] = db.Str(r[1])
		}
	}
	if len(out) < 20 {
		return nil, fmt.Errorf("%s 只返回了 %d 个变量，结果不完整", d.Label(), len(out))
	}
	return out, nil
}

// Compare 逐项比较两端都有的变量，只返回有差异的，按变量名排序。
func Compare(ce, ee map[string]string) []Diff {
	var out []Diff
	for _, required := range []map[string]bool{fixed, equal, atLeast} {
		for name := range required {
			want, onCE := ce[name]
			have, onEE := ee[name]
			if onCE && onEE {
				continue
			}
			if !onCE {
				want = "未返回"
			}
			if !onEE {
				have = "未返回"
			}
			out = append(out, Diff{Name: name, CE: want, EE: have, Kind: Blocker})
		}
	}
	for name, want := range ce {
		have, both := ee[name]
		if !both || have == want {
			continue
		}
		d := Diff{Name: name, CE: want, EE: have, Kind: Review}
		switch {
		case inherent[name]:
			d.Kind = Inherent
		case fixed[name]:
			d.Kind = Blocker
		case equal[name]:
			d.Kind = MustFix
		case atLeast[name]:
			a, errA := strconv.ParseInt(want, 10, 64)
			b, errB := strconv.ParseInt(have, 10, 64)
			if errA == nil && errB == nil && b >= a {
				continue // 企业版更大，满足要求
			}
			d.Kind = MustFix
		}
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func literal(value string) string {
	if _, err := strconv.ParseInt(value, 10, 64); err == nil {
		return value
	}
	return db.Quote(value)
}

// Statement 是把一个变量设成指定值的语句。
func Statement(name, value string) string {
	return fmt.Sprintf("SET GLOBAL %s = %s", name, literal(value))
}

// Applied 是一次对齐的结果。
type Applied struct {
	Diff       Diff
	ModifyTime string
}

// Align 把必须对齐的差异逐个设成 CE 的值。每一处先写变更记录再执行，执行后读回新值和修改时间。
// 调用前必须已经核对过 ee 的身份。
func Align(ctx context.Context, ee db.DB, where string, diffs []Diff, log *record.Log) ([]Applied, error) {
	var done []Applied
	for _, d := range diffs {
		if d.Kind == Blocker {
			return nil, fmt.Errorf("先核实必要的租户变量 %s（CE=%s，企业版=%s）", d.Name, d.CE, d.EE)
		}
	}
	for _, d := range diffs {
		if d.Kind != MustFix {
			continue
		}
		stmt := Statement(d.Name, d.CE)
		change, err := log.Begin(where, stmt, d.EE, Statement(d.Name, d.EE))
		if err != nil {
			return done, fmt.Errorf("写不进变更记录，未执行 %s：%w", d.Name, err)
		}
		if err := ee.Exec(ctx, stmt); err != nil {
			log.Finish(change, "", "", err)
			return done, err
		}
		after, modified, err := readBack(ctx, ee, d.Name)
		if err == nil && after != d.CE {
			err = fmt.Errorf("%s 设置后读回的值是 %q，不是 %q", d.Name, after, d.CE)
		}
		verified := "同一连接读回全局值"
		if modified != "" {
			verified += "；企业版记录的修改时间 " + modified
		}
		if ferr := log.Finish(change, after, verified, err); ferr != nil && err == nil {
			err = ferr
		}
		if err != nil {
			return done, err
		}
		done = append(done, Applied{Diff: d, ModifyTime: modified})
	}
	return done, nil
}

func readBack(ctx context.Context, ee db.DB, name string) (value, modified string, err error) {
	rows, err := ee.Query(ctx, "SHOW GLOBAL VARIABLES WHERE Variable_name = "+db.Quote(name))
	if err != nil {
		return "", "", err
	}
	if len(rows) != 1 || len(rows[0]) < 2 {
		return "", "", fmt.Errorf("读不回 %s 的值", name)
	}
	value = db.Str(rows[0][1])
	// 修改时间只用于记录，读不到不算失败。
	if times, terr := ee.Query(ctx, "SELECT MODIFY_TIME FROM oceanbase.DBA_OB_SYS_VARIABLES WHERE NAME = "+db.Quote(name)); terr == nil && len(times) == 1 && len(times[0]) == 1 {
		modified = db.Str(times[0][0])
	}
	return value, modified, nil
}
