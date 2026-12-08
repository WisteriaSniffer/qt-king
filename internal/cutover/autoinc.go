package cutover

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/db"
	"qt-king/internal/record"
)

var (
	// 只匹配表选项 AUTO_INCREMENT = N。列定义里的关键字和 AUTO_INCREMENT_MODE 不匹配；下一值为 1 时这个选项被省略。
	nextValue       = regexp.MustCompile(`(?i)\bAUTO_INCREMENT\s*=\s*([0-9]+)`)
	plainName       = regexp.MustCompile(`^[A-Za-z0-9_$]+$`)
	numberedArchive = regexp.MustCompile(`^(.+_day)[0-9]+$`)
)

const autoTables = "SELECT c.TABLE_NAME, c.DATA_TYPE, c.COLUMN_TYPE FROM information_schema.COLUMNS c JOIN information_schema.TABLES t " +
	"ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME AND t.TABLE_TYPE = 'BASE TABLE' " +
	"WHERE c.TABLE_SCHEMA = %s AND c.EXTRA LIKE '%%auto_increment%%'"

func autoincLimits(ctx context.Context, d db.DB, schema string) (map[string]uint64, error) {
	rows, err := d.Query(ctx, fmt.Sprintf(autoTables, db.Quote(schema)))
	if err != nil {
		return nil, err
	}
	limits := map[string]uint64{}
	for _, r := range rows {
		if len(r) != 3 {
			return nil, fmt.Errorf("%s.%s 的自增列类型缺失", d.Label(), schema)
		}
		n := db.Str(r[0])
		if !plainName.MatchString(n) || limits[n] != 0 {
			return nil, fmt.Errorf("%s.%s 的自增表名缺失、重复或含特殊字符", d.Label(), schema)
		}
		limit, ok := integerLimit(db.Str(r[1]), db.Str(r[2]))
		if !ok {
			return nil, fmt.Errorf("无法确认 %s 上 %s.%s 的自增列范围（%q）", d.Label(), schema, n, db.Str(r[2]))
		}
		limits[n] = limit
	}
	return limits, nil
}

func integerLimit(dataType, columnType string) (uint64, bool) {
	widths := map[string]int{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "integer": 32, "bigint": 64}
	bits, ok := widths[strings.ToLower(dataType)]
	modifiers := strings.Fields(strings.ToLower(columnType))
	if !ok || len(modifiers) == 0 {
		return 0, false
	}
	if !slices.Contains(modifiers, "unsigned") && !slices.Contains(modifiers, "zerofill") {
		bits--
	}
	return uint64(math.MaxUint64) >> (64 - bits), true
}

type counter struct {
	ObjectID string `json:"objectId"`
	DDL      string `json:"lastDDL"`
	Next     uint64 `json:"next"`
}

// counterObjects reads the object identity independently of the logical table name.
func counterObjects(ctx context.Context, d db.DB, schema string) (map[string]counter, error) {
	rows, err := d.Query(ctx, "SELECT DISTINCT c.TABLE_NAME, o.OBJECT_ID, o.LAST_DDL_TIME FROM information_schema.COLUMNS c "+
		"JOIN information_schema.TABLES t ON t.TABLE_SCHEMA=c.TABLE_SCHEMA AND t.TABLE_NAME=c.TABLE_NAME AND t.TABLE_TYPE='BASE TABLE' "+
		"LEFT JOIN oceanbase.DBA_OBJECTS o ON o.OWNER=c.TABLE_SCHEMA AND o.OBJECT_NAME=c.TABLE_NAME AND o.OBJECT_TYPE='TABLE' "+
		"WHERE c.TABLE_SCHEMA="+db.Quote(schema)+" AND c.EXTRA LIKE '%auto_increment%'")
	if err != nil {
		return nil, err
	}
	out, ids := map[string]counter{}, map[string]bool{}
	for _, row := range rows {
		if len(row) != 3 {
			return nil, errors.New("自增表的对象编号或 DDL 时间缺失")
		}
		name, id, ddl := db.Str(row[0]), db.Str(row[1]), db.Str(row[2])
		if !plainName.MatchString(name) || id == "" || ddl == "" || ids[id] || out[name].ObjectID != "" {
			return nil, fmt.Errorf("%s.%s 的自增表身份不完整或不唯一", schema, name)
		}
		out[name], ids[id] = counter{ObjectID: id, DDL: ddl}, true
	}
	return out, nil
}

func nextValues(ctx context.Context, d db.DB, schema string, names []string) (map[string]uint64, error) {
	values := map[string]uint64{}
	for _, n := range names {
		rows, err := d.Query(ctx, "SHOW CREATE TABLE "+db.Ident(schema)+"."+db.Ident(n))
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 || len(rows[0]) < 2 {
			return nil, fmt.Errorf("读不到 %s 上 %s.%s 的自增下一值", d.Label(), schema, n)
		}
		found := nextValue.FindAllStringSubmatch(db.Str(rows[0][1]), -1)
		if len(found) > 1 {
			return nil, fmt.Errorf("%s 上 %s.%s 的表定义里有多个自增选项，无法判断", d.Label(), schema, n)
		}
		values[n] = 1
		if len(found) == 1 {
			if values[n], err = strconv.ParseUint(found[0][1], 10, 64); err != nil {
				return nil, err
			}
		}
	}
	return values, nil
}

func namesOf[V any](values map[string]V) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

type counterBaseline map[string]map[string]counter

// Freeze after forward alignment. Wait until each recorded DDL timestamp is in the past
// even on a server that exposes DDL times only to the second.
func freezeCounters(ctx context.Context, ce, ee db.DB, schemas []string) (counterBaseline, error) {
	base := counterBaseline{}
	for _, schema := range schemas {
		names, err := autoincLimits(ctx, ce, schema)
		if err != nil {
			return nil, err
		}
		objects, err := counterObjects(ctx, ee, schema)
		if err != nil {
			return nil, err
		}
		values, err := nextValues(ctx, ee, schema, namesOf(names))
		if err != nil {
			return nil, err
		}
		base[schema] = map[string]counter{}
		for name := range names {
			obj := objects[name]
			if obj.ObjectID == "" {
				return nil, fmt.Errorf("企业版缺少 %s.%s 的自增对象", schema, name)
			}
			obj.Next = values[name]
			base[schema][name] = obj
		}
		if len(names) != 0 {
			rows, err := ee.Query(ctx, "SELECT COUNT(*) FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER="+db.Quote(schema)+" AND LAST_DDL_TIME >= NOW()")
			if err != nil {
				return nil, err
			}
			if len(rows) != 1 || len(rows[0]) != 1 || db.Str(rows[0][0]) != "0" {
				return nil, fmt.Errorf("%s 尚未越过最近 DDL 的时间精度，请等待后重试", schema)
			}
		}
	}
	return base, nil
}

type idBounds struct {
	Cycle string            `json:"cycle"`
	Next  map[string]uint64 `json:"next"`
}

func (r *Record) loadBounds(path string, alreadyPublished bool) error {
	var b idBounds
	if err := readJSON(path, &b); err != nil {
		return err
	}
	if b.Cycle != r.Cycle || len(b.Next) == 0 {
		return errors.New("编号上界文件的切换轮次不符或 next 为空")
	}
	if r.Bounds == nil {
		r.Bounds = map[string]uint64{}
	}
	for key, next := range b.Next {
		schema, name, _ := strings.Cut(key, ".")
		if alreadyPublished && next != r.Bounds[key] {
			return fmt.Errorf("CE 配置已发布，不能更换 %s 的安全下一值", key)
		}
		if _, ok := r.Counters[schema][name]; !ok || next == 0 || next < r.Bounds[key] {
			return fmt.Errorf("上界文件中的 %s 不属于本轮或下一值无效", key)
		}
		r.Bounds[key] = next
	}
	return nil
}

// incomplete 说明企业版上某张表的发号历史为什么不完整，完整时返回空串。
// 原表被改名、删除，或者做过 DDL（例如清空）之后，它现在的计数器不能代表整段时间发过的最大编号。
func incomplete(name string, saved, current counter, archived string, next uint64) string {
	switch {
	case archived != "" && archived != name && current.ObjectID != "":
		return "原表在企业版上已改名为 " + archived + "，同名的是之后新建的表"
	case archived != "" && archived != name:
		return "原表在企业版上已改名为 " + archived
	case archived == "" && current.ObjectID != "":
		return "原表在企业版上已不存在，同名的是之后新建的表"
	case archived == "":
		return "原表在企业版上已被删除"
	case current.DDL != saved.DDL:
		return "企业版上这张表做过 DDL，计数器可能被重置过"
	case next < saved.Next:
		return "企业版上这张表的计数器比切出时小"
	}
	return ""
}

// 青藤按 <原名>_YYYY_MM_DD 归档。其他日期前缀或 _dayN 前缀
// 只在切出时保存的 OBJECT_ID 确实改名到该系列时使用。
func archiveSeries(name string) string {
	const layout = "2006_01_02"
	end := len(name) - len(layout)
	if end > 1 && name[end-1] == '_' {
		if _, err := time.Parse(layout, name[end:]); err == nil {
			return "date/" + name[:end-1]
		}
	}
	if match := numberedArchive.FindStringSubmatch(name); match != nil {
		return "day/" + match[1]
	}
	return ""
}

// returnFloors 只合并同一逻辑表已知的各代计数器，另行报告已清理或重置的发号历史。
func returnFloors(ctx context.Context, ee db.DB, schema string, onCE map[string]uint64, rec *Record) (want map[string]uint64, gaps []string, err error) {
	atStart := rec.Counters[schema]
	if atStart == nil {
		return nil, nil, fmt.Errorf("切换记录缺少 %s 的原始自增对象清单", schema)
	}
	objects, err := counterObjects(ctx, ee, schema)
	if err != nil {
		return nil, nil, err
	}
	byID := map[string]string{}
	for n, obj := range objects {
		byID[obj.ObjectID] = n
	}
	needed := map[string]bool{}
	if rec.Reverse {
		// 两端已跟随同一轮新建、改名和清理。每个留存对象都要对齐自己的计数器。
		for _, name := range namesOf(objects) {
			if onCE[name] == 0 {
				return nil, nil, fmt.Errorf("两端自增表清单不一致：只有企业版有 %s.%s", schema, name)
			}
			needed[name] = true
		}
		for _, name := range namesOf(onCE) {
			if _, ok := objects[name]; !ok {
				return nil, nil, fmt.Errorf("两端自增表清单不一致：只有 CE 有 %s.%s", schema, name)
			}
		}
	} else {
		for _, name := range namesOf(atStart) {
			if onCE[name] == 0 {
				return nil, nil, fmt.Errorf("CE 缺少 %s.%s 的自增表", schema, name)
			}
		}
		for _, name := range namesOf(onCE) {
			if _, saved := atStart[name]; !saved {
				return nil, nil, fmt.Errorf("CE 多出切出时没有的自增表 %s.%s，请核实", schema, name)
			}
		}
	}
	atCutover := map[string]bool{}
	owners := map[string][]string{}
	for name, saved := range atStart {
		atCutover[saved.ObjectID] = true
		current := objects[name]
		if current.ObjectID != "" {
			needed[name] = true
		}
		archived := byID[saved.ObjectID]
		if archived != "" {
			needed[archived] = true
		}
		if current.ObjectID != saved.ObjectID || current.DDL != saved.DDL {
			series := "date/" + name
			if archived != "" && archived != name {
				series = archiveSeries(archived)
			}
			if series != "" {
				owners[series] = append(owners[series], name)
			}
		}
	}
	generations := map[string][]string{}
	for name, obj := range objects {
		if _, oldName := atStart[name]; oldName || atCutover[obj.ObjectID] {
			continue
		}
		family := owners[archiveSeries(name)]
		if len(family) > 1 {
			sort.Strings(family)
			for _, owner := range family {
				if rec.Bounds[schema+"."+owner] == 0 {
					return nil, nil, fmt.Errorf("无法确定归档 %s.%s 属于哪张表（%s），请用本轮 --id-bounds 指定各表的安全下一值", schema, name, strings.Join(family, "、"))
				}
			}
		} else if len(family) == 1 {
			owner := family[0]
			generations[owner] = append(generations[owner], name)
			needed[name] = true
		}
	}
	values, err := nextValues(ctx, ee, schema, namesOf(needed))
	if err != nil {
		return nil, nil, err
	}
	want = map[string]uint64{}
	if rec.Reverse {
		for name, next := range values {
			want[name] = next
		}
	}
	for _, name := range namesOf(atStart) {
		saved, current := atStart[name], objects[name]
		key := schema + "." + name
		if saved.ObjectID == "" || saved.DDL == "" || saved.Next == 0 {
			return nil, nil, fmt.Errorf("切出时 %s 的自增记录不完整", key)
		}
		archived := byID[saved.ObjectID]
		floor := max(saved.Next, values[name], values[archived])
		for _, n := range generations[name] {
			floor = max(floor, values[n])
		}
		bound := rec.Bounds[key]
		if bound != 0 && bound < floor {
			return nil, nil, fmt.Errorf("%s 的 --id-bounds 小于已观察到的下一值 %d", key, floor)
		}
		if why := incomplete(name, saved, current, archived, values[name]); why != "" {
			how := fmt.Sprintf("按已知的最大下一值 %d 处理", floor)
			if bound != 0 {
				how = fmt.Sprintf("按 --id-bounds 给出的 %d 处理", bound)
			}
			if rec.Reverse && current.ObjectID == "" && archived == "" {
				how = "两端均已清理，当前没有该自增对象"
			}
			if names := generations[name]; len(names) > 0 {
				sort.Strings(names)
				how += "（另计入本轮归档 " + strings.Join(names, "、") + "）"
			}
			gaps = append(gaps, fmt.Sprintf("%s：%s，%s", key, why, how))
		}
		if !rec.Reverse || current.ObjectID != "" {
			want[name] = max(want[name], bound, floor)
		}
		if rec.Reverse && archived != "" && archived != name {
			archiveFloor := saved.Next
			if current.ObjectID == "" {
				// 纯改名，原名已不存在。原表的安全下一值跟随 OBJECT_ID。
				archiveFloor = max(floor, bound)
			}
			want[archived] = max(want[archived], archiveFloor)
		}
	}
	return want, gaps, nil
}

// behind 返回让目标端的自增下一值不低于另一端所需的语句。切回时还返回发号历史不完整的表的说明。
func behind(ctx context.Context, ce, ee db.DB, schemas []string, toEE bool, rec *Record) (statements, gaps []string, err error) {
	for _, schema := range schemas {
		onCE, err := autoincLimits(ctx, ce, schema)
		if err != nil {
			return nil, nil, err
		}
		var want map[string]uint64
		target := ce
		limits := onCE
		if toEE {
			target = ee
			onEE, err := autoincLimits(ctx, ee, schema)
			if err != nil {
				return nil, nil, err
			}
			for n := range onCE {
				if onEE[n] == 0 {
					return nil, nil, fmt.Errorf("企业版缺少 %s.%s 的自增表", schema, n)
				}
			}
			limits = onEE
			want, err = nextValues(ctx, ce, schema, namesOf(onCE))
			if err != nil {
				return nil, nil, err
			}
		} else {
			var more []string
			want, more, err = returnFloors(ctx, ee, schema, onCE, rec)
			if err != nil {
				return nil, nil, err
			}
			gaps = append(gaps, more...)
		}
		names := namesOf(want)
		have, err := nextValues(ctx, target, schema, names)
		if err != nil {
			return nil, nil, err
		}
		for _, n := range names {
			if next := max(have[n], want[n]); next > limits[n] {
				return nil, nil, fmt.Errorf("%s 上 %s.%s 的下一值 %d 超过自增列上限 %d", target.Label(), schema, n, next, limits[n])
			}
			if have[n] < want[n] {
				statements = append(statements, fmt.Sprintf("ALTER TABLE %s.%s AUTO_INCREMENT = %d", db.Ident(schema), db.Ident(n), want[n]))
			}
		}
	}
	return statements, gaps, nil
}

// CheckReturnCounters 以切回预检的规则检查实际两端，只计算需要上调的计数器。
func CheckReturnCounters(ctx context.Context, ce, ee db.DB, rec *Record) error {
	_, _, err := behind(ctx, ce, ee, rec.Schemas, false, rec)
	return err
}

// align 执行上调，然后重新读取目标端复核。语句存进快照目录，并记入变更记录。
func align(ctx context.Context, target db.DB, pending func() ([]string, error), dest, tag string, log *record.Log, now time.Time) ([]string, error) {
	statements, err := pending()
	if err != nil || len(statements) == 0 {
		return nil, err
	}
	file := filepath.Join(dest, fmt.Sprintf("autoinc-%s-%s-%s.sql", tag, now.Format("20060102-150405"), rand.Text()))
	if err := os.WriteFile(file, []byte(strings.Join(statements, ";\n")+";\n"), 0o600); err != nil {
		return nil, err
	}
	change, err := log.Begin(target.Label()+" 的业务库", fmt.Sprintf("上调 %d 张表的自增下一值，语句见 %s", len(statements), file), "低于另一端", "不需要回退：自增值只上调")
	if err != nil {
		return nil, err
	}
	for _, stmt := range statements {
		if err = target.Exec(ctx, stmt); err != nil {
			break
		}
	}
	var left []string
	if err == nil {
		if left, err = pending(); err == nil && len(left) > 0 {
			err = errors.New(target.Label() + " 的自增值上调后复查仍然偏小，已停止")
		}
	}
	if ferr := log.Finish(change, "不低于另一端", "执行后重新读取两端复核", err); err == nil {
		err = ferr
	}
	return statements, err
}
