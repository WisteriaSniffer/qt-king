package backup

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

type target interface {
	source
	ledger(journalName) restoreLedger
	exec(context.Context, string) error
	load(context.Context, *mirror.Table, func(func([][]byte) error) (signature, error)) (signature, error)
}

type receipt struct {
	Seal, Route, Tenant, Edition, Version, DatabaseID string
	Layout                                            string `json:",omitempty"`
	Token                                             string `json:",omitempty"`
	PhysicalTenant                                    string `json:",omitempty"`
	TargetReplicas                                    int    `json:",omitempty"`
}

func schemaID(c Catalog, name string) string {
	for _, s := range c.Schemas {
		if s.Name == name {
			id, _, _ := strings.Cut(s.Stamp, "/")
			return id
		}
	}
	return ""
}

func receiptPath(home string, r receipt) string {
	b, _ := json.Marshal(r)
	return filepath.Join(home, "state", fmt.Sprintf("ce-restore-%x.json", sha256.Sum256(b)))
}
func saveReceipt(path string, r any) error {
	return writeReceipt(path, r, false)
}

func writeReceipt(path string, r any, replace bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".restore-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = json.NewEncoder(f).Encode(r); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if replace {
		err = os.Rename(f.Name(), path)
	} else {
		err = os.Link(f.Name(), path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// restoreLayout changes only the top-level REPLICA_NUM in canonical SHOW CREATE
// output. The reader keeps the original header for its second pass and seal.
func restoreLayout(h Header, count int) (Header, error) {
	if count < 1 || count > 7 {
		return h, errors.New("目标副本数须在 1 到 7 之间")
	}
	h.Schemas = slices.Clone(h.Schemas)
	h.Tables = slices.Clone(h.Tables)
	change := func(ddl string, table bool) (string, error) {
		depth, options := 0, !table
		var value []int
		for _, loc := range ddlTokens.FindAllStringSubmatchIndex(ddl, -1) {
			switch ddl[loc[0]] {
			case '(':
				depth++
			case ')':
				depth--
				options = options || depth == 0
			case 'r', 'R':
				if options && depth == 0 {
					if value != nil || loc[4] < 0 {
						return "", errors.New("REPLICA_NUM 选项重复或不完整")
					}
					value = loc[4:6]
				}
			}
		}
		if value == nil {
			return "", errors.New("未找到明确的 REPLICA_NUM 选项")
		}
		return ddl[:value[0]] + strconv.Itoa(count) + ddl[value[1]:], nil
	}
	for i, s := range h.Schemas {
		v, err := change(s.DDL, false)
		if err != nil {
			return h, fmt.Errorf("库 %s：%w", s.Name, err)
		}
		h.Schemas[i].DDL = v
	}
	for i, t := range h.Tables {
		v, err := change(t.DDL, true)
		if err != nil {
			return h, fmt.Errorf("表 %s：%w", t.Def.FQN(), err)
		}
		h.Tables[i].DDL = v
	}
	return h, nil
}

func compatible(want, got Table) bool {
	return want.Fingerprint == got.Fingerprint && reflect.DeepEqual(want.Def, got.Def) && stableDDL(want.DDL) == stableDDL(got.DDL)
}
func inspectTarget(h Header, c Catalog) (map[string]bool, map[string]Table, error) {
	dbs := map[string]bool{}
	tables := map[string]Table{}
	wantDB := map[string]string{}
	wantTable := map[string]Table{}
	for _, s := range h.Schemas {
		wantDB[s.Name] = s.DDL
	}
	for _, t := range h.Tables {
		wantTable[t.Def.FQN()] = t
	}
	for _, s := range c.Schemas {
		if wantDB[s.Name] != s.DDL {
			return nil, nil, fmt.Errorf("目标库 %s 定义不符", s.Name)
		}
		dbs[s.Name] = true
	}
	for _, t := range c.Tables {
		id := t.Def.FQN()
		if w, ok := wantTable[id]; !ok || !compatible(w, t) {
			return nil, nil, fmt.Errorf("目标表 %s 的结构与归档不符", id)
		}
		tables[id] = t
	}
	return dbs, tables, nil
}

// An explicit storage override is only supported on stable all-FULL tenants.
// OceanBase may silently replace REPLICA_NUM with the tenant's own count.
func checkTargetReplicas(ctx context.Context, s db.DB, count int) error {
	rows, err := s.Query(ctx, "SELECT LOCALITY, PREVIOUS_LOCALITY, STATUS FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER'")
	if err != nil {
		return err
	}
	if len(rows) != 1 || len(rows[0]) != 3 || db.Str(rows[0][1]) != "" || db.Str(rows[0][2]) != "NORMAL" {
		return errors.New("隔离恢复目标租户的副本布局不稳定")
	}
	zones := make(map[string]bool)
	for _, part := range strings.Split(db.Str(rows[0][0]), ",") {
		zone, ok := strings.CutPrefix(strings.TrimSpace(part), "FULL{1}@")
		if !ok || strings.TrimSpace(zone) == "" || zones[zone] {
			return errors.New("指定目标副本数需要每个 Zone 一个 FULL 副本")
		}
		zones[zone] = true
	}
	if len(zones) != count {
		return fmt.Errorf("目标租户有 %d 个 FULL 副本，与指定的 %d 个不符", len(zones), count)
	}
	return nil
}

// RestoreOptions apply to this isolated recovery target. Zero TargetReplicas
// preserves the exact storage definitions in the archive.
type RestoreOptions struct {
	Execute, Resume bool
	TargetReplicas  int
	Logf            func(string, ...any)
}

func Restore(ctx context.Context, s db.Session, side config.Side, scopes []string, path, home string, opts RestoreOptions) (Summary, error) {
	id, err := db.Verified(ctx, s, side)
	if err != nil {
		return Summary{}, err
	}
	guard, err := lockTarget(ctx, s, "restore")
	if err != nil {
		return Summary{}, err
	}
	defer guard.release()
	if err := guard.checkRetention(); err != nil {
		return Summary{}, err
	}
	if opts.TargetReplicas != 0 {
		if err := checkTargetReplicas(ctx, s, opts.TargetReplicas); err != nil {
			return Summary{}, err
		}
	}
	return guard.restore(ctx, &database{store: mirror.SQLStore{S: s}}, id, side.Addr()+"#"+side.Cluster, scopes, path, home, opts)
}

func (g targetGuard) restore(ctx context.Context, d target, id db.Identity, route string, scopes []string, path, home string, opts RestoreOptions) (Summary, error) {
	execute, resume := opts.Execute, opts.Resume
	started := time.Now()
	report := &progress{logf: opts.Logf}
	report.last.Store(started.UnixNano())
	r, err := open(ctx, path, scopes)
	if err != nil {
		return Summary{}, err
	}
	defer r.close()
	if execute {
		path, err = filepath.Abs(path)
		if err != nil {
			return Summary{}, err
		}
		if err := lockArchive(r.file, path, syscall.LOCK_SH); err != nil {
			return Summary{}, err
		}
	}
	h := r.h
	if !id.Community() || id.OBVersion != h.Source.OBVersion {
		return Summary{}, errors.New("恢复目标必须是与备份同版本的 CE")
	}
	var sums []signature
	var groups [][]signature
	large := false
	for _, t := range h.Tables {
		var batches []signature
		v, err := r.tableBatches(ctx, t, false, func(p piece) error {
			batches = append(batches, p.sum)
			return nil
		})
		groups = append(groups, batches)
		large = large || len(batches) > 1
		if err != nil {
			return Summary{}, err
		}
		sums = append(sums, v)
	}
	result, err := r.finish(sums)
	if err != nil {
		return Summary{}, err
	}
	if result.LegacyCounters {
		report.note("%s", LegacyCounterWarning)
	}
	if opts.TargetReplicas != 0 {
		h, err = restoreLayout(h, opts.TargetReplicas)
		if err != nil {
			return Summary{}, err
		}
		report.note("本次恢复的库表定义指定 %d 个副本，归档摘要按原始定义核验", opts.TargetReplicas)
	}
	marker := receipt{Seal: result.Seal, Route: route, Tenant: id.Tenant, Edition: id.Edition, Version: id.OBVersion, TargetReplicas: opts.TargetReplicas}
	inProgress, err := g.hasRestore(marker)
	if err != nil {
		return Summary{}, err
	}
	// This record must be durable before creating the first schema, whose ID is
	// bound separately to the ordinary per-profile resume receipt.
	pending := marker
	cp := receiptPath(home, marker)
	current, err := d.catalog(ctx, scopes)
	if err != nil {
		return Summary{}, err
	}
	first := h.Schemas[0]
	var journal *restoreJournal
	if resume {
		marker.DatabaseID = schemaID(current, first.Name)
		b, err := os.ReadFile(cp)
		var old receipt
		if marker.DatabaseID == "" || err != nil || json.Unmarshal(b, &old) != nil {
			return Summary{}, errors.New("找不到本归档、目标入口及租户对应的恢复记录")
		}
		if old.Token != "" {
			if !safeSchema.MatchString(old.Token) || len(old.Token) != 32 || old.Layout != layoutDigest(groups) || old.PhysicalTenant != g.tenantKey {
				return Summary{}, errors.New("批次归档布局、物理租户或恢复记录不符，请使用原归档和恢复目标")
			}
			marker.Token, marker.Layout, marker.PhysicalTenant = old.Token, old.Layout, old.PhysicalTenant
		}
		if old != marker {
			return Summary{}, errors.New("找不到本归档、目标入口及租户对应的恢复记录")
		}
	} else if len(current.Schemas) != 0 || len(current.Tables) != 0 {
		return Summary{}, errors.New("恢复要求目标 CE 的全部 SCHEMAS 均尚未创建。已有恢复断点时请核对目标并用 --resume")
	}
	if !resume && execute && large && h.Format == format {
		var token [16]byte
		rand.Read(token[:])
		marker.Token = fmt.Sprintf("%x", token)
		marker.Layout = layoutDigest(groups)
		marker.PhysicalTenant = g.tenantKey
	}
	if marker.Token != "" {
		name := journalName{first.Name, marker.Token}
		for _, t := range h.Tables {
			if t.Def.Schema == first.Name && strings.EqualFold(t.Def.Name, name.name()) {
				return Summary{}, errors.New("归档表名与本轮批次记录表冲突")
			}
		}
		journal = &restoreJournal{name: name, store: d.ledger(name)}
	}
	current, err = journal.catalog(ctx, current)
	if err != nil {
		return Summary{}, err
	}
	dbs, tables, err := inspectTarget(h, current)
	if err != nil {
		return Summary{}, err
	}
	if !execute {
		return result, nil
	}
	// Reuse the already verified file descriptor; replacing the path during restore cannot substitute a new archive.
	if err = r.rewind(); err != nil {
		return Summary{}, err
	}
	if !resume {
		if _, err := os.Lstat(cp); !os.IsNotExist(err) {
			return Summary{}, errors.New("该恢复记录路径已存在或不可访问，请核对恢复工作目录")
		}
	}
	// The tenant lock serializes this update. Upgrade legacy pending receipts
	// and rebind a verified identical copy if the operator resumes from it.
	if err := writeReceipt(g.pending, restoreClaim{receipt: pending, Archive: path}, inProgress); err != nil {
		return Summary{}, err
	}
	if !resume {
		// Only the process that created the first database may publish a resume
		// receipt. A concurrent invocation from another home cannot adopt its work.
		if err := d.exec(ctx, first.DDL); err != nil {
			return Summary{}, err
		}
		created, err := d.catalog(ctx, []string{first.Name})
		if err != nil {
			return Summary{}, err
		}
		marker.DatabaseID = schemaID(created, first.Name)
		if marker.DatabaseID == "" {
			return Summary{}, errors.New("无法确认刚创建的恢复库身份，停止写入")
		}
		if err := saveReceipt(cp, marker); err != nil {
			return Summary{}, fmt.Errorf("已建首个空库，恢复记录未能落盘：%w", err)
		}
		dbs[first.Name] = true
	}
	for _, s := range h.Schemas {
		if !dbs[s.Name] {
			if err = d.exec(ctx, s.DDL); err != nil {
				return Summary{}, err
			}
		}
	}
	for i, t := range h.Tables {
		key := t.Def.FQN()
		read := func(visit func([][]byte) error) (signature, error) {
			got, err := r.table(ctx, t, visit)
			if err == nil && got != sums[i] {
				err = errors.New("两次读取归档的结果不一致")
			}
			return got, err
		}
		_, exists := tables[key]
		if !exists {
			if journal != nil && journal.present && len(groups[i]) > 1 {
				saved, err := journal.store.receipts(ctx, i)
				if err != nil {
					return Summary{}, err
				}
				if len(saved) != 0 {
					return Summary{}, fmt.Errorf("%s 已有批次记录但目标表已消失", key)
				}
			}
			if err := d.exec(ctx, t.DDL); err != nil {
				return Summary{}, err
			}
		}
		var have signature
		if exists {
			if err := d.rows(ctx, &t.Def, 0, func(row [][]byte) error { have.add(row); return nil }); err != nil {
				return Summary{}, err
			}
			if (journal == nil || len(groups[i]) <= 1) && have.Count != 0 && have != sums[i] {
				return Summary{}, fmt.Errorf("%s 已有与归档不同的数据，恢复停止", key)
			}
		}

		if report.due() {
			report.note("正在恢复第 %d/%d 张表 %s（%d 行），用时 %s", i+1, len(h.Tables), key, sums[i].Count, time.Since(started).Round(time.Second))
		}
		if journal != nil && len(groups[i]) > 1 {
			var object string
			object, err = journal.store.objectID(ctx, &t.Def)
			if err == nil {
				err = journal.load(ctx, r, i, t, object, have, sums[i], groups[i], report)
			}
		} else if have == sums[i] {
			_, err = read(nil)
		} else {
			_, err = d.load(ctx, &t.Def, read)
		}
		if err != nil {
			return Summary{}, fmt.Errorf("恢复 %s 失败：%w", key, err)
		}
	}
	report.note("全部表已写入，正在核对自增下一值并回读全部数据")
	if _, err = r.finish(sums); err != nil {
		return Summary{}, err
	}
	end, err := d.catalog(ctx, scopes)
	if err != nil {
		return Summary{}, err
	}
	end, err = journal.catalog(ctx, end)
	if err != nil {
		return Summary{}, err
	}
	dbs, tables, err = inspectTarget(h, end)
	if err != nil {
		return Summary{}, err
	}
	if len(dbs) != len(h.Schemas) || len(tables) != len(h.Tables) {
		return Summary{}, errors.New("恢复后的目标目录缺库或缺表")
	}
	for _, t := range h.Tables {
		if tables[t.Def.FQN()].Next < t.Next {
			if err := d.exec(ctx, fmt.Sprintf("ALTER TABLE %s AUTO_INCREMENT = %d", t.Def.FQN(), t.Next)); err != nil {
				return Summary{}, err
			}
		}
	}
	// Read the counters back whether or not any was raised: the comparison is the
	// evidence that the target will not reissue an ID the source had handed out.
	next, err := d.counters(ctx, scopes)
	if err != nil {
		return Summary{}, err
	}
	for _, t := range h.Tables {
		if next[t.Def.FQN()] < t.Next {
			return Summary{}, fmt.Errorf("%s 的自增下一值是 %d，低于归档里的 %d", t.Def.FQN(), next[t.Def.FQN()], t.Next)
		}
	}

	scn, err := d.snapshot(ctx)
	if err != nil {
		return Summary{}, err
	}
	for i, t := range h.Tables {
		sum, err := rowSignature(ctx, d, &t.Def, scn)
		if err != nil {
			return Summary{}, err
		}
		if sum != sums[i] {
			return Summary{}, fmt.Errorf("%s 恢复后的行数、内容或自增下一值不符", t.Def.FQN())
		}
	}
	if journal != nil && journal.present {
		if err := journal.store.drop(ctx); err != nil {
			return Summary{}, err
		}
	}
	return result, g.finish()
}
