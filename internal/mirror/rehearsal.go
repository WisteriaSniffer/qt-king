package mirror

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/lock"
)

type trialIdentity struct{ Source, Replica, Definition string }
type trialManifest struct {
	Format  int
	Scope   Scope
	Reverse bool
	Rows    int
	Tables  map[string]trialIdentity
}
type trialChunk struct {
	Hi     *string `json:"hi"`
	Result string  `json:"result,omitempty"`
}
type rehearsal struct {
	dir       string
	resume    bool
	bound     bool
	manifest  trialManifest
	tables    map[string][]trialChunk
	dirty     map[string]bool
	remaining map[string]int
	lastSave  time.Time
}

// Rehearse reads both databases. Only this named diagnostic directory has
// checkpoints. Its observations can span restarts and never certify a cutover.
func (e *Engine) Rehearse(ctx context.Context, dir string, resume bool) (*Round, error) {
	if !filepath.IsLocal(filepath.Base(dir)) || filepath.Base(filepath.Dir(dir)) != "rehearsals" || filepath.Clean(dir) == filepath.Clean(e.Home) {
		return nil, errors.New("演练需要独立的子目录")
	}
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return nil, err
	}
	if err := config.Private(parent); err != nil {
		return nil, err
	}
	release, err := lock.AcquireFile(dir+".lock", "只读分块演练")
	if err != nil {
		return nil, err
	}
	defer release()
	if !resume {
		if err := os.Mkdir(dir, 0700); err != nil {
			return nil, fmt.Errorf("创建新演练目录（已有演练可用 --resume）：%w", err)
		}
	}
	if err := config.Private(dir); err != nil {
		return nil, err
	}
	trial := &rehearsal{dir: dir, resume: resume, dirty: make(map[string]bool), tables: make(map[string][]trialChunk), remaining: make(map[string]int),
		manifest: trialManifest{Format: 1, Scope: e.Scope, Reverse: e.Reverse, Rows: e.ChunkRows, Tables: make(map[string]trialIdentity)}, lastSave: time.Now()}
	engine := *e
	engine.Home, engine.trial = dir, trial
	r, err := engine.Run(ctx, Plan)
	if trial.bound && r != nil {
		err = errors.Join(err, writeJSON(filepath.Join(dir, "last-run.json"), r))
	}
	return r, err
}

func (t *rehearsal) checkInventory(items []*item, r *Round) error {
	if r.Failed+r.Created+r.Dropped+r.Rebuilt+r.Renamed != 0 || len(items) == 0 {
		return errors.New("两端表清单或结构有差异，演练无法覆盖全部范围")
	}
	for _, it := range items {
		st := it.st
		if st.SourceID == "" || st.ReplicaID == "" || st.Fingerprint == "" {
			return fmt.Errorf("%s 缺少识别演练断点所需的表对象或结构信息", st.ID())
		}
		t.manifest.Tables[st.ID()] = trialIdentity{st.SourceID, st.ReplicaID, st.Fingerprint}
	}
	path := filepath.Join(t.dir, "rehearsal.json")
	if !t.resume {
		return writeJSON(path, t.manifest)
	}
	var old trialManifest
	found, err := readJSON(path, &old)
	if err != nil {
		return err
	}
	if !found {
		// First connection or catalogue read may have failed before the initial
		// manifest was written. Existing results always require that manifest.
		if _, err := os.Lstat(filepath.Join(t.dir, "chunks")); !os.IsNotExist(err) {
			return errors.New("演练断点存在但范围记录缺失，请改用新名字")
		}
		return writeJSON(path, t.manifest)
	}
	if old.Format != t.manifest.Format || !old.Scope.Equal(t.manifest.Scope) || old.Reverse != t.manifest.Reverse ||
		old.Rows != t.manifest.Rows || len(old.Tables) != len(items) {
		return errors.New("演练范围、方向或分块参数已变，使用新名字重新演练")
	}
	for id, identity := range t.manifest.Tables {
		if old.Tables[id] != identity {
			return fmt.Errorf("%s 的表对象或结构已变，使用新名字重新演练", id)
		}
	}
	return nil
}

func (t *rehearsal) loadTable(it *item) (bool, error) {
	if !t.resume {
		return false, nil
	}
	id := it.st.ID()
	var chunks []trialChunk
	found, err := readJSON(t.path(id), &chunks)
	if err != nil || !found {
		return false, err
	}
	if len(chunks) == 0 {
		return false, fmt.Errorf("%s 的演练断点缺少分块", id)
	}
	it.st.Chunks = make([]Chunk, len(chunks))
	for i, c := range chunks {
		if (c.Hi == nil) != (i == len(chunks)-1) || (c.Result != "" && c.Result != "equal" && c.Result != "different") {
			return false, fmt.Errorf("%s 第 %d 块的演练断点无效", id, i+1)
		}
		it.st.Chunks[i] = Chunk{Hi: c.Hi}
		if c.Result == "" {
			t.remaining[id]++
		}
	}
	t.tables[id] = chunks
	return true, nil
}

func (t *rehearsal) path(id string) string {
	return filepath.Join(t.dir, "chunks", url.PathEscape(id)+".json")
}

func (t *rehearsal) startTable(it *item) error {
	id := it.st.ID()
	chunks := make([]trialChunk, len(it.st.Chunks))
	for i, c := range it.st.Chunks {
		chunks[i].Hi = c.Hi
	}
	t.tables[id] = chunks
	t.remaining[id] = len(chunks)
	return writeJSON(t.path(id), chunks)
}

func (t *rehearsal) done(id string, i int, r *Round) bool {
	switch t.tables[id][i].Result {
	case "equal":
		r.Verified++
	case "different":
		r.Differ++
	default:
		return false
	}
	r.Resumed++
	return true
}

func (t *rehearsal) record(id string, i int, equal bool, r *Round) error {
	if equal {
		t.tables[id][i].Result = "equal"
		r.Verified++
	} else {
		t.tables[id][i].Result = "different"
		r.Differ++
	}
	t.dirty[id] = true
	t.remaining[id]--
	if t.remaining[id] == 0 {
		return t.save(id)
	}
	return nil
}

func (t *rehearsal) save(id string) error {
	if err := writeJSON(t.path(id), t.tables[id]); err != nil {
		return err
	}
	delete(t.dirty, id)
	return nil
}

func (t *rehearsal) flush() error {
	for id := range t.dirty {
		if err := t.save(id); err != nil {
			return err
		}
	}
	t.lastSave = time.Now()
	return nil
}
