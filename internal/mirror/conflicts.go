package mirror

import (
	"context"
	"encoding/gob"
	"io"
	"os"
)

// 第一遍扫描结束前不能清理冲突行。主键分批写入匿名临时文件，
// 关闭或进程退出即回收；重试始终从两端重新读取。
type conflictKeys struct {
	file *os.File
	out  *gob.Encoder
}

func (c *conflictKeys) add(dir string, key int, rows [][][]byte) error {
	if c.file == nil {
		f, err := os.CreateTemp(dir, ".conflict-*")
		if err != nil {
			return err
		}
		if err := os.Remove(f.Name()); err != nil {
			f.Close()
			return err
		}
		c.file, c.out = f, gob.NewEncoder(f)
	}
	for len(rows) > 0 {
		n := min(len(rows), deleteKeys)
		keys := make([]string, n)
		for i, row := range rows[:n] {
			keys[i] = string(row[key])
		}
		if err := c.out.Encode(keys); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

func (c *conflictKeys) each(ctx context.Context, visit func([]string) error) error {
	if _, err := c.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	in := gob.NewDecoder(c.file)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var keys []string
		if err := in.Decode(&keys); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := visit(keys); err != nil {
			return err
		}
	}
}

func (c *conflictKeys) close() {
	if c.file != nil {
		c.file.Close()
		*c = conflictKeys{}
	}
}
