package mirror

import (
	"bytes"
	"context"
)

// 驱动在调用逐行回调前已经读入整行。含大对象的表可能返回任意宽的行，
// 先独占本轮载荷预算，再发查询。摘要查询不使用这个预算。
func (w *worker) withPayload(ctx context.Context, t *Table, read func() error) error {
	reserve := int64(maxBatchBytes)
	if t.hasLOB() {
		reserve = w.payload.Size()
	}
	if err := w.payload.Take(ctx, reserve); err != nil {
		return err
	}
	defer w.payload.Give(reserve)
	return read()
}

func copyBatches(read func(func([][]byte) error) error, write func([][][]byte, int64) error) error {
	var batch [][][]byte
	var size, used int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := write(batch, size)
		batch, size, used = nil, 0, 0
		return err
	}
	err := read(func(row [][]byte) error {
		var data int64
		for _, v := range row {
			data += int64(len(v))
		}
		// 每行和每列各有一个切片头，即使值为空也占内存。
		weight := data + 24*int64(1+len(row))
		if used+weight > maxBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		if weight >= maxBatchBytes {
			// 驱动字节在回调返回前有效，在这里直接写入并提交。
			return write([][][]byte{row}, data)
		}
		kept := make([][]byte, len(row))
		for i, v := range row {
			kept[i] = bytes.Clone(v)
		}
		batch = append(batch, kept)
		size += data
		used += weight
		if len(batch) == maxBatchRows {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}
