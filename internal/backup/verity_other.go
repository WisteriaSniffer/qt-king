//go:build !linux || (!amd64 && !arm64)

package backup

import (
	"errors"
	"os"
)

func enableVerity(*os.File) error { return errors.New("当前系统不支持归档 fs-verity") }
func verityDigest(*os.File) (string, error) {
	return "", errors.New("当前系统不支持读取 fs-verity 摘要")
}
