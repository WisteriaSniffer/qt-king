package backup

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

// Probe the actual archive directory before spending the CE snapshot or
// changing a tenant parameter. An ordinary read-only plan creates no files.
func checkNewVerityArchive(path string) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".qt-verity-check-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Close(); err != nil {
		return err
	}
	f, err = os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = enableVerity(f); err != nil {
		return err
	}
	_, err = verityDigest(f)
	return err
}

// VerifyImmutable reopens the current path and asks the kernel for the digest
// of this read-only inode. A missing feature or an unsealed copy is a cache miss.
func VerifyImmutable(path, expected string) (VerifiedFile, error) {
	var empty VerifiedFile
	raw, err := hex.DecodeString(expected)
	if err != nil || len(raw) != 32 {
		return empty, errors.New("已核验归档的 fs-verity 摘要无效")
	}
	f, err := os.Open(path)
	if err != nil {
		return empty, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return empty, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return empty, errors.New("归档须为私有普通文件")
	}
	digest, err := verityDigest(f)
	if err != nil {
		return empty, err
	}
	if digest != expected {
		return empty, errors.New("文件系统的 fs-verity 摘要与已核验归档不同")
	}
	return VerifiedFile{info}, nil
}
