//go:build !darwin && !linux

package backup

import "os"

// Unsupported build targets retain the portable descriptor, size, mode and
// modification-time checks. The management servers use Linux.
func sameChangeTime(a, b os.FileInfo) bool { return true }
