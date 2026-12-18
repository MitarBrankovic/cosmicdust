//go:build !linux

package admission

// FreeBytes is unknown off Linux: the disk limit does not apply.
func FreeBytes(string) int64 { return -1 }
