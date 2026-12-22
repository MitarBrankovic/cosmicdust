package admission

import "syscall"

// FreeBytes is the space an unprivileged writer may still use on the disk
// that holds dir; -1 when it cannot be read.
func FreeBytes(dir string) int64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return -1
	}
	return int64(st.Bavail) * int64(st.Bsize) // Bsize is not int64 on every architecture
}
