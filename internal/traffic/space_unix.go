//go:build darwin || linux

package traffic

import "golang.org/x/sys/unix"

func checkSpace(name string) error {
	var stat unix.Statfs_t
	if err := unix.Statfs(name, &stat); err != nil {
		return err
	}
	return checkAvailable(uint64(stat.Bavail) * uint64(stat.Bsize))
}
