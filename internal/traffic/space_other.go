//go:build !darwin && !linux

package traffic

// The logical queue budget is enforced on all platforms.
func checkSpace(string) error { return nil }
