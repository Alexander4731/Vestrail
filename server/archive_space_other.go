//go:build !windows && !linux && !darwin

package server

import "math"

func archiveDiskAvailable(string) (uint64, error) {
	return math.MaxUint64, nil
}
