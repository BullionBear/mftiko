//go:build !linux

package md

import "time"

func threadCPU() time.Duration { return 0 }
