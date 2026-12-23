package vector

import (
	"runtime"

	"golang.org/x/sys/cpu"
)

//go:noescape
func dotSDOT(a, b *int8, n int) int32

func init() {
	// macOS does not expose the feature registers x/sys reads, but every
	// Apple arm64 core has the dot-product extension.
	if cpu.ARM64.HasASIMDDP || runtime.GOOS == "darwin" {
		dot = func(a, b []int8) int32 { return dotSDOT(&a[0], &b[0], len(a)) }
		kernelName = "sdot"
	}
}
