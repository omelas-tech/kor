package vector

import "golang.org/x/sys/cpu"

//go:noescape
func dotAVX2(a, b *int8, n int) int32

func init() {
	if cpu.X86.HasAVX2 {
		dot = func(a, b []int8) int32 { return dotAVX2(&a[0], &b[0], len(a)) }
		kernelName = "avx2"
	}
}
