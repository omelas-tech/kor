package vector

// blockSize is the granularity of the SIMD kernels. Code rows are padded with
// zeros to a multiple of it, which leaves every dot product unchanged.
const blockSize = 64

// dot is the int8 inner product used by the scan, chosen once at start-up from
// what the CPU supports. Both slices must have the same length, a positive
// multiple of blockSize, and hold values in [-127, 127].
var dot = dotGeneric

var kernelName = "generic"

// Kernel names the int8 kernel in use, for logs and benchmarks.
func Kernel() string { return kernelName }

func dotGeneric(a, b []int8) int32 {
	b = b[:len(a)]
	var s int32
	for i, x := range a {
		s += int32(x) * int32(b[i])
	}
	return s
}
