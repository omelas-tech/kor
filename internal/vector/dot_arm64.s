#include "textflag.h"

// func dotSDOT(a, b *int8, n int) int32
//
// n must be a positive multiple of 64. The Go assembler has no SDOT mnemonic,
// so the four are encoded by hand: SDOT Vd.4S, Vn.16B, Vm.16B is
// 0x4E809400 | Rm<<16 | Rn<<5 | Rd.
TEXT ·dotSDOT(SB), NOSPLIT, $0-28
	MOVD a+0(FP), R0
	MOVD b+8(FP), R1
	MOVD n+16(FP), R2
	VEOR V16.B16, V16.B16, V16.B16
	VEOR V17.B16, V17.B16, V17.B16
	VEOR V18.B16, V18.B16, V18.B16
	VEOR V19.B16, V19.B16, V19.B16

loop:
	VLD1.P 64(R0), [V0.B16, V1.B16, V2.B16, V3.B16]
	VLD1.P 64(R1), [V4.B16, V5.B16, V6.B16, V7.B16]
	WORD   $0x4E849410 // SDOT V16.4S, V0.16B, V4.16B
	WORD   $0x4E859431 // SDOT V17.4S, V1.16B, V5.16B
	WORD   $0x4E869452 // SDOT V18.4S, V2.16B, V6.16B
	WORD   $0x4E879473 // SDOT V19.4S, V3.16B, V7.16B
	SUBS   $64, R2, R2
	BNE    loop

	VADD  V17.S4, V16.S4, V16.S4
	VADD  V19.S4, V18.S4, V18.S4
	VADD  V18.S4, V16.S4, V16.S4
	VADDV V16.S4, V16
	VMOV  V16.S[0], R3
	MOVW  R3, ret+24(FP)
	RET
