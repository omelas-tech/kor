#include "textflag.h"

// func dotAVX2(a, b *int8, n int) int32
//
// n must be a positive multiple of 64, and neither input may contain -128.
//
// VPMADDUBSW multiplies unsigned by signed bytes, so the sign of a moves onto
// b first: |a| * (b * sign(a)) == a * b. It then adds adjacent products into
// int16 with saturation. Codes are limited to [-127, 127], so the largest pair
// is 2 * 127 * 127 = 32258 and never saturates.
TEXT ·dotAVX2(SB), NOSPLIT, $0-28
	MOVQ a+0(FP), SI
	MOVQ b+8(FP), DI
	MOVQ n+16(FP), CX
	VPXOR Y8, Y8, Y8
	VPXOR Y9, Y9, Y9
	VPCMPEQW Y7, Y7, Y7
	VPSRLW $15, Y7, Y7 // sixteen int16 ones

loop:
	VMOVDQU (SI), Y0
	VMOVDQU 32(SI), Y1
	VMOVDQU (DI), Y2
	VMOVDQU 32(DI), Y3
	VPABSB Y0, Y4
	VPABSB Y1, Y5
	VPSIGNB Y0, Y2, Y2
	VPSIGNB Y1, Y3, Y3
	VPMADDUBSW Y2, Y4, Y4
	VPMADDUBSW Y3, Y5, Y5
	VPMADDWD Y7, Y4, Y4
	VPMADDWD Y7, Y5, Y5
	VPADDD Y4, Y8, Y8
	VPADDD Y5, Y9, Y9
	ADDQ $64, SI
	ADDQ $64, DI
	SUBQ $64, CX
	JNZ loop

	VPADDD Y9, Y8, Y8
	VEXTRACTI128 $1, Y8, X1
	VPADDD X1, X8, X0
	VPSHUFD $0x4E, X0, X1
	VPADDD X1, X0, X0
	VPSHUFD $0xB1, X0, X1
	VPADDD X1, X0, X0
	VMOVD X0, AX
	MOVL AX, ret+24(FP)
	VZEROUPPER
	RET
