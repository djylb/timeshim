#include "textflag.h"

TEXT libc_clock_gettime_trampoline<>(SB),NOSPLIT,$0-0
	JMP	libc_clock_gettime(SB)

GLOBL	·clockGettimeAddr(SB), RODATA, $8
DATA	·clockGettimeAddr(SB)/8, $libc_clock_gettime_trampoline<>(SB)
