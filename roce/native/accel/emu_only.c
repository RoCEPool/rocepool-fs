// Link only the original local fallback. Abort if any network path is reached.
#include <stdlib.h>
#include <stdint.h>
char cfg[65536];
void fs_dev_stats(uint64_t *d,uint64_t *b){*d=*b=0;}
#define TRAP(x) void x(void){abort();}
TRAP(ac_del)
TRAP(fs_dev_why)
TRAP(fs_dev_why_set)
TRAP(fs_read_dev)
TRAP(fs_write_dev)
TRAP(roce_last_error)
TRAP(roce_mem_register_device)
TRAP(roce_mem_release)
TRAP(rpfs_init)
