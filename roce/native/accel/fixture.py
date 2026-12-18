"""Private loopback OST fixture. Never allocates on an external server."""
import ctypes as c, sys, os
from pathlib import Path
os.environ['ROCEPOOL_OST_GA_MIB']='128'
lib=c.CDLL('./ga_soft.so')
P,S,U,I,B=c.c_void_p,c.c_size_t,c.c_uint64,c.c_int,c.c_char_p
def bind(name,result,*args):
    fn=getattr(lib,name)
    fn.restype,fn.argtypes=result,args
    return fn
def ok(rc):
    if rc: raise RuntimeError(rc)
server=bind('rocepool_native_start',P,I,B,S)(1,b'127.0.0.1:0',4<<20)
if not server: raise RuntimeError('start')
addr=c.create_string_buffer(256)
ok(bind('rocepool_native_local_address',I,P,B,S)(server,addr,len(addr)))
ga=bind('rpga_open',P,B)(addr.value)
data=Path(sys.argv[1]).read_bytes()
base=U()
ok(bind('rpga_alloc',I,P,I,B,U,I,P)(ga,0,b'weights',len(data),1,c.byref(base)))
mem=bind('rpga_register_host',P,P,P,S)(ga,data,len(data))
if not mem: raise RuntimeError('register')
write=bind('rpga_write',I,P,U,P,S,S)
for off in range(0,len(data),1<<20):
    ok(write(ga,base.value+off,mem,off,min(1<<20,len(data)-off)))
bind('rpga_deregister',None,P)(mem)
print(addr.value.decode(),flush=True)
sys.stdin.readline()
ok(bind('rpga_free',I,P,U)(ga,base))
bind('rpga_close',None,P)(ga)
bind('rocepool_native_stop',None,P)(server)
