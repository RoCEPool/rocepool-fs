#include "adapter.hpp"
#include <cassert>
#include <cstdio>
#include <iostream>
using namespace rpacc;
struct Status {int err,cu;};
struct Desc {int type; union {int fd; void* ptr;} handle; const void* ops;};
int main(){
    void* lib=dlopen("./emu.so",RTLD_NOW);
    assert(lib);
    FILE* file=tmpfile();
    assert(file);
    void* handle=nullptr;
    Desc d{1,{fileno(file)},nullptr};
    auto reg=sym<Status(*)(void**,Desc*)>(lib,"cuFileHandleRegister");
    assert(!reg(&handle,&d).err);
    auto p=sym<void*(*)(size_t)>(lib,"rp_devemu_alloc")(8192);
    assert(p);
    auto to=sym<int(*)(void*,const void*,size_t)>(lib,"rp_devemu_copy_to");
    auto from=sym<int(*)(void*,const void*,size_t)>(lib,"rp_devemu_copy_from");
    std::vector<unsigned char> data(4096,73),out(4096);
    assert(!to(p,data.data(),4096));
    Engine pool(2,2,Adapter(lib));
    Request r{1,Op::write,handle,p,8192,4096,127,0};
    Event e;
    auto run=[&]{
        assert(!pool.submit(&r,1));
        assert(pool.finish(&e,1,std::chrono::seconds(5))==1);
    };
    run();
    assert(!e.error);
    r.op=Op::read;
    r.buffer_offset=4096;
    run();
    assert(!e.error && !from(out.data(),(char*)p+4096,4096) && data==out);
    r.file_offset+=1;
    run();
    assert(e.error==EIO && e.bytes==4095);
    pool.close();
    sym<void(*)(void*)>(lib,"rp_devemu_free")(p);
    sym<void(*)(void*)>(lib,"cuFileHandleDeregister")(handle);
    fclose(file);
    std::cout<<"PASS async write, offset read, byte comparison, EOF\n";
}
