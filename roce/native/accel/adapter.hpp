#pragma once
#include "engine.hpp"
#include <dlfcn.h>
namespace rpacc {
template<class T> T sym(void *lib,const char *name) {
    auto p=dlsym(lib,name);
    if(!p) throw std::runtime_error(name);
    return reinterpret_cast<T>(p);
}
// Bind to RoCEPool's exported ABI, with the caller's primary context.
struct Adapter {
    using Read=ssize_t(*)(void*,void*,size_t,off_t,off_t);
    using Write=ssize_t(*)(void*,const void*,size_t,off_t,off_t);
    Read rd;
    Write wr;
    void *ctx;
    int (*push)(void*)=nullptr;
    int (*pop)(void**)=nullptr;
    Adapter(void *lib,void *context=nullptr,void *cuda=nullptr):
        rd(sym<Read>(lib,"cuFileRead")),wr(sym<Write>(lib,"cuFileWrite")),ctx(context) {
        if(ctx) {
            push=sym<decltype(push)>(cuda,"cuCtxPushCurrent_v2");
            pop=sym<decltype(pop)>(cuda,"cuCtxPopCurrent_v2");
        }
    }
    ssize_t operator()(const Request& r) const {
        if(ctx && push(ctx)) {errno=EIO; return -1;}
        auto n=r.op==Op::read ? rd(r.handle,r.base,r.bytes,r.file_offset,r.buffer_offset)
                              : wr(r.handle,r.base,r.bytes,r.file_offset,r.buffer_offset);
        int saved=errno;
        void *old=nullptr;
        if(ctx && (pop(&old) || old!=ctx)) {errno=EIO; return -1;}
        errno=saved;
        return n;
    }
};
}
