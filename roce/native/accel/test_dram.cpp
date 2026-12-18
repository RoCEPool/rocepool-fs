#include "dram.hpp"
#include <cassert>
#include <iostream>
using namespace rpacc;
int main(int argc,char**argv){
    assert(argc==2);
    auto lib=dlopen("./ga_soft.so",RTLD_NOW);
    assert(lib);
    auto alloc=sym<decltype(&rp_devemu_alloc)>(lib,"rp_devemu_alloc");
    auto release=sym<decltype(&rp_devemu_free)>(lib,"rp_devemu_free");
    auto copy=sym<decltype(&rp_devemu_copy_from)>(lib,"rp_devemu_copy_from");
    auto p=alloc(8192);
    assert(p);
    {
        DramPool a(lib),b(lib);
        a.remote(argv[1],0,"weights",4096);
        b.remote(argv[1],1,"weights",4096);
        a.bind(p,8192);
        b.bind(p,8192);
        Engine q(4,8,[&](const Request& r){return r.handle==&a?a(r):b(r);});
        Request r{0,Op::read,&a,p,8192,4096,0,0};
        Request batch[8];
        for(unsigned i=0;i<8;i++){batch[i]=r;batch[i].id=i;}
        batch[1].handle=&b;
        batch[1].buffer_offset=4096;
        batch[2].op=Op::write;
        batch[3].file_offset=1;
        batch[4].capacity=8193;
        batch[5].handle=lib;
        batch[6].file_offset=INT64_MAX-4096;
        batch[7].base=lib;
        assert(!q.submit(batch,8));
        q.close();
        Event ev[8];
        assert(q.finish(ev,8,std::chrono::seconds(1))==8);
        for(auto& e:ev) assert(e.error==(e.req.id<2?0:EINVAL));
        unsigned char buf[8192];
        assert(!copy(buf,p,sizeof(buf)));
        for(int i=0;i<8192;i++) assert(buf[i]==(i<4096?41:73));
        for(auto x:{&a,&b}){
            uint64_t d,rpc,local;
            x->stats(d,rpc,local);
            assert(d==4096 && !rpc && !local);
        }
    }
    release(p);
    std::cout<<"PASS two OSTs, mixed batch, offset isolation, write refusal, range, handle and target checks\n";
}
