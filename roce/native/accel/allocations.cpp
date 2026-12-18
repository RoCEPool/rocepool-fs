// Link separately, never with sanitizers. Count live ordinary C++ allocations.
#include "engine.hpp"
#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
static std::atomic<long> live{0};
void* operator new(std::size_t n){
    if(void* p=std::malloc(n?n:1)){++live;return p;}
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept {
    if(p){--live;std::free(p);}
}
void operator delete(void* p,std::size_t) noexcept {::operator delete(p);}
int main(){
    int dummy=0;
    auto start=live.load();
    for(int pass=0;pass<100;pass++){
        rpacc::Engine q(4,16,[](const rpacc::Request&){return 4;});
        rpacc::Request req{1,rpacc::Op::read,&dummy,&dummy,4,4,0,0};
        for(int j=0;j<16;j++) assert(!q.submit(&req,1));
        q.close();
        rpacc::Event events[16];
        assert(q.finish(events,16,std::chrono::microseconds(0))==16);
    }
    std::printf("100 engine lifecycles: ordinary C++ live allocation delta %ld\n",live.load()-start);
    assert(live.load()==start);
}
