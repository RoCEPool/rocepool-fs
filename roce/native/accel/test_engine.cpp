#include "engine.hpp"
#include <cassert>
#include <future>
#include <atomic>
#include <iostream>
using namespace rpacc;
using namespace std::chrono_literals;
int main(){
    int dummy;
    Request r{1,Op::read,&dummy,&dummy,4,4,0,0}, b=r;
    b.id=2;
    std::promise<void> gate;
    auto blocked=gate.get_future().share();
    Engine q(2,2,[&](Request x)->ssize_t{
        if(x.id==1) blocked.wait();
        return 4;
    });
    Event out[2];
    Request pair[]={r,b};
    pair[1].buffer_offset=1;
    assert(q.submit(pair,2)==EINVAL);
    pair[1]=b;
    assert(!q.submit(pair,2));
    assert(q.submit(&r,1)==EAGAIN);
    assert(q.finish(out,2,2s)==1 && out[0].req.id==2);
    assert(!q.finish(out,1,100us));
    gate.set_value();
    q.close();
    assert(q.finish(out,2,0us)==1 && out[0].req.id==1);
    assert(!q.finish(out,2,0us) && q.submit(&r,1)==ESHUTDOWN);
    Engine bad(1,2,[](Request x)->ssize_t{if(x.id==2) throw 42; return 3;});
    assert(!bad.submit(pair,2));
    bad.close();
    assert(bad.finish(out,2,0us)==2 && out[0].error==EIO && out[1].error==EIO);
    Engine many(8,31,[](Request){return 4;});
    std::vector<std::thread> producers;
    for(int i=0;i<4;i++) producers.emplace_back([&,i]{
        auto x=r;
        for(int j=0;j<5000;j++){
            x.id=5000*i+j;
            while(many.submit(&x,1)==EAGAIN) std::this_thread::yield();
        }
    });
    std::vector<int> seen(20000);
    for(int i=0;i<20000;){
        auto n=many.finish(out,2,5s);
        assert(n);
        for(size_t j=0;j<n;j++) assert(!seen.at(out[j].req.id)++ && !out[j].error);
        i+=n;
    }
    for(auto& t:producers)t.join();
    std::cout<<"PASS blocked submit, bounds, atomic batch, backpressure, out-of-order, timeout, drain, shutdown, short IO, exception, 20000 concurrent IDs\n";
}
