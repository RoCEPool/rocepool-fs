#pragma once
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>
#include <algorithm>
#include <cerrno>
#include <sys/types.h>

namespace rpacc {
using Clock = std::chrono::steady_clock;
enum class Op { read, write };
struct Request {
    uint64_t id;
    Op op;
    void *handle, *base;
    size_t capacity, bytes;
    off_t file_offset, buffer_offset;
};
struct Event {
    Request req;
    ssize_t bytes;
    int error;
    Clock::time_point submitted, started, ended;
};
using IO = std::function<ssize_t(const Request&)>;
inline bool valid(const Request& r) {
    return (r.op==Op::read || r.op==Op::write) && r.handle && r.base &&
        r.file_offset>=0 && r.buffer_offset>=0 && r.bytes &&
        r.bytes<=size_t(INT64_MAX-r.file_offset) && r.bytes<=r.capacity &&
        size_t(r.buffer_offset)<=r.capacity-r.bytes &&
        uintptr_t(r.base)<=UINTPTR_MAX-r.capacity;
}
inline Event execute(const IO& io, Request r, Clock::time_point t) noexcept {
    Event e{r,-1,0,t,Clock::now(),{}};
    errno=0;
    try {
        e.bytes=io(r);
        if(e.bytes<0) e.error=errno?errno:EIO;
        else if(size_t(e.bytes)!=r.bytes) e.error=EIO;
    } catch(...) { e.error=EIO; }
    e.ended=Clock::now();
    return e;
}
// Both rings share one credit budget. Credits return only on finish.
class Engine {
    std::mutex m;
    std::condition_variable work, ready;
    std::vector<Event> sq,cq;
    std::vector<std::thread> threads;
    size_t head=0, queued=0, first=0, completed=0, outstanding=0;
    bool stopping=false;
    IO io;
    void loop() {
        std::unique_lock<std::mutex> l(m);
        for(;;) {
            work.wait(l,[&]{return stopping || queued;});
            if(!queued) return;
            auto job=sq[head];
            head=(head+1)%sq.size();
            --queued;
            l.unlock();
            auto result=execute(io,job.req,job.submitted);
            l.lock();
            cq[(first+completed)%cq.size()]=result;
            ++completed;
            ready.notify_all();
        }
    }
public:
    Engine(size_t workers,size_t depth,IO fn):sq(depth),cq(depth),io(std::move(fn)) {
        if(!workers || !depth || !io) throw std::invalid_argument("engine");
        threads.reserve(workers);
        try {
            for(size_t i=0;i<workers;i++) threads.emplace_back([this]{loop();});
        } catch(...) { close(); throw; }
    }
    // All or none. The caller retains handles and data until completion.
    int submit(const Request* r,size_t n) {
        std::lock_guard<std::mutex> l(m);
        if(stopping) return ESHUTDOWN;
        if(!r || !n || n>sq.size()) return EINVAL;
        if(n>sq.size()-outstanding) return EAGAIN;
        for(size_t i=0;i<n;i++) if(!valid(r[i])) return EINVAL;
        auto t=Clock::now();
        for(size_t i=0;i<n;i++) {
            sq[(head+queued)%sq.size()]={r[i],0,0,t,{},{}};
            ++queued;
        }
        outstanding+=n;
        if(n==1) work.notify_one(); else work.notify_all();
        return 0;
    }
    // A timeout never releases the buffer or cancels a request.
    size_t finish(Event* out,size_t cap,std::chrono::microseconds timeout) {
        if(!out || !cap) throw std::invalid_argument("finish");
        std::unique_lock<std::mutex> l(m);
        if(!completed && timeout.count()>0)
            ready.wait_for(l,timeout,[&]{return completed || (stopping && !outstanding);});
        size_t n=std::min(cap,completed);
        for(size_t i=0;i<n;i++) {
            out[i]=cq[first];
            first=(first+1)%cq.size();
        }
        completed-=n;
        outstanding-=n;
        if(stopping && !outstanding) ready.notify_all();
        return n;
    }
    // Single lifecycle owner. Drain accepted I/O; finish remains usable.
    void close() {
        { std::lock_guard<std::mutex> l(m); stopping=true; }
        work.notify_all();
        ready.notify_all();
        for(auto& t:threads) if(t.joinable()) t.join();
    }
    ~Engine(){close();}
};
}
