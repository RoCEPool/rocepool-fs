#pragma once
#include "adapter.hpp"
#include "../rocepool_ga.h"
extern "C" {
#include "../rocepool_devmem.h"
}
#include <atomic>
#include <cstring>
#include <unordered_map>
#include <string>
#include <system_error>

namespace rpacc {
// One immutable source and its registered destinations. Bind before submit.
// Caller owns device allocations and must drain the Engine before destruction.
class DramPool {
    struct Target {size_t capacity; rpga_mem_t *mr;};
    void *lib;
    const rp_devrt_t *rt;
    rpga_t *ga=nullptr;
    rpga_addr_t address=0;
    uint64_t size=0;
    const unsigned char *host=nullptr;
    std::unordered_map<void*,Target> targets;
    std::atomic<uint64_t> copied{0};
    decltype(&rpga_read) read_fn=nullptr;
    decltype(&rpga_close) close_fn=nullptr;
    decltype(&rpga_deregister) dereg=nullptr;
    decltype(&rpga_stats) counters=nullptr;
public:
    explicit DramPool(void *library):lib(library),
        rt(sym<decltype(&rp_devrt_get)>(lib,"rp_devrt_get")()) {
        if(!rt) throw std::runtime_error("no device runtime");
    }
    DramPool(const DramPool&)=delete;
    DramPool& operator=(const DramPool&)=delete;
    const char *runtime() const {return rt->name;}
    // Borrow local DRAM. Keep the range immutable until the engine drains.
    void local(const void *base,size_t len){
        if(!base || !len || size || uintptr_t(base)>UINTPTR_MAX-len)
            throw std::invalid_argument("local range");
        host=static_cast<const unsigned char*>(base);
        size=len;
    }
    // Read only. Never allocate, mutate or free the remote region.
    void remote(const char *osts,int ost,const char *name,uint64_t required){
        if(size || !osts || !*osts || !name || !*name || !required ||
           ost<0 || ost>255 || std::strstr(osts,"exiom://"))
            throw std::invalid_argument("OST DRAM source");
        read_fn=sym<decltype(read_fn)>(lib,"rpga_read");
        close_fn=sym<decltype(close_fn)>(lib,"rpga_close");
        dereg=sym<decltype(dereg)>(lib,"rpga_deregister");
        counters=sym<decltype(counters)>(lib,"rpga_stats");
        auto lookup=sym<decltype(&rpga_lookup)>(lib,"rpga_lookup");
        auto g=sym<decltype(&rpga_open)>(lib,"rpga_open")(osts);
        if(!g) throw std::runtime_error("rpga_open");
        uint64_t actual=0;
        int rc=lookup(g,ost,name,&address,&actual);
        if(rc || RPGA_OST(address)!=ost || !RPGA_REGION(address) ||
           RPGA_OFFSET(address) || actual<required || actual>(1ULL<<40)){
            close_fn(g);
            throw std::runtime_error("lookup or region bounds: "+std::to_string(rc));
        }
        ga=g;
        size=required;
    }
    void bind(void *base,size_t len){
        if(!size || !base || !len || targets.count(base))
            throw std::invalid_argument("target");
        auto it=targets.emplace(base,Target{len,nullptr}).first;
        if(ga){
            auto m=sym<decltype(&rpga_register_dev)>(lib,"rpga_register_dev")(ga,base,len);
            if(!m){targets.erase(it);throw std::runtime_error("device registration");}
            it->second.mr=m;
        } else {
            void *start=nullptr;
            size_t bytes=0;
            int dev=0,fd=-1;
            uint64_t off=0;
            auto release=sym<decltype(&rp_devrt_close_fd)>(lib,"rp_devrt_close_fd");
            int rc=rt->info(base,&start,&bytes,&dev,&fd,&off);
            release(fd);
            if(rc || start!=base || len>bytes){
                targets.erase(it);
                throw std::runtime_error("device bounds");
            }
        }
    }
    ssize_t operator()(const Request& r){
        const auto& table=targets;
        auto it=table.find(r.base);
        if(!valid(r) || r.handle!=this || r.op!=Op::read || it==table.end() ||
           r.capacity>it->second.capacity || uint64_t(r.file_offset)>size ||
           r.bytes>size-uint64_t(r.file_offset)){
            errno=EINVAL;return -1;
        }
        int rc;
        if(ga) rc=read_fn(ga,address+uint64_t(r.file_offset),it->second.mr,r.buffer_offset,r.bytes);
        else {
            rc=rt->ops.to_dev(static_cast<unsigned char*>(r.base)+r.buffer_offset,
                              host+r.file_offset,r.bytes,rt->ops.ctx);
            if(!rc) copied.fetch_add(r.bytes,std::memory_order_relaxed);
        }
        if(rc){errno=rc<0?-rc:EIO;return -1;}
        return ssize_t(r.bytes);
    }
    void stats(uint64_t& direct,uint64_t& rpc,uint64_t& local_bytes) const {
        direct=rpc=0;
        local_bytes=copied.load();
        if(ga) counters(ga,&direct,&rpc,nullptr,nullptr,nullptr);
    }
    ~DramPool(){
        if(ga){
            for(auto& item:targets) if(item.second.mr) dereg(item.second.mr);
            close_fn(ga);
        }
    }
};
}
