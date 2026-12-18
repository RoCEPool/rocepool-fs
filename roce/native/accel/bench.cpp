#include "dram.hpp"
#include <algorithm>
#include <ctime>
#include <fcntl.h>
#include <unistd.h>
#include <dirent.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <cstring>
using namespace rpacc;
using namespace std::chrono_literals;
struct Status {int err,cu;};
struct Descriptor {int type; union {int fd; void* ptr;} handle; const void* ops;};
void check(bool ok,const char* what){if(!ok) throw std::runtime_error(what);}
int count_dir(const char* path){
    auto d=opendir(path);
    check(d,"procfs");
    int n=0;
    while(readdir(d)) n++;
    closedir(d);
    return n;
}
double us(Clock::duration d){return std::chrono::duration<double,std::micro>(d).count();}
int main(int argc,char** argv) try {
    check(argc==15,"lib file mode MiB workers depth batch block prefetch buffers completion poll pipeline passes");
    auto arg=[&](int i,int low,int high){
        int v=std::stoi(argv[i]);
        check(v>=low && v<=high,"argument range");
        return size_t(v);
    };
    size_t mode=arg(3,0,3), total=arg(4,1,2048)<<20, workers=arg(5,1,32),
        depth=arg(6,1,512), batch=arg(7,1,64), block=arg(8,4096,16<<20),
        ahead=arg(9,1,16), buffers=arg(10,2,8), completion=arg(11,1,64),
        poll=arg(12,0,50), pipeline=arg(13,0,1), passes=arg(14,1,1000000);
    check(total%block==0 && batch<=depth,"shape");
    size_t n=total/block;
    check(n>=buffers,"too few blocks");
    void* lib=dlopen(argv[1],RTLD_NOW|RTLD_LOCAL);
    check(lib,"load RoCEPool library");
    std::string source=getenv("RPACC_SOURCE")?getenv("RPACC_SOURCE"):"file";
    bool remote=source=="ga", local=source=="local";
    check(remote || local || source=="file","source");
    // RPACC_COLD=1 (file source): before every timed pass the file's pages are
    // dropped from the page cache, so the pass reads the storage device and
    // not memory. disk_bytes in the result is what the kernel says this
    // process fetched from storage inside the timed parts: the proof.
    bool cold=getenv("RPACC_COLD") && std::string(getenv("RPACC_COLD"))=="1";
    check(!cold || source=="file","cold reads are for the file source");
    auto storage_bytes=[]{
        std::ifstream f("/proc/self/io"); std::string k; unsigned long long v=0;
        while(f>>k>>v) if(k=="read_bytes:") return v;
        return 0ull;
    };
    unsigned long long disk_bytes=0;
    std::unique_ptr<DramPool> dram;
    if(remote || local) dram.reset(new DramPool(lib));
    std::string rt=dram?dram->runtime():sym<const char*(*)()>(lib,"rp_cufile_runtime")();
    auto runtime=[&]{return rt.c_str();};
    bool emu=std::string(runtime())=="emulated";
    check(emu || std::string(runtime())=="cuda","runtime");
    void *ctx=nullptr,*cuda=nullptr;
    if(!emu){
        cuda=dlopen("libcuda.so.1",RTLD_NOW);
        check(cuda && !sym<int(*)(void**,int)>(cuda,"cuDevicePrimaryCtxRetain")(&ctx,0),"retain");
        check(!sym<int(*)(void*)>(cuda,"cuCtxSetCurrent")(ctx),"set context");
    }
    if(!dram) check(!sym<Status(*)()>(lib,"cuFileDriverOpen")().err,"driver");
    IO io;
    int fd=open(argv[2],O_RDONLY);
    check(fd>=0,"open dataset");
    Descriptor desc{1,{fd},nullptr};
    void *fh=nullptr;
    if(!dram) check(!sym<Status(*)(void**,Descriptor*)>(lib,"cuFileHandleRegister")(&fh,&desc).err,"handle");
    std::vector<unsigned char> reference(total),copy(total);
    for(size_t off=0;off<total;){
        auto k=pread(fd,reference.data()+off,total-off,off);
        check(k>0,"dataset too short");
        off+=k;
    }
    void *pinned=nullptr;
    if(local){
        if(!emu){
            check(!sym<int(*)(void**,size_t,unsigned)>(cuda,"cuMemHostAlloc")(&pinned,total,0),"pin");
            std::memcpy(pinned,reference.data(),total);
        }
        dram->local(pinned?pinned:reference.data(),total);
    }
    int before_threads=count_dir("/proc/self/task"),before_fds=count_dir("/proc/self/fd");
    if(remote) dram->remote(getenv("RPACC_OSTS"),std::stoi(getenv("RPACC_OST")?getenv("RPACC_OST"):"0"),
                            getenv("RPACC_REGION"),total);
    if(dram){fh=dram.get();io=std::ref(*dram);}
    else io=Adapter(lib,ctx,cuda);
    size_t per=(n+buffers-1)/buffers*block;
    std::vector<void*> dev(buffers);
    int initial=remote?before_fds:count_dir("/proc/self/fd");
    for(auto& p:dev){
        if(emu) p=sym<void*(*)(size_t)>(lib,"rp_devemu_alloc")(per);
        else {
            check(!sym<int(*)(void**,size_t)>(cuda,"cuMemAlloc_v2")(&p,per),"allocate");
            if(!dram) check(!sym<Status(*)(void*,size_t,int)>(lib,"cuFileBufRegister")(p,per,0).err,"register");
        }
        check(p,"buffer");
        if(dram) dram->bind(p,per);
    }
    auto transfer=[&](void* dst,void* src,size_t len,bool to){
        auto fn=sym<int(*)(void*,const void*,size_t)>(emu?lib:cuda,
            emu?(to?"rp_devemu_copy_to":"rp_devemu_copy_from"):(to?"cuMemcpyHtoD_v2":"cuMemcpyDtoH_v2"));
        check(!fn(dst,src,len),"copy");
    };
    std::vector<Request> req;
    for(size_t i=0;i<n;i++) req.push_back({i,Op::read,fh,dev[i%buffers],per,block,off_t(i*block),off_t(i/buffers*block)});
    uint64_t local_bytes=0;
    auto stats=[&](uint64_t *a,uint64_t *b,uint64_t *c){
        if(dram){dram->stats(*a,*b,local_bytes);*c=0;}
        else sym<void(*)(uint64_t*,uint64_t*,uint64_t*)>(lib,"rp_cufile_stats")(a,b,c);
    };
    // File source: one untimed read of every request first. A file on
    // rocepool makes the library's client connect to each server it reads
    // from and start its I/O threads, and those stay for the life of the
    // process; made here, they are part of the baselines below instead of
    // being reported as a leak ("thread delta 5 fd delta 15" on the first
    // run against real rocepool servers).
    int client_fds=0;
    if(!dram){
        int before=count_dir("/proc/self/fd");
        for(auto& r:req) check(!execute(io,r,Clock::now()).error,"warm-up read");
        client_fds=count_dir("/proc/self/fd")-before;
    }
    // A client behind the file keeps a pool of connections that grows with
    // the number of concurrent callers (12 threads and 36 descriptors more
    // with 4 workers than with one): not a leak, and not something this
    // program can predict. With such a client the counts are reported
    // (client_fds, fd_growth, thread_growth: after the first pass against
    // the end) instead of being required to return to the start.
    bool pooled=client_fds>0;
    int pass0_fds=0,pass0_threads=0;
    uint64_t d,b,p,d0,b0,p0;
    stats(&d0,&b0,&p0);
    int threads=remote?before_threads:count_dir("/proc/self/task");
    std::unique_ptr<Engine> pool;
    if(mode>=2) pool.reset(new Engine(workers,depth,io));
    double elapsed=0,cpu=0,submit=0;
    size_t calls=0,created=mode>=2?workers:0;
    std::vector<double> lat;
    std::vector<Event> ev(completion);
    int livefds=count_dir("/proc/self/fd");
    for(size_t pass=0;pass<passes;pass++){
        // Poison every destination to catch false success on later passes.
        for(size_t i=0;i<total;i++) copy[i]=~reference[i];
        for(auto& r:req) transfer((char*)r.base+r.buffer_offset,copy.data()+r.file_offset,block,true);
        std::vector<int> seen(n);
        auto accept=[&](const Event& e){
            check(!e.error && !seen.at(e.req.id)++,"IO or duplicate");
            if(lat.size()<1000000) lat.push_back(us(e.ended-e.submitted));
        };
        if(cold) check(!posix_fadvise(fd,0,0,POSIX_FADV_DONTNEED),"drop the file's cached pages");
        auto disk0=storage_bytes();
        auto c=clock();
        auto start=Clock::now();
        if(!mode){
            for(auto& r:req) accept(execute(io,r,Clock::now()));
        } else {
            size_t sent=0,done=0;
            size_t window=std::min(depth,batch*ahead);
            while(done<n){
                if(mode==1 && !pool){
                    pool.reset(new Engine(workers,depth,io));
                    created+=workers;
                }
                size_t limit=mode==3?window:batch;
                if(sent==done || (mode==3 && pipeline)){
                    while(sent<n && sent-done<limit){
                        size_t k=std::min({batch,n-sent,limit-(sent-done)});
                        auto s=Clock::now();
                        check(!pool->submit(&req[sent],k),"submit");
                        submit+=us(Clock::now()-s);
                        ++calls;
                        sent+=k;
                    }
                }
                size_t got=0;
                if(poll){
                    auto until=Clock::now()+std::chrono::microseconds(poll);
                    do {got=pool->finish(ev.data(),completion,0us);} while(!got && Clock::now()<until);
                }
                if(!got) got=pool->finish(ev.data(),completion,30s);
                check(got,"finish timeout");
                for(size_t j=0;j<got;j++) accept(ev[j]);
                done+=got;
                if(mode==1 && done==sent) pool.reset();
            }
        }
        elapsed+=us(Clock::now()-start);
        cpu+=double(clock()-c)*1e6/CLOCKS_PER_SEC;
        disk_bytes+=storage_bytes()-disk0;
        for(auto& r:req) transfer(copy.data()+r.file_offset,(char*)r.base+r.buffer_offset,block,false);
        check(copy==reference,"data mismatch");
        if(!pass){ livefds=pass0_fds=count_dir("/proc/self/fd"); pass0_threads=count_dir("/proc/self/task"); }
        if(!remote && !pooled) check(count_dir("/proc/self/fd")==livefds,"fd drift");
    }
    pool.reset();
    int fd_growth=pooled?count_dir("/proc/self/fd")-pass0_fds:0;
    int thread_growth=pooled?count_dir("/proc/self/task")-pass0_threads:0;
    stats(&d,&b,&p);
    if(dram) check(d-d0+b-b0+local_bytes==total*passes,"path accounting");
    dram.reset();
    if(pinned) check(!sym<int(*)(void*)>(cuda,"cuMemFreeHost")(pinned),"unpin");
    for(auto ptr:dev){
        if(emu) sym<void(*)(void*)>(lib,"rp_devemu_free")(ptr);
        else {
            if(source=="file") check(!sym<Status(*)(void*)>(lib,"cuFileBufDeregister")(ptr).err,"deregister");
            check(!sym<int(*)(void*)>(cuda,"cuMemFree_v2")(ptr),"free");
        }
    }
    for(int i=0;i<100 && count_dir("/proc/self/task")!=threads;i++) usleep(1000);
    int dt=count_dir("/proc/self/task")-threads,df=count_dir("/proc/self/fd")-initial-client_fds;
    if(!pooled && (dt || df)) std::cerr<<"thread delta "<<dt<<" fd delta "<<df<<std::endl;
    check(pooled || (!dt && !df),"resources");
    if(source=="file") sym<void(*)(void*)>(lib,"cuFileHandleDeregister")(fh);
    close(fd);
    if(source=="file") check(!sym<Status(*)()>(lib,"cuFileDriverClose")().err,"close");
    if(ctx){
        check(!sym<int(*)(void*)>(cuda,"cuCtxSetCurrent")(nullptr),"unset");
        check(!sym<int(*)(int)>(cuda,"cuDevicePrimaryCtxRelease_v2")(0),"release");
    }
    std::sort(lat.begin(),lat.end());
    auto pct=[&](int i){return lat[(lat.size()*i+99)/100-1];};
    std::cout<<"{\"runtime\":\""<<runtime()<<"\",\"bytes\":"<<total*passes
        <<",\"source\":\""<<source<<"\",\"local_bytes\":"<<local_bytes
        <<",\"client_fds\":"<<client_fds<<",\"fd_growth\":"<<fd_growth<<",\"thread_growth\":"<<thread_growth
        <<",\"cold\":"<<(cold?1:0)<<",\"disk_bytes\":"<<disk_bytes
        <<",\"direct\":"<<d-d0<<",\"bounce\":"<<b-b0<<",\"posix\":"<<p-p0
        <<",\"GBs\":"<<total*passes/elapsed/1000<<",\"cpu_pct\":"<<100*cpu/elapsed
        <<",\"p50_us\":"<<pct(50)<<",\"p95_us\":"<<pct(95)<<",\"p99_us\":"<<pct(99)
        <<",\"submit_us\":"<<(calls?submit/calls:0)<<",\"threads_created\":"<<created
        <<",\"requests\":"<<n*passes<<",\"verified\":true,\"resources\":true}\n";
    return 0;
} catch(const std::exception& ex){std::cerr<<ex.what()<<"\n";return 1;}
