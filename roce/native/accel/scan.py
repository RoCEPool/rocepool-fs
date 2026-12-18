"""Bounded coordinate sweep with paired, independent validation."""
import argparse, csv, hashlib, json, os, platform, statistics as st
import subprocess, time, uuid, tempfile, fcntl
from pathlib import Path

GRID = dict(workers=[1,2,4,8,16,32], depth=[16,32,64,128,256,512],
            batch=[1,2,4,8,16,32,64], block=[4096,16384,65536,262144,1048576,4194304,16777216],
            prefetch=[1,2,4,8,16], buffers=[2,4,8], completion=[1,4,8,16,32,64],
            poll=[0,5,10,25,50], pipeline=[0,1])
BASE = dict(zip(GRID,[4,64,8,262144,4,4,8,0,1]))

def source_revision():
    # The commit the measured sources came from: part of the profile key, so
    # a profile is never reused across source changes. A tree with local
    # changes, or one that is not a git checkout, says so.
    here=Path(__file__).resolve().parent
    try:
        rev=subprocess.check_output(['git','-C',str(here),'rev-parse','HEAD'],text=True,
                                    stderr=subprocess.DEVNULL).strip()
        dirty=subprocess.check_output(['git','-C',str(here),'status','--porcelain','--untracked-files=no','--','..'],
                                      text=True,stderr=subprocess.DEVNULL).strip()
        return rev+('-dirty' if dirty else '')
    except (OSError,subprocess.CalledProcessError):
        return 'unknown'

def digest(data):
    return hashlib.sha256(data).hexdigest()

def decision(base, trials, soak, tolerance=1.10):
    if len(trials)<5 or len(base)!=len(trials):
        return 'insufficient'
    rows=base+trials+[soak]
    if not all(x['verified'] and x['resources'] and x['bytes']>0 for x in rows):
        return 'integrity'
    source=rows[0].get('source','file')
    if not all(x.get('source','file')==source and x['runtime']=='cuda'
               and x['direct']==(0 if source=='local' else x['bytes'])
               and x.get('local_bytes',0)==(x['bytes'] if source=='local' else 0)
               and not x['bounce'] and not x['posix'] for x in rows):
        return 'non-direct'
    if st.stdev(x['GBs'] for x in trials)/st.mean(x['GBs'] for x in trials)>.05:
        return 'unstable'
    if st.median(x['GBs'] for x in trials)<=st.median(x['GBs'] for x in base):
        return 'no gain'
    if max(x['p99_us'] for x in trials+[soak])>tolerance*st.median(x['p99_us'] for x in base):
        return 'tail'
    if soak['GBs']<.92*st.median(x['GBs'] for x in trials):
        return 'soak regression'
    return 'eligible'

def publish(path,report):
    # Fail closed; never replace a previous winner on a failed gate.
    if report['status']!='eligible':
        return False
    with tempfile.NamedTemporaryFile('w',dir=path.parent,delete=False) as f:
        json.dump(report,f,indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name,path)
    return True

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('file',type=Path)
    ap.add_argument('--lib',type=Path,help='real cuFile or GA shared object')
    ap.add_argument('--hardware',help='stable GPU UUID, NIC, topology and workload label')
    ap.add_argument('--mib',type=int,default=32)
    ap.add_argument('--passes',type=int,default=3)
    ap.add_argument('--soak',type=int,default=100)
    ap.add_argument('--rounds',type=int,default=5)
    ap.add_argument('--timeout',type=int,default=1800)
    ap.add_argument('--out',type=Path,default=Path('results'))
    ap.add_argument('--p99-ratio',type=float,default=1.10)
    ap.add_argument('--source',choices=('file','local','ga'),default='file')
    ap.add_argument('--osts')
    ap.add_argument('--ost',type=int,default=0)
    ap.add_argument('--region')
    ap.add_argument('--cold',action='store_true',
                    help='file source: drop the file from the page cache before every timed pass, so it is read from storage')
    a=ap.parse_args()
    if a.source=='ga' and not (a.osts and a.region and 0<=a.ost<=255):
        ap.error('GA requires --osts host:port --region name [--ost index]')
    if a.source=='ga' and a.lib and not (a.lib.name=='ga_verbs.so' and
            a.lib.resolve()==Path('ga_verbs.so').resolve() and not a.lib.is_symlink()):
        ap.error('real GA scans require make ga_verbs.so and --lib ./ga_verbs.so')
    if a.mib<32 or a.mib%16 or a.rounds<5 or a.soak<1 or not 1<=a.p99_ratio<=2:
        ap.error('use MiB multiple of 16 >=32, rounds >=5, positive soak, P99 ratio 1..2')
    if a.lib and not a.hardware:
        ap.error('real mode requires --hardware')
    lib=(a.lib or Path('emu.so' if a.source=='file' else 'ga_soft.so')).resolve()
    env=os.environ.copy()
    env.update(RPACC_SOURCE=a.source,RPACC_OSTS=a.osts or '',RPACC_OST=str(a.ost),
               RPACC_REGION=a.region or '',RPACC_COLD='1' if a.cold else '0')
    if a.cold and a.source!='file':
        ap.error('--cold is for the file source')
    if a.source=='ga' and a.lib:
        deps=subprocess.check_output(['readelf','-d',str(lib)],text=True)
        if not all(x in deps for x in ('libibverbs.so','librdmacm.so')):
            ap.error('refusing GA profile without hardware verbs dependencies')
    # --lib means real hardware, except when the caller set the emulated
    # device itself (a rehearsal of the real procedure, e.g. bench_gds.py
    # --emulate): the runtime then reports "emulated" and nothing is saved.
    env['ROCEPOOL_DEV_EMU']='1' if not a.lib or os.environ.get('ROCEPOOL_DEV_EMU')=='1' else '0'
    if not a.lib:
        for k in ('ROCEPOOL_PREFIX','ROCEPOOL_MDTS','ROCEPOOL_OSTS','LD_PRELOAD'):
            env.pop(k,None)
    info=dict(path=a.source,cold=a.cold,osts=a.osts,ost=a.ost,region=a.region,
              forced_bounce=env.get('ROCEPOOL_GDS_BOUNCE','0'),host=platform.node(),kernel=platform.release(),hardware=a.hardware or 'emulated',
              lib=digest(lib.read_bytes()),bench=digest(Path('bench').read_bytes()),
              file=str(a.file.resolve()),mib=a.mib,passes=a.passes,soak=a.soak,
              rounds=a.rounds,p99_ratio=a.p99_ratio,started=time.time(),
              source=source_revision())
    key=digest(json.dumps({k:v for k,v in info.items() if k!='started'},sort_keys=True).encode())
    root=a.out/key
    run=root/uuid.uuid4().hex
    run.mkdir(parents=True)
    lock=(root/'lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX)
    print(run,flush=True)
    (run/'metadata.json').write_text(json.dumps(info,indent=2))
    def measure(stage,mode,c,passes=None):
        cmd=['./bench',str(lib),str(a.file),str(mode),str(a.mib),
             *[str(c[k]) for k in GRID],str(passes or a.passes)]
        with (run/'raw.jsonl').open('a') as f:
            f.write(json.dumps(dict(time=time.time(),stage=stage,cmd=cmd))+'\n')
        proc=subprocess.run(cmd,env=env,text=True,capture_output=True,timeout=a.timeout)
        with (run/'raw.jsonl').open('a') as f:
            f.write(json.dumps(dict(rc=proc.returncode,stdout=proc.stdout,stderr=proc.stderr))+'\n')
        proc.check_returncode()
        row=dict(stage=stage,mode=mode,**c,**json.loads(proc.stdout))
        if row['source']!=a.source or (a.source=='ga' and row['direct']+row['bounce']!=row['bytes']):
            raise RuntimeError('path mismatch')
        if not row['verified'] or not row['resources'] or row['bytes']!=a.mib*1048576*(passes or a.passes):
            raise RuntimeError('invalid sample')
        path=run/'samples.csv'
        with path.open('a') as f:
            w=csv.DictWriter(f,fieldnames=row.keys())
            if f.tell()==0: w.writeheader()
            w.writerow(row)
        return row
    for i in range(4):
        measure('R'+str(i),i,BASE)
    best=BASE.copy()
    # Start with block and batch so later depth tests use the selected window.
    for k in ['block','batch','prefetch','depth','workers','buffers','completion','poll','pipeline']:
        choices=[]
        for val in GRID[k]:
            c=dict(best,**{k:val})
            if c['batch']>c['depth'] or c['block']*c['buffers']>a.mib*1048576:
                continue
            x=measure('R4',3,c)
            choices.append((x['GBs'],-x['p99_us'],val))
        best[k]=max(choices)[2]
    base,trials=[],[]
    for i in range(a.rounds):
        for mode in ([0,3] if i%2==0 else [3,0]):
            (trials if mode else base).append(measure('R5',mode,best))
    soak=measure('R6',3,best,a.soak)
    result=dict(status=decision(base,trials,soak,a.p99_ratio),candidate=best,
                cv=st.stdev(x['GBs'] for x in trials)/st.mean(x['GBs'] for x in trials),
                median_ratio=st.median(x['GBs'] for x in trials)/st.median(x['GBs'] for x in base),
                run=run.name,profile_key=key)
    if not a.lib: result['status']='emulation only'
    if a.soak<100 and result['status']=='eligible': result['status']='short soak'
    active=root/'active.json'
    if active.exists() and result['status']=='eligible':
        old=json.loads(active.read_text())
        previous=[measure('incumbent',3,old['candidate']) for _ in range(a.rounds)]
        if decision(base,previous,previous[-1],a.p99_ratio)=='eligible' and (
            st.median(x['GBs'] for x in previous)>=st.median(x['GBs'] for x in trials)):
            result['status']='keep incumbent'
    (run/'summary.json').write_text(json.dumps(result,indent=2))
    publish(active,result)
    print(json.dumps(result))

if __name__=='__main__':
    main()
