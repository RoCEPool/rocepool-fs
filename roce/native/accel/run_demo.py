"""Reproducible host and two-process GA checks with optional R0-R6 scans."""
import json, os, subprocess as sp, sys, tempfile
from pathlib import Path

def bench(data, endpoint, bounce=False, region='weights', bad=False, source='ga'):
    env=dict(os.environ,RPACC_SOURCE=source,RPACC_REGION=region,RPACC_OSTS=endpoint,
             RPACC_OST='0',ROCEPOOL_DEV_EMU='1',ROCEPOOL_GDS_BOUNCE=str(int(bounce)))
    cmd=['./bench','./ga_soft.so',str(data),'3','32','4','64','8','262144','4','4','8','0','1','3']
    p=sp.run(cmd,env=env,capture_output=True,text=True,timeout=60)
    if bad:
        if p.returncode!=1 or bad not in p.stderr:
            raise RuntimeError((region,p.returncode,p.stderr))
        print('PASS expected rejection',p.stderr.strip(),flush=True)
        return
    if p.returncode: raise RuntimeError(p.stderr)
    x=json.loads(p.stdout)
    path='local_bytes' if source=='local' else ('bounce' if bounce else 'direct')
    if not (x[path]==x['bytes']==96<<20 and x['verified'] and x['resources']):
        raise RuntimeError(x)
    print(p.stdout.strip(),flush=True)

def main():
    for key in ('ROCEPOOL_GDS_BOUNCE','ROCEPOOL_DEV_EMU_NO_DMABUF','LD_PRELOAD'):
        os.environ.pop(key,None)
    with tempfile.TemporaryDirectory() as tmp:
        data=Path(tmp)/'weights.bin'
        data.write_bytes(os.urandom(32<<20))
        ost=sp.Popen([sys.executable,'fixture.py',str(data)],stdin=sp.PIPE,stdout=sp.PIPE,text=True)
        try:
            ep=ost.stdout.readline().strip()
            if not ep.startswith('127.0.0.1:'): raise RuntimeError('private OST failed')
            print('OST',ep,flush=True)
            bench(data,ep,source='local')
            bench(data,ep)
            bench(data,ep,True)
            bench(data,ep,region='absent',bad='lookup or region bounds')
            with data.open('r+b') as f:
                byte=f.read(1)
                f.seek(0)
                f.write(bytes([byte[0]^1]))
            bench(data,ep,bad='data mismatch')
            with data.open('r+b') as f: f.write(byte)
            if '--scan' in sys.argv:
                for src in ['ga','local']:
                    args=['--osts',ep,'--region','weights'] if src=='ga' else []
                    sp.run([sys.executable,'scan.py',str(data),'--source',src,'--out','demo/'+src,*args],check=True)
        finally:
            ost.stdin.close()
            try: rc=ost.wait(timeout=15)
            except sp.TimeoutExpired:
                ost.kill()
                ost.wait()
                raise
            if rc: raise RuntimeError('fixture cleanup failed')
if __name__=='__main__':main()
