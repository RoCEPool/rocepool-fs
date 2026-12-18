from pathlib import Path
import os, tempfile, unittest, subprocess
from scan import decision, publish

class Gates(unittest.TestCase):
    def setUp(self):
        row=dict(verified=True, resources=True, runtime='cuda', bytes=100,
                 direct=100,bounce=0,posix=0,GBs=10,p99_us=100)
        self.base=[row]*5
        self.x=[dict(row,GBs=12) for _ in range(5)]

    def test_accept(self):
        self.assertEqual(decision(self.base,self.x,self.x[0]),'eligible')

    def test_reject(self):
        for field,value,reason in [('verified',False,'integrity'),('resources',False,'integrity'),
                                   ('runtime','emulated','non-direct'),('bounce',1,'non-direct'),
                                   ('direct',99,'non-direct'),('GBs',20,'unstable'),('p99_us',120,'tail')]:
            with self.subTest(field=field):
                self.assertEqual(decision(self.base,self.x[:4]+[dict(self.x[4],**{field:value})],self.x[0]),reason)
        self.assertEqual(decision(self.base,self.x[:4],self.x[0]),'insufficient')
        self.assertEqual(decision(self.base,self.base,self.x[0]),'no gain')
        self.assertEqual(decision(self.base,self.x,self.base[0]),'soak regression')

    def test_keep_previous(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)/'active.json'
            self.assertTrue(publish(p,dict(status='eligible',candidate=1)))
            old=p.read_bytes()
            self.assertFalse(publish(p,dict(status='unstable',candidate=2)))
            self.assertEqual(old,p.read_bytes())

    def test_emu(self):
        with tempfile.TemporaryFile() as f:
            f.write(os.urandom(1<<20))
            f.flush()
            for mode in range(4):
                cmd=['./bench','./emu.so',f'/proc/{os.getpid()}/fd/{f.fileno()}',str(mode),
                     '1','4','16','4','4096','4','4','8','0','1','2']
                subprocess.run(cmd,env={'ROCEPOOL_DEV_EMU':'1'},check=True,timeout=15,capture_output=True)
            f.truncate(1)
            self.assertNotEqual(subprocess.run(cmd,env={'ROCEPOOL_DEV_EMU':'1'},timeout=15,capture_output=True).returncode,0)

    def test_memory_profiles(self):
        remote=[dict(x,source='ga') for x in self.x]
        base=[dict(x,source='ga') for x in self.base]
        self.assertEqual(decision(base,remote,remote[0]),'eligible')
        local=[dict(x,source='local',local_bytes=100,direct=0) for x in self.x]
        host=[dict(x,source='local',local_bytes=100,direct=0) for x in self.base]
        self.assertEqual(decision(host,local,local[0]),'eligible')
        self.assertEqual(decision(base,local,local[0]),'non-direct')
        self.assertEqual(decision(base,remote,dict(remote[0],direct=0,bounce=100)),'non-direct')

    def test_two_osts(self):
        env=dict(os.environ,ROCEPOOL_DEV_EMU='1',ROCEPOOL_GDS_BOUNCE='0')
        env.pop('ROCEPOOL_DEV_EMU_NO_DMABUF',None)
        with tempfile.TemporaryDirectory() as d:
            children=[]
            try:
                for i in (41,73):
                    p=Path(d)/str(i)
                    p.write_bytes(bytes([i])*4096)
                    children.append(subprocess.Popen(['python3','fixture.py',str(p)],env=env,
                        stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True))
                endpoints=','.join(x.stdout.readline().strip() for x in children)
                subprocess.run(['./test_dram',endpoints],check=True,timeout=30,env=env)
            finally:
                for x in children:
                    x.stdin.close()
                    x.stdout.close()
                    self.assertEqual(x.wait(timeout=15),0)
