#!/usr/bin/env python3
"""Local protocol smoke tests. All backing files are disposable regular files."""
import contextlib
import errno
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest

from vm_trials import assert_equal
from volatile_nbd import OPT_MAGIC,OPT_REPLY,REQUEST,REPLY,exact

SERVER=Path(__file__).with_name('volatile_nbd.py')


def wait_state(path,state):
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        try: v=json.loads(path.read_text())
        except (FileNotFoundError,ValueError): pass
        else:
            if v['state']==state: return v
        time.sleep(.01)
    raise AssertionError(f'missing {state}: {path}')


class Client:
    def __init__(self,endpoint,go=True,zeroes=True):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.settimeout(3)
        self.sock.connect(str(endpoint))
        self.cookie=0
        assert_equal(struct.unpack('>8sQH', exact(self.sock,18)), (b'NBDMAGIC',OPT_MAGIC,3))
        self.sock.sendall(struct.pack('>I',3 if zeroes else 1))
        if go:
            self.option(8,b'')  # structured reply unsupported; simple QEMU fallback
            assert_equal(self.opt_reply(8), (0x80000001,b''))
            go_req=struct.pack('>IHH',0,1,3)
            for op in (6,7):
                self.option(op,go_req)
                kind,info=self.opt_reply(op)
                assert_equal((kind,struct.unpack('>H',info[:2])[0]), (3,0))
                self.size,self.flags=struct.unpack('>QH',info[2:])
                assert_equal(self.opt_reply(op), (3,struct.pack('>HIII',3,1,4096,32<<20)))
                assert_equal(self.opt_reply(op), (1,b''))
        else:
            self.option(1,b'')
            self.size,self.flags=struct.unpack('>QH',exact(self.sock,10))
            if not zeroes:
                assert_equal(exact(self.sock,124), bytes(124))
        assert_equal(self.flags & 12, 12)
    def option(self,cmd,data):
        self.sock.sendall(struct.pack('>QII',OPT_MAGIC,cmd,len(data))+data)
    def opt_reply(self,op):
        magic,cmd,kind,length=struct.unpack('>QIII',exact(self.sock,20))
        assert_equal((magic,cmd), (OPT_REPLY,op))
        return kind,bytes(exact(self.sock,length))
    def header(self,cmd,off,length,flags=0):
        self.cookie+=1
        return struct.pack('>IHHQQI',REQUEST,flags,cmd,self.cookie,off,length)
    def cmd(self,cmd,off=0,data=b'',length=0,flags=0):
        if cmd==1:length=len(data)
        self.sock.sendall(self.header(cmd,off,length,flags)+data)
        if cmd==2:return
        magic,err,cookie=struct.unpack('>IIQ',exact(self.sock,16))
        assert_equal((magic,cookie), (REPLY,self.cookie))
        if err:return err
        if cmd==0:return bytes(exact(self.sock,length))
        return 0


@contextlib.contextmanager
def fixture(root,tag,arm=False,go=True,zeroes=True):
    image=root/'image'
    if not image.exists():
        with image.open('xb') as f:f.truncate(2<<20)
    endpoint=root/(tag+'.sock'); stats=root/(tag+'.json')
    marker=root/(tag+'.arm')
    args=[sys.executable,str(SERVER),'--image',str(image),'--socket',str(endpoint),
          '--stats',str(stats),'--max-dirty-mib','1']
    if arm:args.extend(['--arm-file',str(marker)])
    p=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    c=None
    try:
        wait_state(stats,'ready')
        assert_equal(endpoint.stat().st_mode & 0o777, 0o700)
        c=Client(endpoint,go,zeroes)
        yield c,p,image,stats,marker
    finally:
        if c: c.sock.close()
        try:p.wait(2)
        except subprocess.TimeoutExpired:p.kill();p.wait()
        p.stdout.close();p.stderr.close()


class Tests(unittest.TestCase):
    def test_flush_fua_and_dirty_loss(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td)
            with fixture(r,'ordinary') as (c,p,img,stats,m):
                self.assertEqual(c.cmd(1,0,b'a'*512),0)
                self.assertEqual(c.cmd(0,0,length=512),b'a'*512)
                self.assertEqual(img.read_bytes()[:512],bytes(512))
                self.assertEqual(c.cmd(3),0)
                self.assertEqual(c.cmd(1,512,b'b'*512),0)
                self.assertEqual(c.cmd(1,1024,b'c'*512,flags=1),0)
                self.assertEqual(c.cmd(1,514,b'X',flags=1),0)
                first=img.read_bytes()[:1536]
                self.assertEqual(first,b'a'*512+bytes(2)+b'X'+bytes(509)+b'c'*512)
                self.assertEqual(c.cmd(0,512,length=4),b'bbXb')
                c.sock.close()
                self.assertEqual(p.wait(5),0)
                final=wait_state(stats,'disconnected')
                self.assertEqual(final['dropped_dirty_sectors'],1)
                self.assertEqual(final['counters']['flushes'],1)
                self.assertEqual(final['counters']['fua'],2)
                self.assertEqual(final['counters']['fsyncs'],3)
                self.assertEqual(final['samples'][0]['backing_sha256'],hashlib.sha256(first[512:1024]).hexdigest())
            with fixture(r,'reopen',go=False,zeroes=False) as (c,p,img,stats,m):
                self.assertEqual(c.cmd(0,length=1536),first)
                c.cmd(2)
                self.assertEqual(p.wait(5),0)
    def test_bound_partial_and_non_mutating_errors(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td)
            with fixture(r,'bound') as (c,p,img,stats,m):
                self.assertEqual(c.cmd(1,3,b'xy'),0)
                self.assertEqual(c.cmd(1,513,b'abc'),0)
                self.assertEqual(c.cmd(1,2<<20,b'!'),errno.EINVAL)
                self.assertEqual(c.cmd(1,0,b'!'*((1<<20)+512)),errno.ENOSPC)
                self.assertEqual(c.cmd(1,0,b'!',flags=16),errno.EINVAL)
                self.assertEqual(c.cmd(0,3,length=2),b'xy')
                self.assertEqual(c.cmd(6,2,length=5,flags=2),0)
                self.assertEqual(c.cmd(3),0)
                self.assertEqual(img.read_bytes()[510:518],b'\0\0\0abc\0\0')
                c.cmd(2);self.assertEqual(p.wait(5),0)
                self.assertEqual(wait_state(stats,'disconnected')['counters']['rejected_full'],1)
    def test_process_kill_drops_cache(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td)
            with fixture(r,'killed') as (c,p,img,stats,m):
                self.assertEqual(c.cmd(1,0,b'Y'*512,flags=1),0)
                self.assertEqual(c.cmd(1,512,b'Z'*512),0)
                p.kill();p.wait(5)
                s=json.loads(stats.read_text());self.assertEqual(s['dirty_sectors'],1)
                self.assertEqual(img.read_bytes()[:1024],b'Y'*512+bytes(512))
            with fixture(r,'restart') as (c,p,img,stats,m):
                self.assertEqual(c.cmd(0,length=1024),b'Y'*512+bytes(512))
                c.cmd(2)
    def test_armed_flush_and_fua(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td)
            for case,cmd in enumerate((3,1)):
                with fixture(r,'arm'+str(case),arm=True) as (c,p,img,stats,m):
                    self.assertEqual(c.cmd(1,0,b'A'*512),0)
                    m.touch()
                    data=b'F'*512 if cmd==1 else b''
                    c.sock.sendall(c.header(cmd,512 if cmd==1 else 0,len(data),1 if cmd==1 else 0)+data)
                    at=wait_state(stats,'barrier')
                    self.assertEqual(at['dirty_sectors'],1)
                    self.assertEqual(img.read_bytes()[:1024],bytes(1024))
                    if cmd==3: Path(str(m)+'.cut').touch()
                    else:c.sock.close()
                    self.assertEqual(p.wait(5),0)
                    s=wait_state(stats,'disconnected');self.assertEqual(s['dropped_dirty_sectors'],1)
                    self.assertEqual(s['reason'],'armed_cut' if cmd==3 else 'armed_peer_disconnected')
                    self.assertEqual(s['counters']['fsyncs'],0)
                    self.assertEqual(img.read_bytes()[:1024],bytes(1024))
    def test_rejects_character_device(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td)
            p=subprocess.run([sys.executable,str(SERVER),'--image','/dev/null','--socket',str(r/'s'),'--stats',str(r/'t')],capture_output=True)
            self.assertNotEqual(p.returncode,0);self.assertFalse((r/'s').exists())

if __name__=='__main__':unittest.main(verbosity=2)
