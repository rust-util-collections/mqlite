"""Run disposable QEMU-only recovery trials and preserve observations on the controller."""
import argparse
from contextlib import ExitStack
import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time

def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for data in iter(lambda:f.read(1<<20),b''): h.update(data)
    return h.hexdigest()

def dump(path,obj):
    with path.open('x') as f:
        json.dump(obj,f,sort_keys=True,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())

def assert_equal(actual,expected):
    if actual!=expected: raise ValueError(f'{actual!r} != {expected!r}')

def wait_for(pred,process,reason,seconds=90):
    end=time.monotonic()+seconds
    while not pred():
        if process.poll() is not None: raise RuntimeError(f'{reason}: exited {process.returncode}')
        if time.monotonic()>=end: raise TimeoutError(reason)
        time.sleep(.02)

def stop(p):
    if p.poll() is None:
        p.kill();p.wait(timeout=30)

def program(stack,args,log,**kw):
    stream=stack.enter_context(log.open('xb'))
    p=subprocess.Popen(list(map(str,args)),stderr=stream,**kw)
    stack.callback(stop,p)
    return p

class Guest:
    def __init__(self,stack,root,d,mode,run,rev,disk,nbd=None):
        self.s=d/(mode+'.sock')
        serial_log=d/(mode+'.console')
        cmd=['qemu-system-x86_64','-machine','pc','-accel','tcg,thread=single','-cpu','max',
             '-smp','1','-m','384M','-display','none','-no-reboot','-nodefaults','-no-user-config',
             '-nic','none','-monitor','none','-kernel',str(root/'kernel'),'-initrd',str(root/'guest.cpio.gz'),
             '-append',f'console=ttyS0,115200 quiet panic=1 rdinit=/init m3mode={mode} m3run={run} m3rev={rev}',
             '-serial','file:'+str(serial_log),
             '-chardev','socket,id=ctl,path='+str(self.s)+',server=on,wait=on','-serial','chardev:ctl']
        if nbd:
            cmd.extend(['-blockdev','driver=nbd,node-name=testdisk,server.type=unix,server.path='+str(nbd),
                        '-device','virtio-blk-pci,drive=testdisk,write-cache=on'])
        else:
            cmd.extend(['-drive',f'file={disk},format=raw,id=testdisk,if=none,cache=none',
                        '-device','virtio-blk-pci,drive=testdisk'])
        dump(d/(mode+'.argv.json'),cmd)
        self.proc=program(stack,cmd,d/(mode+'.qemu-log'),stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL)
        wait_for(self.s.exists,self.proc,'serial socket')
        self.sock=stack.enter_context(socket.socket(socket.AF_UNIX))
        self.sock.settimeout(120);self.sock.connect(str(self.s))
        self.io=stack.enter_context(self.sock.makefile('rwb',buffering=0))
    def read(self):
        raw=self.io.readline(65536)
        if not raw.endswith(b'\n'): raise RuntimeError(f'truncated guest reply {raw[:60]!r}')
        return raw.rstrip(b'\r\n').decode()
    def send(self,action):
        self.sock.sendall((action+'\n').encode())
    def expect(self,line):
        assert_equal(self.read(),line)
    def wait(self):
        assert_equal(self.proc.wait(timeout=45),0)

def handshake(root,revision):
    d=root/'handshake';d.mkdir()
    with ExitStack() as stack:
        guest=Guest(stack,root,d,'handshake','0'*32,revision,root/'preflight.raw')
        guest.expect('online '+'0'*32);guest.send('finish '+'0'*32);guest.expect('finished '+'0'*32);guest.wait()
    print('Handshook with and shut down disposable QEMU guest.',flush=True)

def copy_image(source, target):
    """Copy a disk image, preserving sparse/reflink layout when supported."""
    target_path = Path(target)
    try:
        try:
            copied = subprocess.run(
                ['cp', '--sparse=always', '--reflink=auto', str(source), str(target)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except OSError:
            copied = None
        if copied is not None and copied.returncode == 0:
            return
        # GNU cp options are unavailable on some controllers. Copy the same bytes
        # without the layout hints; recovery verification compares content hashes.
        target_path.unlink(missing_ok=True)
        shutil.copyfile(source, target)
    except BaseException:
        # An interrupted sparse or portable copy must not leave a partial
        # destination behind: callers refuse an existing image on retry.
        target_path.unlink(missing_ok=True)
        raise

def fresh_recovery_image(cut, opening, expected_digest):
    recovery = opening / 'recovered.raw'
    if recovery.exists() or recovery.is_symlink():
        raise ValueError('recovery image already exists')
    copy_image(cut, recovery)
    digest = sha(recovery)
    assert_equal(digest, expected_digest)
    dump(opening / 'recovery-input.json', {'image': recovery.name, 'initial_sha256': digest})
    return recovery

def trial(root,revision,phase,round_number):
    d=root/f'{phase}-{round_number}';d.mkdir(mode=0o700)
    disk=d/'disk.raw'
    # Copy a freshly formatted, offline filesystem for this single trial.
    if not (root/'blank.raw').is_file() or disk.exists() or disk.is_symlink(): raise RuntimeError('invalid test image')
    copy_image(root/'blank.raw', disk)
    journal=d/'controller.jsonl'; events=d/'events.jsonl'
    def event(kind,**fields):
        with events.open('a') as log:
            log.write(json.dumps(dict(kind=kind,at=datetime.datetime.now(datetime.timezone.utc).isoformat(),**fields))+'\n');log.flush();os.fsync(log.fileno())
    with ExitStack() as stack:
        observer=program(stack,[sys.executable,root/'m3_receipts.py','capture',journal,revision],d/'observer.stderr',stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
        run=json.loads(observer.stdout.readline())['run']
        def record(op,rid=''):
            command=f'{op} {run} {rid}'.strip()
            observer.stdin.write(command+'\n');observer.stdin.flush()
            evidence=json.loads(observer.stdout.readline());assert_equal(evidence['kind'],op)
        arm=d/'arm'; stats=d/'nbd.json'; nbd_socket=d/'nbd.sock'
        nbd=program(stack,[sys.executable,root/'volatile_nbd.py','--image',disk,'--stats',stats,'--socket',nbd_socket,'--arm-file',arm,'--max-dirty-mib','64'],d/'nbd.stderr',stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL)
        wait_for(lambda:nbd_socket.exists() and stats.exists(),nbd,'NBD ready')
        guest=Guest(stack,root,d,'serve',run,revision,disk,nbd_socket)
        guest.expect('ready '+run)
        n=8+round_number
        for i in range(1,n+1):
            record('attempt',i);guest.send(f'write {run} {i}');guest.expect(f'confirmed {run} {i}');record('confirmed',i)
        i=n+1
        record('attempt',i);guest.send(f'prepare {run} {i}');guest.expect(f'prepared {run} {i}')
        guest.send(f'rollback {run} {i}');guest.expect(f'rejected {run} {i}');record('rejected',i)
        i=n+2;record('attempt',i)
        if phase in ('prepared','preflush'):
            guest.send(f'prepare {run} {i}');guest.expect(f'prepared {run} {i}')
            if phase=='preflush':
                arm.touch(exist_ok=False);guest.send(f'commit {run} {i}')
                wait_for(lambda:json.loads(stats.read_text())['state']=='barrier',nbd,'dirty pre-sync cutpoint',seconds=45)
                shutil.copyfile(stats,d/'barrier.json')
        elif phase=='withheld':
            guest.send(f'withhold {run} {i}');guest.expect(f'reply-withheld {run} {i}')
        elif phase=='confirmed':
            guest.send(f'write {run} {i}');guest.expect(f'confirmed {run} {i}');record('confirmed',i)
        else: raise ValueError(phase)
        # This Popen refers only to the dedicated emulator launched above.
        event('cut_begin',run=run,phase=phase,guest_pid=guest.proc.pid)
        guest.proc.kill();assert_equal(guest.proc.wait(timeout=30),-9)
        if phase=='preflush': Path(str(arm)+'.cut').touch(exist_ok=False)
        assert_equal(nbd.wait(timeout=30),0)
        end_state=json.loads(stats.read_text())
        if end_state['state'] != 'disconnected': raise RuntimeError(end_state)
        if phase=='preflush' and end_state['reason'] not in ('armed_cut','armed_peer_disconnected'): raise RuntimeError(end_state)
        if phase!='confirmed':record('unknown',i)
        record('seal');observer.stdin.close();assert_equal(observer.wait(timeout=10),0)
        event('guest_stopped',signal=9,disk_model=end_state['state'])
    raw_digest=sha(disk)
    reports=[]
    for rep in (1,2):
        d2=d/f'open{rep}';d2.mkdir()
        recovery = fresh_recovery_image(disk, d2, raw_digest)
        out=d2/'export.jsonl'
        with ExitStack() as stack:
            start=time.monotonic_ns()
            guest=Guest(stack,root,d2,'export',run,revision,recovery)
            with out.open('x') as f:
                while True:
                    line=guest.read();row=json.loads(line);f.write(line+'\n')
                    if row['kind']=='end':break
            elapsed=time.monotonic_ns()-start
            guest.expect('finished '+run);guest.wait()
        raw=subprocess.check_output([sys.executable,root/'m3_receipts.py','verify',journal,out])
        result=json.loads(raw)
        assert_equal((result['data_reconciled'], result['rejected']), (True, 1))
        if phase == 'confirmed':
            assert_equal((result['confirmed'], result['unknown_present'], result['unknown_absent']), (n + 1, 0, 0))
        else:
            assert_equal((result['confirmed'], result['unknown_present'] + result['unknown_absent']), (n, 1))
            if phase == 'prepared':
                assert_equal(result['unknown_absent'], 1)
            if phase == 'withheld':
                assert_equal(result['unknown_present'], 1)
        dump(d2/'verification.json',result);reports.append(result)
        event('recovered',reopen=rep,boot_to_export_ns=elapsed)
    assert_equal(reports[0],reports[1])
    assert_equal(sha(disk),raw_digest)
    summary=dict(run=run,revision=revision,phase=phase,round=round_number,guest='dedicated QEMU TCG VM',guest_cut='SIGKILL on owned QEMU process',storage_model='ext4 on volatile NBD, flush and FUA backed by fsync',host_power_removed=False,cut_image_sha256=raw_digest,journal_sha256=sha(journal),exports_equal=True,verification=reports[0],nbd=end_state)
    summary['recovery_mode']='independent-cut-copies-v1'
    dump(d/'result.json',summary);print(phase,round_number,run,'verified',flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('command',choices=('handshake','run'));p.add_argument('revision');p.add_argument('--rounds',type=int,default=3)
    a=p.parse_args();root=Path(__file__).resolve().parent
    if a.command=='handshake':handshake(root,a.revision)
    else:
        for round_number in range(1,a.rounds+1):
            for phase in ('prepared','preflush','withheld','confirmed'):trial(root,a.revision,phase,round_number)
