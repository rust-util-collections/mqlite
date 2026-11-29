#!/usr/bin/env python3
"""Test-only volatile NBD disk for one private local QEMU guest."""

import argparse
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import stat
import struct
import sys
import tempfile
import time

OPT_MAGIC = 0x49484156454F5054
OPT_REPLY = 0x0003E889045565A9
REQUEST = 0x25609513
REPLY = 0x67446698
FLAGS = 1 | 4 | 8 | 64  # HAS_FLAGS, SEND_FLUSH, SEND_FUA, SEND_WRITE_ZEROES
MAX_REQUEST = 32 << 20
SECTOR = 512


class ProtocolError(Exception):
    pass


class CacheFull(Exception):
    pass


def exact(sock, size):
    data = bytearray(size)
    view = memoryview(data)
    have = 0
    while have < size:
        n = sock.recv_into(view[have:])
        if not n:
            raise EOFError
        have += n
    return data


def send_option(sock, option, kind, data=b''):
    sock.sendall(struct.pack('>QIII', OPT_REPLY, option, kind, len(data)) + data)


def negotiate(sock, size):
    sock.sendall(struct.pack('>8sQH', b'NBDMAGIC', OPT_MAGIC, 3))
    client_flags, = struct.unpack('>I', exact(sock, 4))
    if not client_flags & 1 or client_flags & ~3:
        raise ProtocolError('invalid fixed-newstyle client flags')
    while True:
        magic, option, length = struct.unpack('>QII', exact(sock, 16))
        if magic != OPT_MAGIC or length > 65536:
            raise ProtocolError('invalid option header')
        data = bytes(exact(sock, length))
        if option == 1:  # EXPORT_NAME
            if data not in (b'', b'm3'):
                raise ProtocolError('unknown export')
            sock.sendall(struct.pack('>QH', size, FLAGS) + (b'' if client_flags & 2 else bytes(124)))
            return True
        if option == 2:  # ABORT
            send_option(sock, option, 1)
            return False
        if option == 3 and length == 0:  # LIST; default (empty) export name
            send_option(sock, option, 2, struct.pack('>I', 0))
            send_option(sock, option, 1)
            continue
        if option not in (6, 7):  # INFO, GO
            send_option(sock, option, 0x80000001)
            continue
        if len(data) < 6:
            send_option(sock, option, 0x80000003)
            continue
        name_len, = struct.unpack_from('>I', data)
        if name_len > len(data) - 6:
            send_option(sock, option, 0x80000003)
            continue
        name = data[4:4+name_len]
        if name not in (b'', b'm3'):
            send_option(sock, option, 0x80000006)
            continue
        count, = struct.unpack_from('>H', data, 4+name_len)
        if len(data) != 6 + name_len + count*2:
            send_option(sock, option, 0x80000003)
            continue
        infos = {i for i, in struct.iter_unpack('>H', data[6+name_len:])}
        send_option(sock, option, 3, struct.pack('>HQH', 0, size, FLAGS))
        if 1 in infos:
            send_option(sock, option, 3, struct.pack('>H', 1) + name)
        if 3 in infos:
            send_option(sock, option, 3, struct.pack('>HIII', 3, 1, 4096, MAX_REQUEST))
        send_option(sock, option, 1)
        if option == 7:
            return True


def read_file(fd, size, offset):
    data = bytearray()
    while len(data) < size:
        block = os.pread(fd, size-len(data), offset+len(data))
        if not block:
            raise OSError(errno.EIO, 'short regular-image read')
        data.extend(block)
    return data


def write_file(fd, data, offset):
    view = memoryview(data)
    while view:
        n = os.pwrite(fd, view, offset)
        if n <= 0:
            raise OSError(errno.EIO, 'short regular-image write')
        view = view[n:]
        offset += n


class Disk:
    def __init__(self, fd, size, max_dirty):
        self.fd, self.size = fd, size
        self.max_sectors = max_dirty // SECTOR
        self.dirty = {}
        self.count = dict(reads=0, writes=0, write_bytes=0, fua=0, fua_bytes=0,
                          flushes=0, fsyncs=0, flush_bytes=0, dirty_peak_sectors=0,
                          rejected_full=0, invalid=0, requests=0)
        self.last = None

    def sectors(self, offset, size):
        return range(offset // SECTOR, (offset+size+SECTOR-1)//SECTOR) if size else range(0)

    def sector_len(self, sector):
        return min(SECTOR, self.size-sector*SECTOR)

    def read(self, offset, size):
        out = read_file(self.fd, size, offset)
        for sector in self.sectors(offset, size):
            data = self.dirty.get(sector)
            if data is not None:
                base = sector * SECTOR
                lo, hi = max(base, offset), min(base+len(data), offset+size)
                out[lo-offset:hi-offset] = data[lo-base:hi-base]
        self.count['reads'] += 1
        return out

    def write(self, offset, data, fua):
        sectors = self.sectors(offset, len(data))
        if not fua and len(self.dirty) + sum(s not in self.dirty for s in sectors) > self.max_sectors:
            self.count['rejected_full'] += 1
            raise CacheFull
        if fua:
            # Write only this request. Earlier ordinary writes outside this exact range stay volatile.
            write_file(self.fd, data, offset)
            os.fsync(self.fd)
            self.count['fsyncs'] += 1
            self.count['fua'] += 1
            self.count['fua_bytes'] += len(data)
        for sector in sectors:
            base = sector * SECTOR
            ssize = self.sector_len(sector)
            lo, hi = max(offset,base), min(offset+len(data),base+ssize)
            if lo == base and hi == base+ssize:
                if fua:
                    self.dirty.pop(sector, None)
                else:
                    self.dirty[sector] = bytearray(data[lo-offset:hi-offset])
            elif not fua or sector in self.dirty:
                if sector not in self.dirty:
                    self.dirty[sector] = read_file(self.fd, ssize, base)
                self.dirty[sector][lo-base:hi-base] = data[lo-offset:hi-offset]
        self.count['writes'] += 1
        self.count['write_bytes'] += len(data)
        self.count['dirty_peak_sectors'] = max(self.count['dirty_peak_sectors'],len(self.dirty))

    def flush(self):
        # Positionally write contiguous runs, then acknowledge only after the fsync succeeds.
        run = bytearray()
        start = 0
        for sector in sorted(self.dirty):
            pos = sector * SECTOR
            if run and (pos != start+len(run) or len(run) >= 1<<20):
                write_file(self.fd, run, start)
                run.clear()
            if not run:
                start = pos
            run.extend(self.dirty[sector])
        if run:
            write_file(self.fd, run, start)
        os.fsync(self.fd)
        self.count['fsyncs'] += 1
        self.count['flushes'] += 1
        self.count['flush_bytes'] += sum(map(len,self.dirty.values()))
        self.dirty.clear()

    def discard(self):
        digest = hashlib.sha256()
        example = []
        for sector in sorted(self.dirty):
            value = self.dirty[sector]
            digest.update(struct.pack('>Q', sector))
            digest.update(value)
            if len(example) < 8:
                example.append({'sector':sector,
                                'volatile_sha256':hashlib.sha256(value).hexdigest(),
                                'backing_sha256':hashlib.sha256(read_file(self.fd,len(value),sector*SECTOR)).hexdigest()})
        out = {'dropped_dirty_sectors': len(self.dirty),
               'dropped_sector_images_sha256':digest.hexdigest(), 'samples':example}
        self.dirty.clear()
        return out


class Stats:
    def __init__(self, path, info):
        self.path, self.info = path, info

    def write(self, state, disk, *, durable=False, **extra):
        payload = dict(self.info, state=state, unix_ns=time.time_ns(), last_request=disk.last,
                       counters=disk.count,dirty_sectors=len(disk.dirty), **extra)
        with tempfile.NamedTemporaryFile('w', dir=self.path.parent, delete=False) as out:
            json.dump(payload,out,sort_keys=True)
            out.write('\n')
            name = out.name
            if durable:
                out.flush()
                os.fsync(out.fileno())
        os.replace(name,self.path)
        if durable:
            directory=os.open(self.path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try: os.fsync(directory)
            finally: os.close(directory)


def owned_marker(path):
    try:
        st=path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(st.st_mode) or st.st_uid!=os.geteuid():
        raise ProtocolError('barrier control marker must be an owned regular file')
    return True


def barrier(sock,disk,stats,arm,cmd,offset,length,payload,timeout):
    # Hold the parsed durable request before touching the image. No completion is sent.
    cut=Path(str(arm)+'.cut')
    detail=dict(barrier_command='flush' if cmd==3 else 'fua', offset=offset,
                length=length, pending_before=len(disk.dirty),
                in_flight_write_sha256=hashlib.sha256(
                    bytes(length) if cmd==6 else payload).hexdigest() if cmd!=3 else None)
    stats.write('barrier',disk,durable=True,barrier=detail,cut_file=str(cut))
    poll=select.poll()
    poll.register(sock,select.POLLHUP|select.POLLERR|getattr(select,'POLLRDHUP',0))
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if owned_marker(cut):
            return 'armed_cut',detail
        if poll.poll(50):
            return 'armed_peer_disconnected',detail
    raise ProtocolError('armed barrier timed out without controller cut or client disconnect')


def transmit(sock, disk, stats, arm, timeout):
    try:
        while True:
            magic, flags, cmd, handle, offset, length = struct.unpack('>IHHQQI',exact(sock,28))
            if magic != REQUEST or length > MAX_REQUEST:
                raise ProtocolError('invalid or oversized transmission frame')
            payload = exact(sock,length) if cmd == 1 else None
            if cmd == 2:
                return 'client_disc',None
            disk.count['requests'] += 1
            disk.last = dict(command=cmd,flags=flags,offset=offset,length=length)
            err, response = 0, b''
            if (cmd in (0,1,6) and (offset > disk.size or length > disk.size-offset)) or (cmd==3 and (offset or length)):
                err = errno.EINVAL
            elif flags & ~({0:0,1:1,3:0,6:3}.get(cmd,0)):
                err = errno.EINVAL
            elif arm is not None and (cmd==3 or (cmd in (1,6) and flags & 1)) and (disk.dirty or length) and owned_marker(arm):
                return barrier(sock,disk,stats,arm,cmd,offset,length,payload,timeout)
            elif cmd == 0:
                response=disk.read(offset,length)
            elif cmd in (1,6):
                try:
                    disk.write(offset, bytes(length) if cmd==6 else payload, flags & 1)
                except CacheFull:
                    err=errno.ENOSPC
            elif cmd == 3:
                disk.flush()
            else:
                err=errno.EINVAL
            if err == errno.EINVAL:
                disk.count['invalid'] += 1
            if cmd != 0:
                stats.write('running',disk)
            sock.sendall(struct.pack('>IIQ',REPLY,err,handle))
            if response:
                sock.sendall(response)
    except (EOFError,ConnectionResetError,BrokenPipeError):
        return 'connection_lost',None


def server(args):
    os.umask(0o077)
    paths = [p.absolute() for p in (args.image,args.socket,args.stats)]
    image_path,socket_path,stats_path = paths
    if len(set(p.resolve() for p in paths)) != 3:
        raise ValueError('image, socket and stats must be distinct')
    if socket_path.exists() or socket_path.is_symlink() or stats_path.exists() or stats_path.is_symlink():
        raise ValueError('socket and stats must be fresh paths')
    arm=args.arm_file.absolute() if args.arm_file else None
    if arm is not None:
        markers=[arm,Path(str(arm)+'.cut')]
        if any(m.exists() or m.is_symlink() for m in markers) or len({p.resolve() for p in paths+markers})!=5:
            raise ValueError('arm and cut markers must be distinct fresh paths')
    if not 1<=args.barrier_timeout<=3600:
        raise ValueError('barrier timeout must be 1..3600 seconds')
    if not 1 <= args.max_dirty_mib <= 1024:
        raise ValueError('max dirty buffer must be 1..1024 MiB')
    if not stat.S_ISREG(os.lstat(image_path).st_mode):
        raise ValueError('existing regular test image required')
    fd=os.open(image_path,os.O_RDWR|os.O_CLOEXEC|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        st=os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size == 0 or st.st_size % SECTOR:
            raise ValueError('nonempty sector-aligned regular test image required')
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        disk=Disk(fd,st.st_size,args.max_dirty_mib<<20)
        info=dict(pid=os.getpid(),image=str(image_path),socket=str(socket_path),image_device=st.st_dev,
                  image_inode=st.st_ino,image_size=st.st_size,sector_size=SECTOR,max_dirty_mib=args.max_dirty_mib)
        stats=Stats(stats_path,info)
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as listener:
            listener.bind(str(socket_path))
            try:
                listener.listen(1)
                stats.write('ready',disk)
                while True:
                    client,_=listener.accept()
                    with client:
                        if hasattr(socket,'SO_PEERCRED'):
                            _,uid,_=struct.unpack('3i',client.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                            if uid!=os.geteuid():continue
                        try:
                            ready=negotiate(client,st.st_size)
                        except (EOFError,ConnectionResetError,BrokenPipeError,ProtocolError):
                            continue
                        if not ready:
                            continue
                        stats.write('running',disk)
                        try:
                            ended,detail=transmit(client,disk,stats,arm,args.barrier_timeout)
                            stats.write('disconnected',disk,durable=True,reason=ended,barrier=detail,**disk.discard())
                        except BaseException as exc:
                            stats.write('aborted',disk,reason=str(exc),**disk.discard())
                            raise
                        return
            finally:
                socket_path.unlink(missing_ok=True)
    finally:
        os.close(fd)


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    for name in ('image','socket','stats'):
        ap.add_argument('--'+name,type=Path,required=True)
    ap.add_argument('--max-dirty-mib',type=int,default=256)
    ap.add_argument('--arm-file',type=Path,help='fresh opt-in marker; create to pause the next dirty FLUSH/FUA; create MARKER.cut or disconnect to discard')
    ap.add_argument('--barrier-timeout',type=int,default=180)
    try:
        server(ap.parse_args())
    except (OSError,ValueError,ProtocolError) as e:
        print(str(e),file=sys.stderr)
        sys.exit(1)
