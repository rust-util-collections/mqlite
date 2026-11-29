"""Measure DB::open and check_integrity in fresh boots of copies of original cut images."""
import json
import os
from contextlib import ExitStack
from pathlib import Path
import subprocess
from vm_trials import Guest, assert_equal, dump, sha

root=Path(__file__).resolve().parent
for number in (1,2,3):
    for phase in ('prepared','preflush','withheld','confirmed'):
        d=root/f'{phase}-{number}'
        result=json.loads((d/'result.json').read_text())
        disk=d/'disk.raw'
        assert_equal(sha(disk),result['cut_image_sha256'])
        fresh=d/'profile.raw'
        if fresh.exists(): raise ValueError('profiling image already exists')
        subprocess.run(['cp','--sparse=always','--reflink=auto',str(disk),str(fresh)],check=True)
        out=d/'profile';out.mkdir()
        with ExitStack() as stack:
            guest=Guest(stack,root,out,'timing',result['run'],result['revision'],fresh)
            record=json.loads(guest.read())
            header=json.loads((d/'open1/export.jsonl').read_text().splitlines()[0])
            for key in ['run','revision','tables','rows','indexes','unique']:
                assert_equal(record[key],header[key])
            assert_equal(record['kind'], 'timing')
            if record['open_ns'] <= 0 or record['integrity_ns'] <= 0:
                raise ValueError('invalid recovery interval')
            guest.expect('finished '+result['run']);guest.wait()
        record.update(phase=phase,round=number,cut_image_sha256=result['cut_image_sha256'])
        dump(out/'timing.json',record)
        print(phase,number,record['open_ns'],record['integrity_ns'],flush=True)
