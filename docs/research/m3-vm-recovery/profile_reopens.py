"""Measure DB::open and check_integrity in fresh boots of copies of original cut images."""
import json
from contextlib import ExitStack
from pathlib import Path
from vm_trials import Guest, assert_equal, copy_image, dump, sha


def completed(record, result, phase, number):
    """Return whether `record` is the finished timing output for this case."""
    return (
        record.get('kind') == 'timing'
        and (record.get('phase'), record.get('round')) == (phase, number)
        and record.get('run') == result['run']
        and record.get('revision') == result['revision']
        and record.get('cut_image_sha256') == result['cut_image_sha256']
        and isinstance(record.get('open_ns'), int)
        and record['open_ns'] > 0
        and isinstance(record.get('integrity_ns'), int)
        and record['integrity_ns'] > 0
    )


def profile_case(root, phase, number):
    """Profile one cut image, or skip it when a previous run already did."""
    d = root / f'{phase}-{number}'
    result = json.loads((d / 'result.json').read_text())
    disk = d / 'disk.raw'
    assert_equal(sha(disk), result['cut_image_sha256'])
    fresh = d / 'profile.raw'
    out = d / 'profile'
    timing = out / 'timing.json'
    header = json.loads((d / 'open1/export.jsonl').read_text().splitlines()[0])
    if not out.is_symlink() and timing.is_file() and not timing.is_symlink():
        # A rerun after a later failure keeps completed measurements. Only a
        # timing record that describes this exact case and matches the first
        # export counts as completed; anything else stays an error.
        record = json.loads(timing.read_text())
        if not completed(record, result, phase, number):
            raise ValueError(f'unrecognized profiling output for {phase}-{number}')
        for key in ['run', 'revision', 'tables', 'rows', 'indexes', 'unique']:
            assert_equal(record[key], header[key])
        print(phase, number, record['open_ns'], record['integrity_ns'], flush=True)
        return
    # Reject any pre-existing file, directory, or dangling symlink so an
    # unrecognized or incomplete artifact is never overwritten.
    if fresh.exists() or fresh.is_symlink():
        raise ValueError('profiling image already exists')
    if out.exists() or out.is_symlink():
        raise ValueError('profiling output already exists')
    copy_image(disk, fresh)
    out.mkdir()
    with ExitStack() as stack:
        guest = Guest(stack, root, out, 'timing', result['run'], result['revision'], fresh)
        record = json.loads(guest.read())
        for key in ['run', 'revision', 'tables', 'rows', 'indexes', 'unique']:
            assert_equal(record[key], header[key])
        assert_equal(record['kind'], 'timing')
        if record['open_ns'] <= 0 or record['integrity_ns'] <= 0:
            raise ValueError('invalid recovery interval')
        guest.expect('finished ' + result['run'])
        guest.wait()
    record.update(phase=phase, round=number, cut_image_sha256=result['cut_image_sha256'])
    dump(timing, record)
    print(phase, number, record['open_ns'], record['integrity_ns'], flush=True)


def profile(root):
    for number in (1, 2, 3):
        for phase in ('prepared', 'preflush', 'withheld', 'confirmed'):
            profile_case(root, phase, number)


if __name__ == '__main__':
    profile(Path(__file__).resolve().parent)
