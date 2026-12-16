#!/usr/bin/python3
"""
Change tapes in the library for bkp.py.

Usage:
  changetape.py [--drive N] [--tapes A,B,C] HOST SNAPSHOT LEVEL INDEX_FILE
      Load the next tape and append  HOST:SNAPSHOT:VOLUME:0:LEVEL  to
      INDEX_FILE once it is ready. Called by tar as its --new-volume-script,
      and by bkp.py when a streamed (remote) backup reaches the end of a tape.

  changetape.py [--drive N] --load TAPE
      Make sure TAPE is in the drive: if another tape is there, return it
      to its slot first. A tape that is already loaded is left where it is.
      Used by bkp.py to put the first tape of a --tapes list in place.

  --drive N        library drive, 0 or 1 (default 1)
  --eod            after loading, move to the end of the data on the new
                   tape (append) and record that file number in the index
  --tapes A,B,C    the tapes this backup may use, in order: the next tape
                   is the one after the current tape in this list. Without
                   it, the next tape is `mtx next` (slot 22 -> I/O slot 23).

Without --eod, a newly loaded tape is written from its beginning, so
anything already on it is overwritten.

Running out of tapes: when the list is used up (or, without --tapes, there
is no next tape), changetape.py doesn't fail straight away. It records a
tape request in the database and waits, up to the tape_wait_hours setting,
for you to choose a tape: in the web interface, or with
    bkpdb.py tape DRIVE TAPE      (or: bkpdb.py tape DRIVE abort)
Meanwhile tar simply waits, so nothing already written is lost. Tapes that
already hold part of this backup (any tape in its index file) are refused.

Exits non-zero if anything fails, so tar (or bkp.py) stops instead of
writing on to the wrong tape.
"""

import argparse
import contextlib
import fcntl
import os
import re
import signal
import subprocess
import sys
import time

# Settings come from the shared database (bkpdb.py); configure() loads them.
# These are the built-in defaults, used only when there is no database.
TAPE_CHANGER = '/dev/tape/by-id/scsi-1IBM_3573-TL_00X2U78L8208_LL0'
# Library drives: mtx drive number ("Data Transfer Element N") -> that
# drive's non-rewinding device.
DRIVES = {
    0: None,
    1: '/dev/tape/by-id/scsi-90WT003871-nst',
}
DEFAULT_DRIVE = 1
MT = '/usr/bin/mt'
MTX = '/usr/sbin/mtx'

# `mtx next` stops at the last storage slot; after it, load the I/O slot.
# Only used without --tapes.
LAST_SLOT = 22
IO_SLOT = 23

# Only one process at a time talks to the changer: two drives changing
# tapes together would get "busy" from the library. Shared with bkp.py and
# bkpweb.py, which take it (shared) just to read mtx status.
CHANGER_LOCK = '/run/lock/bkp-changer.lock'
LOCK_TIMEOUT = 900   # seconds to wait for another tape change to finish

READY_TIMEOUT = 300  # seconds to wait for the drive after loading
TAPE_WAIT_HOURS = 24  # how long to wait for a tape when out of them
ANSWER_POLL = 5      # seconds between checks for an answer
POLL_INTERVAL = 5


class ChangeError(Exception):
    pass


class NeedTape(Exception):
    """No next tape to load: ask for one."""


try:
    import bkpdb
except ImportError:
    bkpdb = None
try:
    import tapelabel
except ImportError:
    tapelabel = None


def configure():
    global TAPE_CHANGER, DRIVES, DEFAULT_DRIVE, MT, MTX, LAST_SLOT, IO_SLOT, \
        CHANGER_LOCK, LOCK_TIMEOUT, READY_TIMEOUT, POLL_INTERVAL, TAPE_WAIT_HOURS
    if bkpdb is None:
        print('changetape: WARNING: bkpdb.py not found; built-in settings',
              file=sys.stderr)
        return
    try:
        cfg = bkpdb.config()
    except bkpdb.NoDatabase as e:
        print(f'changetape: WARNING: {e}; built-in settings', file=sys.stderr)
        return
    except bkpdb.DBError as e:
        raise ChangeError(str(e))
    TAPE_CHANGER, MT, MTX = cfg['tape_changer'], cfg['mt'], cfg['mtx']
    DRIVES, DEFAULT_DRIVE = cfg['drives'], cfg['default_drive']
    LAST_SLOT, IO_SLOT = cfg['last_slot'], cfg['io_slot']
    CHANGER_LOCK = cfg['lock_dir'] + 'bkp-changer.lock'
    LOCK_TIMEOUT = cfg['changer_lock_timeout']
    READY_TIMEOUT, POLL_INTERVAL = cfg['ready_timeout'], cfg['poll_interval']
    TAPE_WAIT_HOURS = cfg['tape_wait_hours']


def run(args):
    proc = subprocess.run(args, capture_output=True, text=True)
    if proc.returncode != 0:
        raise ChangeError(f'{" ".join(args)} exited with status '
                          f'{proc.returncode}: {proc.stderr.strip()}')
    return proc.stdout


@contextlib.contextmanager
def changer_lock():
    os.makedirs(os.path.dirname(CHANGER_LOCK), exist_ok=True)
    with open(CHANGER_LOCK, 'a') as f:
        deadline = time.monotonic() + LOCK_TIMEOUT
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() > deadline:
                    raise ChangeError('the tape library is busy (another '
                                      f'tape change took over {LOCK_TIMEOUT}s)')
                time.sleep(2)
        try:
            yield
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def mtx(*args):
    return run([MTX, '-f', TAPE_CHANGER, *map(str, args)])


_TAG = re.compile(r'VolumeTag\s*=\s*(\S+)')


def library():
    """Parse `mtx status`.

    Returns (drives, slots): drives maps drive number -> (tag, source slot)
    or None if empty; slots maps slot number -> tag, or None if empty.
    """
    drives, slots = {}, {}
    for line in mtx('status').splitlines():
        m = re.match(r'\s*Data Transfer Element (\d+):(\w+)', line)
        if m:
            if m.group(2) == 'Empty':
                drives[int(m.group(1))] = None
            else:
                tag = _TAG.search(line)
                src = re.search(r'Storage Element (\d+) Loaded', line)
                drives[int(m.group(1))] = (tag.group(1) if tag else None,
                                           int(src.group(1)) if src else None)
            continue
        m = re.match(r'\s*Storage Element (\d+)[^:]*:(\w+)', line)
        if m:
            tag = _TAG.search(line)
            slots[int(m.group(1))] = (tag.group(1) if tag and
                                      m.group(2) == 'Full' else None)
    return drives, slots


def in_drive(drive):
    """(tag, source slot) of the tape in `drive`, or (None, None)."""
    drives, _ = library()
    if drive not in drives:
        raise ChangeError(f'drive {drive} not found in mtx status')
    return drives[drive] or (None, None)


def wait_until_ready(device):
    """Wait until the drive can be opened (tape threaded and online)."""
    deadline = time.monotonic() + READY_TIMEOUT
    while True:
        if subprocess.run([MT, '-f', device, 'status'],
                          capture_output=True).returncode == 0:
            return
        if time.monotonic() > deadline:
            raise ChangeError(f'drive not ready {READY_TIMEOUT}s after load')
        time.sleep(POLL_INTERVAL)


def take_from_idle_drive(other, tag, src):
    """Tape `tag` was left in drive `other`: return it to its slot, but only
    if no job is using that drive (its drive lock is free)."""
    path = os.path.join(os.path.dirname(CHANGER_LOCK), f'bkp-drive{other}.lock')
    try:
        f = open(path, 'a+')
    except OSError:
        f = None
    with contextlib.ExitStack() as stack:
        if f is not None:
            stack.enter_context(f)
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                f.seek(0)
                who = f.read().strip()
                raise ChangeError(f'tape {tag} is in drive {other}, which is in use'
                                  + (f' ({who})' if who else ''))
        if src is None:
            raise ChangeError(f'tape {tag} is in drive {other} but mtx does not '
                              f'say which slot it came from')
        print(f'changetape: drive {other} is idle: returning {tag} to slot {src}',
              file=sys.stderr)
        mtx('unload', src, other)


def load(drive, device, tag):
    """Put tape `tag` in `drive`, returning any other tape to its slot.
    Returns True if a tape was loaded, False if `tag` was already there."""
    drives, slots = library()
    if drive not in drives:
        raise ChangeError(f'drive {drive} not found in mtx status')
    current = drives[drive]
    if current and current[0] == tag:
        return False
    for other, held in drives.items():
        if other != drive and held and held[0] == tag:
            take_from_idle_drive(other, tag, held[1])
            drives, slots = library()
    slot = next((s for s, t in slots.items() if t == tag), None)
    if slot is None:
        raise ChangeError(f'tape {tag} is not in the library')

    if current:
        cur_tag, src = current
        if src is None:
            raise ChangeError(f'drive {drive} holds {cur_tag} but mtx does '
                              f'not say which slot it came from')
        print(f'changetape: drive {drive}: returning {cur_tag} to slot {src}',
              file=sys.stderr)
        # mtx unload/load default to drive 0, so always name the drive.
        mtx('unload', src, drive)
    print(f'changetape: drive {drive}: loading {tag} from slot {slot}',
          file=sys.stderr)
    mtx('load', slot, drive)
    wait_until_ready(device)
    if in_drive(drive)[0] != tag:
        raise ChangeError(f'{tag} is not in drive {drive} after loading')
    return True


def next_tape(drive, device, tapes):
    """Load the next tape; return its tag."""
    old_tag, slot = in_drive(drive)
    if tapes:
        if old_tag not in tapes:
            # a tape given while waiting earlier in this run: ask again
            raise NeedTape(f'{old_tag} is full (it was not in the tape list)')
        i = tapes.index(old_tag)
        if i + 1 >= len(tapes):
            raise NeedTape(f'{old_tag} is full and was the last tape in the '
                           f'list {",".join(tapes)}')
        new_tag = tapes[i + 1]
        load(drive, device, new_tag)
        return new_tag

    print(f'changetape: drive {drive}: unloading {old_tag} (slot {slot})',
          file=sys.stderr)
    try:
        if slot == LAST_SLOT:
            mtx('unload', slot, drive)
            mtx('load', IO_SLOT, drive)
        else:
            mtx('next', drive)
    except ChangeError as e:
        raise NeedTape(f'no next tape after {old_tag} ({e})')
    wait_until_ready(device)
    new_tag, _ = in_drive(drive)
    if new_tag is None:
        raise NeedTape(f'no tape in drive {drive} after the change')
    if new_tag == old_tag:
        raise NeedTape(f'still on {old_tag} after the change')
    return new_tag


def tapes_in_index(index_file):
    """Tapes holding part of this run (any tape in its index file)."""
    used = set()
    try:
        with open(index_file) as f:
            for line in f:
                parts = line.strip().split(':')
                if len(parts) == 5:
                    used.add(parts[2])
    except OSError:
        pass
    return used


def wait_for_tape(drive, device, reason, host, snapshot, level, index_file,
                  check=lambda tag: None):
    """Ask for a tape (database tape request) and load the one chosen."""
    if bkpdb is None or TAPE_WAIT_HOURS <= 0:
        raise ChangeError(reason)
    try:
        conn = bkpdb.connect()
        bkpdb.ensure_schema(conn)
    except bkpdb.DBError as e:
        raise ChangeError(f'{reason} (and cannot ask for a tape: {e})')
    current, _ = in_drive(drive)
    used = tapes_in_index(index_file) | ({current} if current else set())
    pid = os.getpid()
    bkpdb.put_request(conn, drive, pid, host, snapshot, level, current,
                      reason, used)
    print(f'changetape: drive {drive}: WAITING for a tape: {reason}. Choose one '
          f'in the web interface, or run: bkpdb.py tape {drive} TAPE '
          f'(or abort)', file=sys.stderr, flush=True)
    deadline = time.monotonic() + TAPE_WAIT_HOURS * 3600
    try:
        while True:
            req = bkpdb.requests(conn).get(drive)
            answer = req and req['answer']
            if answer == 'abort':
                raise ChangeError(f'{reason}; given up (abort chosen)')
            if answer:
                if answer in used:
                    bkpdb.request_problem(conn, drive, f'{answer} already holds '
                                          f'part of this backup')
                    continue
                try:
                    with changer_lock():
                        load(drive, device, answer)
                except ChangeError as e:
                    bkpdb.request_problem(conn, drive, f'{answer}: {e}')
                    print(f'changetape: drive {drive}: could not use {answer}: '
                          f'{e}; still waiting', file=sys.stderr, flush=True)
                    continue
                problem = check(answer)
                if problem:
                    bkpdb.request_problem(conn, drive, problem)
                    print(f'changetape: drive {drive}: cannot use {answer}: '
                          f'{problem}; still waiting', file=sys.stderr, flush=True)
                    continue
                print(f'changetape: drive {drive}: loaded {answer} as chosen',
                      file=sys.stderr, flush=True)
                return answer
            if time.monotonic() > deadline:
                raise ChangeError(f'{reason}; no tape was chosen within '
                                  f'{TAPE_WAIT_HOURS} h')
            time.sleep(ANSWER_POLL)
    finally:
        try:
            bkpdb.clear_request(conn, drive, pid)
        finally:
            conn.close()


def tape_list(text):
    tapes = [t.strip() for t in text.split(',') if t.strip()]
    if not tapes:
        raise argparse.ArgumentTypeError('empty tape list')
    if len(set(tapes)) != len(tapes):
        raise argparse.ArgumentTypeError('a tape is listed twice')
    return tapes


def main(argv):
    configure()
    p = argparse.ArgumentParser(prog='changetape.py',
                                description='Change tapes for bkp.py.')
    p.add_argument('--drive', type=int, choices=sorted(DRIVES),
                   default=DEFAULT_DRIVE)
    p.add_argument('--tapes', type=tape_list)
    p.add_argument('--load', metavar='TAPE')
    p.add_argument('--eod', action='store_true')
    p.add_argument('rest', nargs='*', metavar='HOST SNAPSHOT LEVEL INDEX_FILE')
    args = p.parse_args(argv[1:])
    if args.load and args.rest or not args.load and len(args.rest) != 4:
        p.error('give either --load TAPE, or HOST SNAPSHOT LEVEL INDEX_FILE')

    device = DRIVES[args.drive]
    if device is None:
        raise ChangeError(f'no device configured for drive {args.drive} '
                          f'(bkpdb.py drive {args.drive} /dev/...)')

    if args.load:
        with changer_lock():
            load(args.drive, device, args.load)
        return 0

    host, snapshot, level, index_file = args.rest

    def writable(tag):
        """None if `tag` (just loaded) may be written, else why not. Gets
        it into position (after its label, if it has one)."""
        if args.eod or tapelabel is None:
            return None
        try:
            tapelabel.prepare_for_write(
                MT, device, tag,
                say=lambda m: print(f'changetape: drive {args.drive}: {m}',
                                    file=sys.stderr, flush=True))
        except tapelabel.LabelError as e:
            return str(e)
        return None

    try:
        with changer_lock():
            new_tag = next_tape(args.drive, device, args.tapes)
        problem = writable(new_tag)
        if problem:
            raise NeedTape(problem)
    except NeedTape as need:
        new_tag = wait_for_tape(args.drive, device, str(need), host, snapshot,
                                level, index_file, check=writable)
    filenum = file_number(device)
    if args.eod:
        try:
            run([MT, '-f', device, 'eom'])
        except ChangeError as e:
            raise ChangeError(f'{new_tag}: could not move to the end of data '
                              f'({e}); a blank tape cannot be appended to')
        filenum = file_number(device)
    print(f'changetape: drive {args.drive}: now on {new_tag}, file {filenum}',
          file=sys.stderr)
    with open(index_file, 'a') as f:
        f.write(f'{host}:{snapshot}:{new_tag}:{filenum}:{level}\n')
    return 0


def file_number(device):
    for line in run([MT, '-f', device, 'status']).splitlines():
        m = re.search(r'file number\s*=\s*(-?\d+)', line, re.IGNORECASE)
        if m:
            return m.group(1)
    raise ChangeError('file number not found in mt status')


def _terminate(signum, frame):
    # Cancelled (e.g. from the web interface): fail, and clean up on the way.
    raise ChangeError('cancelled (SIGTERM)')


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, _terminate)
    try:
        sys.exit(main(sys.argv))
    except (ChangeError, OSError) as e:
        print(f'changetape: ERROR: {e}', file=sys.stderr)
        sys.exit(1)
