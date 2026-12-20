#!/usr/bin/python3
"""
Back up ZFS snapshots to the LTO tape library.

Usage: bkp.py [-s SNAPSHOT] HOST LEVEL
       bkp.py HOST LEVEL [SNAPSHOT]          (older form, same meaning)
       bkp.py --source PATH|DATASET@SNAP [--method tar|zfs] HOST oneshot

  HOST         a host from the database (e.g. 'local', 'nas'): which
               entries of the dataset list to back up
  LEVEL        one of:
                 full        full backup (also saves a .snar for 'tar'
                             datasets, so later .snar differentials can
                             use it as their base)
                 SNAPNAME    zfs diff differential from base snapshot
                             SNAPNAME (zfs send -i for 'zfs' datasets)
                 snar        .snar differential from the newest earlier
                             backup, full or .snar differential
                 snar=NAME   .snar differential from the backup of
                             snapshot NAME, full or .snar differential;
                             the snapshot itself may be gone
  -s SNAPSHOT  source snapshot to back up, for full and differential runs
               (default: the newest snapshot, which must have the same
               name on every dataset); also how to resume a failed run
  -d DRIVE     library drive to write to, 0 or 1 (default 1); tape
               changes during the run happen in the same drive
  -t A,B,C     tapes (barcodes) this backup may use, in order. The run
               starts on A: if A isn't in the drive, the tape there goes
               back to its slot and A is loaded. When a tape fills, the
               next one in the list is loaded; if the list runs out, the
               backup fails. A tape loaded by the script is written from
               its beginning (overwriting it); a tape that was already in
               the drive is written at its current position.
               Without -t: the tape in the drive, then `mtx next`.
  --eod        append: on every tape this run writes to (the first one and
               any it changes to), move to the end of the existing data
               before writing, so nothing on the tape is overwritten. A
               blank tape can't be used this way (there is no end of data
               to find); leave --eod off for those.
  -f LIST      dataset list: a list name from the database (default: the
               'default_fslist' setting), or a file path; with no
               database, the default is /root/bkp/tapefs.txt
  --skip-zfs   .snar levels only work for 'tar' datasets: without this
               flag a run that includes 'zfs' datasets is refused

One-shot backups (LEVEL 'oneshot') write one directory, or one ZFS
snapshot, from HOST to tape: no dataset list, no .snar, no differentials.
  --source PATH          a directory (backed up live, as it is; snapshot it
                         first if it changes while being read)
  --source DATASET@SNAP  a ZFS snapshot: its .zfs/snapshot directory with
                         tar, or the snapshot itself with --method zfs (a
                         full zfs send stream, staged on the SSD and then
                         written to tape as one file inside a tar archive;
                         restore with: tar -xf ... and zfs receive)
Drive, tape list, --eod, waiting for tapes and positioning work as usual.
Each one-shot gets its own index file, HOST-oneshot-YYYYMMDD-HHMMSS.txt,
with the source in place of the snapshot and level oneshot-tar or
oneshot-zfs.

Before anything is written to tape, every dataset is checked: the source
snapshot must exist and, for a differential, the base (snapshot or .snar)
must exist and be older than the source.

Examples:
  bkp.py local full                          newest snapshot, full
  bkp.py -s 20261101030001 local full        that snapshot, full
  bkp.py -s 20261201030001 nas 20261101030001
                                             zfs diff differential 1101 -> 1201
  bkp.py nas snar=20261101030001           .snar differential from the
                                             1101 backup (full or differential)
  bkp.py --skip-zfs local snar               .snar differential from the latest
                                             backup; skips 'zfs' datasets
  bkp.py -d 0 local full                     full, written in drive 0
  bkp.py --source /srv/scans local oneshot   one-shot of a directory
  bkp.py --source tank/vm@before-upgrade --method zfs nas oneshot
                                             one-shot zfs send of a snapshot
  bkp.py -t ABC001L8,ABC002L8 -f media nas full
                                             full of the datasets in list
                                             'media', on those two tapes only

.snar differentials record their base in the index as 'snar=NAME'. To
restore one, follow the chain back to its full in the index files, then
extract in order, oldest first, with -G so deletions and renames apply:
    tar -xvpf <full>  ;  tar -xvp -G -f <diff 1>  ;  tar -xvp -G -f <diff 2> ...
The .snar files themselves are in SNAR_DIR and are not needed to restore.

Settings, drives, hosts and dataset lists live in the shared database
(see bkpdb.py; edit them in the web interface or with bkpdb.py). If the
database is missing, bkp.py warns and uses built-in defaults; then give the
dataset list as a file with -f.

A dataset list has one entry per dataset:  host:dataset:method
  method 'tar'  file-level tar of the dataset's .zfs/snapshot directory
  method 'zfs'  zfs send stream, staged on the SSD, then tarred to tape

The script exits non-zero on any failure, and stops at the first one,
because the tape position after a failed write is uncertain.

Each dataset's index line is written to the index file before its backup
starts (changetape.py gets the same file when it swaps volumes). If the
backup then fails, that line is also written to <index file>.failed.

Differential restore scripts must be run from the root of the restored
filesystem BEFORE the differential's files are extracted: extract just
the .bkp/...-restore-....sh member first, run it, then extract the rest.

How backups reach the tape: tar writes the archive to stdout (on this
machine, or on a remote host through bkp-tape.py and ssh), and this script
writes it to tape in fixed records. When a tape fills, it changes tapes with
changetape.py (which adds the index line) and carries on. A backup is one
plain tar stream cut across tapes, NOT a tar multi-volume archive. On the
way, the stream's tar headers are read into the catalog (catalog.py), with
where each part of the stream is, so restore.py can restore single files.
Restore by hand by joining the pieces in index order, e.g.
    { dd if=$TAPE bs=256k; <load next tape>; dd if=$TAPE bs=256k; } | tar -xvf -
(Local backups made before December 2026 that span tapes are tar
multi-volume archives instead; restore those with tar -M.)
"""

import argparse
import errno
import fcntl
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections import namedtuple

# --- Configuration ----------------------------------------------------------

# Settings normally come from the shared database (bkpdb.py: settings,
# drives, hosts, dataset lists); configure() loads them at start-up. The
# values below are only the built-in defaults, used when there is no
# database, so that a backup can still run.

TAPE_CHANGER = '/dev/tape/by-id/YOUR-CHANGER-ID'
# Library drives: mtx drive number ("Data Transfer Element N") -> that
# drive's non-rewinding device.
DRIVES = {
    0: None,
    1: '/dev/tape/by-id/YOUR-DRIVE-ID-nst',
}
DEFAULT_DRIVE = 1

# The drive in use; set by select_drive() from -d/--drive.
DRIVE_ELEMENT = DEFAULT_DRIVE
TAPE_NST = DRIVES[DEFAULT_DRIVE]

MT = '/usr/bin/mt'
MTX = '/usr/sbin/mtx'

# Dataset list: a list name in the database, or a file path.
DEFAULT_FSLIST = 'tapefs'
FSLIST_FILE = '/root/bkp/tapefs.txt'   # used when there's no database
FSLIST = None                          # chosen for this run (-f)
VOL_DIR = '/root/bkp/tape/vol/'
SSD_TMP = '/var/tmp/bkp-staging/'
BKP_DIR = '/.bkp/'
CHANGE_SCRIPT = '/root/bkp/changetape.py'

# GNU tar snapshot files for .snar differentials, kept on this machine.
# Remote backups use the same path on the remote host as a scratch copy.
SNAR_DIR = '/root/bkp/tape/snar/'
# Each ZFS snapshot is mounted with its own device number; without this,
# tar would treat every directory as new and dump everything every time.
# --warning=no-new-directory: don't list every directory as "Directory is
# new" (on a full, that's all of them). It must come after -v (TAR_FLAGS),
# which turns those messages back on; tar_command() puts it there.
SNAR_FLAGS = ['--no-check-device', '--warning=no-new-directory']

BLOCK_SIZE = '512'                      # tar -b: 512 x 512 bytes per record
RECORD = int(BLOCK_SIZE) * 512          # bytes per tape write
# --totals: tar ends each dataset with "Total bytes written: N (size, rate)".
TAR_FLAGS = ['--format=posix', '--totals', '-cpvf']  # f: tape device next

# Script on remote hosts that writes a tar stream to stdout:
#   bkp-tape.py SNAPDIR [INCFILE SCRIPTFILE]
REMOTE_TAR = '/root/bkp/bkp-tape.py'

# Backup hosts: None runs locally, anything else is an ssh destination.
HOSTS = {
    'local': None,
}

try:
    import bkpdb
except ImportError:                    # bkpdb.py missing: built-in defaults
    bkpdb = None
try:
    import tapelabel                   # tape labels and protection
except ImportError:
    tapelabel = None
try:
    import catalog                     # what's in each backup, for restores
except ImportError:
    catalog = None

DB_PATH = None                         # database in use, or None


def configure():
    """Load settings, drives and hosts from the database, if there is one."""
    global TAPE_CHANGER, DRIVES, DEFAULT_DRIVE, DRIVE_ELEMENT, TAPE_NST, MT, \
        MTX, VOL_DIR, SSD_TMP, BKP_DIR, CHANGE_SCRIPT, SNAR_DIR, BLOCK_SIZE, \
        RECORD, REMOTE_TAR, HOSTS, LOCK_DIR, DEFAULT_FSLIST, DB_PATH
    if bkpdb is None:
        print('WARNING: bkpdb.py not found; using built-in settings',
              file=sys.stderr)
        return
    try:
        cfg = bkpdb.config()
    except bkpdb.NoDatabase as e:
        print(f'WARNING: {e}; using built-in settings', file=sys.stderr)
        return
    except bkpdb.DBError as e:
        raise BackupError(str(e))
    DB_PATH = bkpdb.DB_PATH
    TAPE_CHANGER, MT, MTX = cfg['tape_changer'], cfg['mt'], cfg['mtx']
    DRIVES, DEFAULT_DRIVE = cfg['drives'], cfg['default_drive']
    HOSTS = cfg['hosts']
    VOL_DIR, SSD_TMP, BKP_DIR = cfg['vol_dir'], cfg['ssd_tmp'], cfg['bkp_dir']
    SNAR_DIR, LOCK_DIR = cfg['snar_dir'], cfg['lock_dir']
    CHANGE_SCRIPT, REMOTE_TAR = cfg['change_script'], cfg['remote_tar']
    BLOCK_SIZE = str(cfg['block_size'])
    RECORD = int(BLOCK_SIZE) * 512
    DEFAULT_FSLIST = cfg['default_fslist']
    if catalog:
        catalog.CATALOG_DB = cfg['catalog_db']
    DRIVE_ELEMENT = DEFAULT_DRIVE
    TAPE_NST = DRIVES.get(DEFAULT_DRIVE)


# --- Running commands -------------------------------------------------------


class BackupError(Exception):
    pass


def on_host(host, args):
    """Return `args` wrapped so they run on `host`."""
    remote = HOSTS[host]
    if remote is None:
        return list(args)
    return ['ssh', remote, shlex.join(args)]


def run(args):
    """Run a command and return its stdout lines. Fails on a non-zero exit."""
    try:
        proc = subprocess.run(args, capture_output=True, text=True)
    except FileNotFoundError:
        raise BackupError(f'command not found: {args[0]}')
    if proc.returncode != 0:
        raise BackupError(f'{shlex.join(args)} exited with status '
                          f'{proc.returncode}: {proc.stderr.strip()}')
    if proc.stderr.strip():  # warnings, ssh banners: show them, don't fail
        print(proc.stderr.strip(), file=sys.stderr)
    return proc.stdout.splitlines()


def run_live(args, stdout=None):
    """Run a long command with its output shown. Fails on a non-zero exit."""
    print('+', shlex.join(args), flush=True)
    try:
        rc = subprocess.run(args, stdout=stdout).returncode
    except FileNotFoundError:
        raise BackupError(f'command not found: {args[0]}')
    if rc != 0:
        raise BackupError(f'{args[0]} exited with status {rc}')


# --- Configuration file and ZFS queries -------------------------------------


def fslist_is_file(name):
    return '/' in name or name.endswith('.txt')


def describe_fslist():
    return (f'file {FSLIST}' if fslist_is_file(FSLIST)
            else f'list {FSLIST!r} in {DB_PATH}')


def read_fslist(host):
    """Return [(dataset, method)] for `host` from the chosen dataset list:
    a list in the database, or a host:dataset:method file."""
    if fslist_is_file(FSLIST):
        all_entries = []
        with open(FSLIST) as f:
            for n, line in enumerate(f, 1):
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                parts = line.split(':')
                if len(parts) != 3 or parts[2] not in ('tar', 'zfs'):
                    raise BackupError(f'{FSLIST} line {n}: expected '
                                      f'host:dataset:tar|zfs, got {line!r}')
                all_entries.append(tuple(parts))
    else:
        if DB_PATH is None:
            raise BackupError(f'no database, so no dataset list {FSLIST!r}: '
                              f'give a file with -f /path/to/list.txt')
        try:
            conn = bkpdb.connect(DB_PATH)
            try:
                all_entries = bkpdb.fslist(conn, FSLIST)
            finally:
                conn.close()
        except bkpdb.DBError as e:
            raise BackupError(str(e))
    entries = [(ds, method) for h, ds, method in all_entries if h == host]
    if not entries:
        raise BackupError(f'no datasets for {host!r} in {describe_fslist()}')
    return entries


def list_snapshots(host, dataset):
    """Return the dataset's snapshot names (after the @), oldest first."""
    names = run(on_host(host, ['zfs', 'list', '-H', '-t', 'snapshot',
                               '-o', 'name', '-s', 'creation', '-d', '1',
                               dataset]))
    return [n.split('@', 1)[1] for n in names if '@' in n]


def pick_snapshot(host, dataset, wanted, level):
    """Return the source snapshot name for `dataset`, checked against LEVEL.

    `wanted` None means the newest. For a differential, the base snapshot
    (LEVEL) must exist and be older than the source.
    """
    snaps = list_snapshots(host, dataset)
    if not snaps:
        raise BackupError(f'{host}:{dataset} has no snapshots')
    if wanted is None:
        source = snaps[-1]
    elif wanted in snaps:
        source = wanted
    else:
        raise BackupError(f'{host}:{dataset}@{wanted} does not exist')

    if level != 'full' and not is_snar(level):
        if level not in snaps:
            raise BackupError(f'base snapshot {host}:{dataset}@{level} '
                              f'does not exist')
        if snaps.index(level) >= snaps.index(source):
            raise BackupError(f'base snapshot {dataset}@{level} is not older '
                              f'than source {dataset}@{source}')
    return source


def snapshot_creation(host, snapshot):
    """Creation time of `snapshot` (dataset@name), in Unix seconds."""
    out = run(on_host(host, ['zfs', 'get', '-Hp', '-o', 'value', 'creation',
                             snapshot]))
    try:
        return int(out[0])
    except (IndexError, ValueError):
        raise BackupError(f'could not read creation time of {snapshot}')


# --- .snar differentials ----------------------------------------------------
#
# A GNU tar snapshot file (.snar) records what a backup contained. Every
# full backup of a 'tar' dataset writes one, and so does every .snar
# differential, so a differential can be based on the full or on any
# earlier differential. The base snapshot itself is never looked at, so it
# can be deleted.
#
# tar stamps the .snar with the time tar ran and next time takes only files
# changed after it. We back up a snapshot taken earlier than that, so the
# stamp is rewritten to the snapshot's creation time; otherwise files
# changed between the snapshot and the tar run would never be backed up.


def is_snar(level):
    return level == 'snar' or level.startswith('snar=')


def snar_file(host, dataset, snap):
    return f'{SNAR_DIR}{host}-{dataset.replace("/", "-")}@{snap}.snar'


def _split_snar(data, path):
    """Split a format-2 .snar into (header line, seconds, rest)."""
    head, _, rest = data.partition(b'\n')
    parts = rest.split(b'\0', 2)
    if (not head.startswith(b'GNU tar-') or not head.endswith(b'-2')
            or len(parts) < 3 or not parts[0].isdigit()):
        raise BackupError(f'{path} is not a GNU tar snapshot file (format 2)')
    return head, int(parts[0]), parts[2]


def read_snar_time(path):
    with open(path, 'rb') as f:
        return _split_snar(f.read(4096), path)[1]


def set_snar_time(path, seconds):
    with open(path, 'rb') as f:
        head, _, records = _split_snar(f.read(), path)
    tmp = path + '.stamp'
    with open(tmp, 'wb') as f:
        f.write(head + b'\n' + str(seconds).encode() + b'\0' + b'0\0' + records)
    os.replace(tmp, path)


def pick_snar_base(host, dataset, source, source_time, wanted):
    """Return (base snapshot name, .snar path) for a .snar differential.

    `wanted` None means the newest backup (full or differential) of this
    dataset that is older than the source.
    """
    prefix = f'{host}-{dataset.replace("/", "-")}@'
    found = {}
    for name in os.listdir(SNAR_DIR):
        if name.startswith(prefix) and name.endswith('.snar'):
            found[name[len(prefix):-len('.snar')]] = SNAR_DIR + name

    if wanted is not None:
        if wanted not in found:
            raise BackupError(f'no .snar for {host}:{dataset}@{wanted} in '
                              f'{SNAR_DIR} (only full and .snar backups '
                              f'made by this version write one)')
        if read_snar_time(found[wanted]) >= source_time:
            raise BackupError(f'base backup {dataset}@{wanted} is not older '
                              f'than source {dataset}@{source}')
        return wanted, found[wanted]

    older = [(read_snar_time(path), name, path)
             for name, path in found.items() if name != source]
    older = [o for o in older if o[0] < source_time]
    if not older:
        raise BackupError(f'no earlier full or .snar backup of '
                          f'{host}:{dataset} to base a differential on')
    _, name, path = max(older)
    return name, path


def mountpoint(host, dataset):
    out = run(on_host(host, ['zfs', 'get', '-H', '-o', 'value',
                             'mountpoint', dataset]))
    mp = out[0].strip() if out else ''
    if not mp.startswith('/'):
        raise BackupError(f'{dataset} on {host} has no usable mountpoint '
                          f'({mp!r})')
    return mp


def snapshot_dir(mp, snap):
    return mp.rstrip('/') + '/.zfs/snapshot/' + snap


# --- Tape library -----------------------------------------------------------


def select_drive(drive):
    global DRIVE_ELEMENT, TAPE_NST
    if DRIVES.get(drive) is None:
        raise BackupError(f'no device configured for drive {drive} (set it '
                          f'in the web interface, or: bkpdb.py drive {drive} '
                          f'/dev/...)')
    DRIVE_ELEMENT, TAPE_NST = drive, DRIVES[drive]


# One backup per drive at a time, whoever starts it (cron, web, shell).
LOCK_DIR = '/run/lock/'
_drive_lock = None


def lock_drive(drive):
    global _drive_lock
    if _drive_lock and _drive_lock[0] == drive:
        return                   # this process already holds it
    os.makedirs(LOCK_DIR, exist_ok=True)
    path = f'{LOCK_DIR}bkp-drive{drive}.lock'
    f = open(path, 'a+')
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        f.seek(0)
        raise BackupError(f'drive {drive} is in use by another backup '
                          f'({f.read().strip() or path})')
    f.seek(0)
    f.truncate()
    f.write(f'pid {os.getpid()}: {shlex.join(sys.argv)}\n')
    f.flush()
    _drive_lock = (drive, f)     # held until this process exits


# Bytes this process has written to / read from tape, published about once a
# second in <lock dir>bkp-drive<N>.progress for the web page's rate display
# (counting the process's total I/O would include the catalog database).
_progress = {'written': 0, 'read': 0, 'at': 0.0, 'path': None}


def note_progress(kind, n, force=False):
    _progress[kind] += n
    now = time.monotonic()
    if not _drive_lock or (now - _progress['at'] < 1 and not force):
        return
    _progress['at'] = now
    path = f'{LOCK_DIR}bkp-drive{_drive_lock[0]}.progress'
    try:
        tmp = f'{path}.{os.getpid()}'
        with open(tmp, 'w') as f:
            f.write(f"pid {os.getpid()}\nwritten {_progress['written']}\n"
                    f"read {_progress['read']}\n")
        os.replace(tmp, path)
        _progress['path'] = path
    except OSError:
        pass


def mtx_status():
    """mtx status, read while no tape change is going on (see CHANGER_LOCK
    in changetape.py)."""
    path = LOCK_DIR + 'bkp-changer.lock'
    os.makedirs(LOCK_DIR, exist_ok=True)
    with open(path, 'a') as f:
        deadline = time.monotonic() + 900
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() > deadline:
                    raise BackupError('the tape library stayed busy for 15 min')
                time.sleep(2)
        try:
            return run([MTX, '-f', TAPE_CHANGER, 'status'])
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def loaded_volume():
    drive = f'Data Transfer Element {DRIVE_ELEMENT}:'
    for line in mtx_status():
        if drive in line:
            if 'Empty' in line:
                raise BackupError(f'no tape loaded in drive {DRIVE_ELEMENT}')
            m = re.search(r'VolumeTag\s*=\s*(\S+)', line)
            if not m:
                raise BackupError(f'loaded tape has no barcode: {line.strip()}')
            return m.group(1)
    raise BackupError(f'{drive!r} not found in mtx status')


def tape_file_number():
    for line in run([MT, '-f', TAPE_NST, 'status']):
        m = re.search(r'file number\s*=\s*(-?\d+)', line, re.IGNORECASE)
        if m:
            return m.group(1)
    raise BackupError('file number not found in mt status')


def seek_eod():
    """Move to the end of the data on the tape, for appending. Returns the
    file number there."""
    try:
        run([MT, '-f', TAPE_NST, 'eom'])
    except BackupError as e:
        raise BackupError(f'could not find the end of data on this tape: a '
                          f'blank tape has none (write to it without --eod / '
                          f'eod). mt said: {e}')
    return tape_file_number()


def seek_file(n):
    """Move to the start of file `n` (0 = beginning of the tape)."""
    run([MT, '-f', TAPE_NST, 'rewind'])
    if n:
        try:
            run([MT, '-f', TAPE_NST, 'fsf', str(n)])
        except BackupError as e:
            raise BackupError(f'there is no file {n} on this tape (its data ends '
                              f'at file {tape_file_number()}). mt said: {e}')
    pos = tape_file_number()
    if pos != str(n):
        raise BackupError(f'asked for file {n}, but the tape is at file {pos} '
                          f'(is there a file {n} on this tape?)')
    return pos


# --- Differentials: zfs diff -> include list + restore script ---------------

# op: '+' added, '-' removed, 'M' modified, 'R' renamed
# kind: zfs diff -F type; '/' is a directory, 'F' a file, '@' a symlink, ...
# path: relative to the dataset root (old name, for R); new: new name, for R
Change = namedtuple('Change', 'op kind path new links', defaults=(None,))
DIR = '/'

_ESCAPE = re.compile(rb'\\0([0-7]{3})')


def unescape(raw):
    """Undo zfs diff's \\0ooo escapes. Non-UTF-8 bytes survive as surrogates."""
    return _ESCAPE.sub(lambda m: bytes([int(m.group(1), 8)]), raw) \
        .decode('utf-8', 'surrogateescape')


def relative(path, mp):
    if path == mp:
        return ''
    prefix = mp if mp.endswith('/') else mp + '/'
    if not path.startswith(prefix):
        raise BackupError(f'zfs diff path {path!r} is outside {mp}')
    return path[len(prefix):]


def parse_diff_line(raw, mp):
    """Parse one line of `zfs diff -F -h` output, or return None to skip it."""
    raw = raw.rstrip(b'\n')
    if not raw or b'<xattrdir>' in raw or b'(on_delete_queue)' in raw:
        return None
    # Split before unescaping: tabs, spaces and newlines in names are escaped.
    fields = raw.split(b'\t')
    links = None
    if len(fields) == 4 and re.fullmatch(rb'\([+-]\d+\)', fields[3]):
        # a file whose link count changed: 'M F path (-1)'. For a removed
        # hard link the path is the removed name (see link_removals).
        links = int(fields[3][1:-1])
        fields = fields[:3]
    if len(fields) != 3:
        raise BackupError(f'unexpected zfs diff line: {raw!r}')
    op, kind = fields[0].decode(), fields[1].decode()
    if op == 'R':
        old, sep, new = fields[2].partition(b' -> ')
        if not sep:
            raise BackupError(f'unexpected zfs diff rename: {raw!r}')
        return Change(op, kind, relative(unescape(old), mp),
                      relative(unescape(new), mp))
    return Change(op, kind, relative(unescape(fields[2]), mp), None, links)


_MISSING_PY = ('import os, sys\n'
               'os.chdir(sys.argv[1])\n'
               'for n in sys.stdin.buffer.read().split(b"\\0"):\n'
               '    if n and not os.path.lexists(n):\n'
               '        sys.stdout.buffer.write(n + b"\\0")\n')


def link_removals(host, snapdir, changes):
    """zfs diff shows a removed hard link (the file lives on under another
    name) as 'M F removed-name (-1)'. Turn those whose name is gone from
    the new snapshot into removals; keep the rest as modified."""
    cands = [c for c in changes if c.op == 'M' and c.links and c.links < 0
             and c.kind != DIR]
    if not cands:
        return changes
    names = b'\0'.join(_encode(c.path) for c in cands)
    r = subprocess.run(on_host(host, ['python3', '-c', _MISSING_PY, snapdir]),
                       input=names, capture_output=True)
    if r.returncode != 0:
        raise BackupError(f'checking removed hard links in {snapdir}: '
                          f'{r.stderr.decode(errors="replace").strip()}')
    gone = {n for n in r.stdout.split(b'\0') if n}
    out = []
    for c in changes:
        if c in cands and _encode(c.path) in gone:
            out.append(Change('-', c.kind, c.path, None))
        else:
            out.append(c)
    n = sum(1 for c in cands if _encode(c.path) in gone)
    if n:
        print(f'{n} removed hard link{"s" if n != 1 else ""} (the files live on '
              f'under other names)', flush=True)
    return out


def read_diff(host, base, snapshot, mp):
    args = on_host(host, ['zfs', 'diff', '-F', '-h', base, snapshot])
    print('+', shlex.join(args), flush=True)
    changes = []
    with tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=err)
        try:
            for raw in proc.stdout:
                change = parse_diff_line(raw, mp)
                if change:
                    changes.append(change)
        except BaseException:
            proc.kill()
            proc.wait()
            raise
        proc.stdout.close()
        rc = proc.wait()
        if rc != 0:
            err.seek(0)
            raise BackupError(f'zfs diff {base} {snapshot} exited with status '
                              f'{rc}: {err.read().decode(errors="replace").strip()}')
    return changes


def _depth(path):
    return path.count('/')


def _remap(path, moves):
    """Where `path` (an old name) is after the directory moves so far."""
    for src, dst in moves:
        if path == src or path.startswith(src + '/'):
            path = dst + path[len(src):]
    return path


def plan_differential(changes):
    """Work out what goes on tape and what the restore script must do.

    Returns (files_to_tar, script_lines). Paths are relative to the dataset
    root. The script runs before the differential's files are extracted:
      1. move renamed directories (old contents are not on tape)
      2. remove deleted files and the old names of renamed files
      3. remove deleted directories, deepest first
      4. create new directories (so empty ones exist)
    """
    # Every path that exists in the new snapshot because of this diff.
    present = {c.path for c in changes if c.op in '+M'}
    present |= {c.new for c in changes if c.op == 'R'}

    # On tape: every new or modified non-directory, and every renamed one:
    # zfs diff reports a file that was renamed *and* modified only as R.
    to_tar = {c.path for c in changes if c.op in '+M' and c.kind != DIR}
    to_tar |= {c.new for c in changes if c.op == 'R' and c.kind != DIR}

    # Directory moves, parents first. Each source is adjusted for the
    # moves before it, so nested renames (a->b, a/c->b/d) work.
    dir_renames = sorted((c for c in changes if c.op == 'R' and c.kind == DIR),
                         key=lambda c: (_depth(c.path), _depth(c.new), c.new))
    moves = []
    for c in dir_renames:
        moves.append((_remap(c.path, moves), c.new))

    remove_files = set()
    remove_dirs = set()
    for c in changes:
        if c.op not in '-R':
            continue
        path = _remap(c.path, moves)
        if path in present or path == '':
            continue  # name reused in the new snapshot; tar will overwrite
        if c.kind == DIR:
            if c.op == '-':
                remove_dirs.add(path)
        else:
            remove_files.add(path)

    new_dirs = sorted(c.path for c in changes
                      if c.op == '+' and c.kind == DIR and c.path)

    q = shlex.quote
    lines = []
    for src, dst in moves:
        parent = os.path.dirname(dst)
        if parent:
            lines.append(f'mkdir -p -- {q(parent)}')
        lines.append(f'mv -T -- {q(src)} {q(dst)}')
    for path in sorted(remove_files):
        lines.append(f'rm -f -- {q(path)}')
    for path in sorted(remove_dirs, key=lambda p: (-_depth(p), p)):
        lines.append(f'rmdir -- {q(path)}')
    for path in new_dirs:
        lines.append(f'mkdir -p -- {q(path)}')

    return sorted(to_tar), lines


def _encode(text):
    return text.encode('utf-8', 'surrogateescape')


def write_differential(host, base, snapshot, mp, inc_file, script_file):
    changes = read_diff(host, base, snapshot, mp)
    changes = link_removals(host, snapshot_dir(mp, snapshot.split('@', 1)[1]), changes)
    to_tar, lines = plan_differential(changes)

    # Written to a temporary name, then renamed into place: another run of
    # the same snapshot (e.g. a second copy on the other drive) may be
    # reading the current file.
    tmp = f'{inc_file}.{os.getpid()}.tmp'
    with open(tmp, 'wb') as f:
        for path in to_tar:
            if '\n' in path:
                # tar -T is newline-separated; this name can't be listed.
                print(f'WARNING: not backed up (newline in name): {path!r}',
                      file=sys.stderr)
                continue
            f.write(_encode(path) + b'\n')
    os.replace(tmp, inc_file)

    tmp = f'{script_file}.{os.getpid()}.tmp'
    with open(tmp, 'wb') as f:
        f.write(_encode(
            '#!/bin/sh\n'
            f'# Restore script for {base} -> {snapshot}\n'
            '# Run from the root of the restored filesystem, BEFORE\n'
            '# extracting the files of this differential.\n'))
        for line in lines:
            f.write(_encode(line) + b'\n')
    os.chmod(tmp, 0o755)
    os.replace(tmp, script_file)

    print(f'{len(changes)} changes: {len(to_tar)} files to tape, '
          f'{len(lines)} restore commands', flush=True)


# --- Backup -----------------------------------------------------------------


# Tapes this run may use, in order (--tapes); None for `mtx next`.
TAPES = None
# --eod: append after the existing data on every tape this run writes to.
EOD = False


def tar_stream_command(members):
    """Local tar writing the archive to stdout (its file list goes to stderr)."""
    return ['tar', '-b', BLOCK_SIZE, '--format=posix', '-cpvf', '-', *members]


def write_stream(cmd, host, label, level, index_file, volume, filenum):
    """Run `cmd`, which writes a tar archive to stdout, and write that to
    tape (changing tapes as needed), cataloguing it on the way."""
    cat = None
    if catalog:
        cat = catalog.Writer(host, label, level, index_file, RECORD)
        cat.segment(0, 0, volume, filenum)
    seq = [0]

    def change():
        run_live(change_command(host, label, level, index_file))

    def on_segment(block):
        seq[0] += 1
        cat.segment(seq[0], block, loaded_volume(), tape_file_number())

    print('+', shlex.join(cmd), '> tape', flush=True)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE)
    ok = False
    try:
        stream_to_tape(proc.stdout, change,
                       on_data=cat.feed if cat else None,
                       on_segment=on_segment if cat else None)
        proc.stdout.close()
        rc = proc.wait()
        if rc != 0:
            raise BackupError(f'{cmd[0] if cmd[0] != "ssh" else cmd[2]} exited '
                              f'with status {rc}')
        ok = True
    except BaseException:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        raise
    finally:
        if cat:
            cat_id = cat.finish(ok)
            if cat.error:
                print(f'WARNING: {cat.error} (the backup itself is unaffected)',
                      file=sys.stderr, flush=True)
            elif ok and cat_id:
                print(f'Catalogued {cat.walker.members} entries (catalog {cat_id})',
                      flush=True)


def stream_members(tmp):
    """tar arguments that store a staged zfs stream under a plain name:
    /ssd/tmp/rpool-vm@SNAP.1234.zfs is archived as rpool-vm@SNAP.zfs."""
    name = os.path.basename(tmp)
    return ['-C', os.path.dirname(tmp),
            f'--transform=s/\\.{os.getpid()}\\.zfs$/.zfs/', name]


def change_command(host, snapshot, level, index_file):
    cmd = [CHANGE_SCRIPT, '--drive', str(DRIVE_ELEMENT)]
    if TAPES:
        cmd += ['--tapes', ','.join(TAPES)]
    if EOD:
        cmd += ['--eod']
    return cmd + [host, snapshot, level, index_file]


def tar_command(host, snapshot, level, index_file, members):
    change = shlex.join(change_command(host, snapshot, level, index_file))
    return ['tar', '-b', BLOCK_SIZE, f'--new-volume-script={change}',
            *TAR_FLAGS, TAPE_NST, *members]


def _read_record(stream):
    """Read exactly RECORD bytes (fewer only at end of stream)."""
    buf = bytearray()
    while len(buf) < RECORD:
        chunk = stream.read(RECORD - len(buf))
        if not chunk:
            break
        buf += chunk
    return bytes(buf)


def stream_to_tape(stream, change_tape, open_tape=None, on_data=None,
                   on_segment=None):
    """Copy `stream` to the tape drive in RECORD-sized writes.

    At end of tape (ENOSPC: the Linux st driver writes nothing on that
    call) the drive is closed, which writes a filemark, change_tape() loads
    the next volume, and the same record is written again on the new tape.
    """
    if open_tape is None:
        def open_tape():
            return os.open(TAPE_NST, os.O_WRONLY)
    fd = open_tape()
    written, started = 0, time.monotonic()
    try:
        while True:
            record = _read_record(stream)
            if not record:
                break
            while True:
                try:
                    n = os.write(fd, record)
                    written += n
                    note_progress('written', n)
                    if on_data:
                        on_data(record)
                except OSError as e:
                    if e.errno != errno.ENOSPC:
                        raise
                    os.close(fd)
                    fd = None
                    change_tape()
                    if on_segment:
                        on_segment(written // 512)
                    fd = open_tape()
                    continue
                if n != len(record):
                    raise BackupError(f'short write to tape: {n} of '
                                      f'{len(record)} bytes')
                break
    finally:
        if fd is not None:
            os.close(fd)
    # Same summary line as tar --totals prints for local datasets.
    secs = max(time.monotonic() - started, 0.001)
    note_progress('written', 0, force=True)
    print(f'Total bytes written: {written} ({_ibytes(written)}, '
          f'{_ibytes(written / secs)}/s)', file=sys.stderr, flush=True)


def _ibytes(n):
    """Like tar's sizes: 1.5GiB."""
    for unit in ('B', 'KiB', 'MiB', 'GiB', 'TiB'):
        if n < 1024 or unit == 'TiB':
            return f'{n:.0f}{unit}' if unit == 'B' else f'{n:.1f}{unit}'
        n /= 1024


def backup_dataset(host, dataset, method, snap, level, index_file,
                   snar_base=None):
    """Back up one dataset. For a .snar differential, `level` is already
    'snar=BASE' and `snar_base` is the base .snar file's path."""
    remote = HOSTS[host]
    snapshot = f'{dataset}@{snap}'
    snar = level == 'full' or is_snar(level)        # tar -g run
    base = None if snar else f'{dataset}@{level}'   # zfs diff / send -i base
    tag = snapshot.replace('/', '-')

    print(f'=== {host}:{snapshot} ({method}, {level})', flush=True)
    volume = loaded_volume()
    filenum = tape_file_number()

    snar_args = []
    if method == 'tar' and snar:
        # Work on a temporary copy; it becomes the real .snar only after
        # the backup succeeds, so a failed run can't become a base.
        os.makedirs(SNAR_DIR, exist_ok=True)
        new_snar = snar_file(host, dataset, snap)
        # Per-run name: two runs of the same dataset (one per drive) must
        # not share it.
        tmp_snar = f'{new_snar}.{os.getpid()}.tmp'
        created = snapshot_creation(host, snapshot)
        if snar_base:
            shutil.copyfile(snar_base, tmp_snar)
        elif os.path.exists(tmp_snar):
            os.remove(tmp_snar)          # a full must start from nothing
        if remote:
            run(on_host(host, ['mkdir', '-p', SNAR_DIR]))
            if snar_base:
                run(['scp', '-p', tmp_snar, f'{remote}:{tmp_snar}'])
            else:
                run(on_host(host, ['rm', '-f', tmp_snar]))
        snar_args = [*SNAR_FLAGS, '-g', tmp_snar]

    if method == 'tar':
        mp = mountpoint(host, dataset)
        snapdir = snapshot_dir(mp, snap)
        if base:
            base_tag = base.replace('/', '-')
            inc_file = f'{VOL_DIR}{host}-{base_tag}-{tag}.inc'
            script_file = f'{BKP_DIR}{host}-restore-{base_tag}-{tag}.sh'
            write_differential(host, base, snapshot, mp, inc_file, script_file)
            if remote:
                run(['scp', '-p', inc_file, f'{remote}:{inc_file}'])
                run(['scp', '-p', script_file, f'{remote}:{script_file}'])

    with open(index_file, 'a') as f:
        f.write(f'{host}:{snapshot}:{volume}:{filenum}:{level}\n')

    try:
        if method == 'zfs':
            tmp = f'{SSD_TMP}{tag}.{os.getpid()}.zfs'
            send = ['zfs', 'send'] + (['-i', base] if base else []) + [snapshot]
            try:
                with open(tmp, 'wb') as out:
                    run_live(on_host(host, send), stdout=out)
                write_stream(tar_stream_command(stream_members(tmp)), host,
                             snapshot, level, index_file, volume, filenum)
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)

        elif remote:
            # The remote script runs tar; this end writes it to tape.
            args = [REMOTE_TAR]
            if snar_args:
                args += ['--snar', tmp_snar]
            args += [snapdir]
            if base:
                args += [inc_file, script_file]
            write_stream(on_host(host, args), host, snapshot, level,
                         index_file, volume, filenum)

        else:
            if base:
                members = ['-C', snapdir, '--verbatim-files-from',
                           '-T', inc_file, script_file]
            else:
                members = [*snar_args, '-C', snapdir, '.']
            write_stream(tar_stream_command(members), host, snapshot, level,
                         index_file, volume, filenum)

        if snar_args:
            if remote:
                run(['scp', '-p', f'{remote}:{tmp_snar}', tmp_snar])
                run(on_host(host, ['rm', '-f', tmp_snar]))
            set_snar_time(tmp_snar, created)
            os.replace(tmp_snar, new_snar)
            print(f'Saved {new_snar}', flush=True)

    except (BackupError, OSError) as e:
        if snar_args:
            if os.path.exists(tmp_snar):
                os.remove(tmp_snar)
            if remote:
                try:
                    run(on_host(host, ['rm', '-f', tmp_snar]))
                except BackupError:
                    pass                 # scratch copy; report the real error
        with open(index_file + '.failed', 'a') as f:
            f.write(f'{host}:{snapshot}:{volume}:{filenum}:{level}: {e}\n')
        raise BackupError(f'backup of {snapshot} failed: {e}') from e


def parse_args(argv):
    parser = argparse.ArgumentParser(
        prog='bkp.py', description='Back up ZFS snapshots to tape.',
        epilog='See the top of bkp.py for details.')
    parser.add_argument('host', choices=sorted(HOSTS),
                        help='which entries of the dataset list to back up')
    parser.add_argument('level', metavar='LEVEL',
                        help="'full'; a base snapshot name (zfs diff "
                             "differential); 'snar' or 'snar=BASE' (.snar "
                             "differential)")
    parser.add_argument('old_snapshot', nargs='?', metavar='SNAPSHOT',
                        help='source snapshot (older form of -s)')
    parser.add_argument('-s', '--snapshot',
                        help='source snapshot to back up (default: newest)')
    parser.add_argument('-d', '--drive', type=int, choices=sorted(DRIVES),
                        default=DEFAULT_DRIVE,
                        help=f'library drive to write to (default: '
                             f'{DEFAULT_DRIVE})')
    parser.add_argument('-t', '--tapes', metavar='A,B,C',
                        help='tapes this backup may use, in order')
    parser.add_argument('--eod', action='store_true',
                        help='append: on every tape this run writes to, move '
                             'to the end of the existing data first')
    parser.add_argument('-f', '--fslist', metavar='LIST',
                        help=f'dataset list: a list name from the database, '
                             f'or a host:dataset:method file (default: '
                             f'{DEFAULT_FSLIST if DB_PATH else FSLIST_FILE})')
    parser.add_argument('--source', metavar='PATH|DATASET@SNAP',
                        help="with LEVEL 'oneshot': the directory or snapshot "
                             "to back up")
    parser.add_argument('--method', choices=('tar', 'zfs'), default='tar',
                        help="with 'oneshot': tar (default), or zfs (zfs send; "
                             "snapshots only)")
    parser.add_argument('--skip-zfs', action='store_true',
                        help="with a .snar level, skip 'zfs' datasets "
                             "instead of refusing to run")
    args = parser.parse_args(argv[1:])
    if args.old_snapshot:
        if args.snapshot and args.snapshot != args.old_snapshot:
            parser.error('source snapshot given twice with different names')
        args.snapshot = args.old_snapshot

    if args.level == 'oneshot':
        if not args.source:
            parser.error("'oneshot' needs --source PATH or --source DATASET@SNAP")
        if args.snapshot or args.fslist or args.skip_zfs:
            parser.error("'oneshot' takes --source, not -s/-f/--skip-zfs")
        src = args.source
        if ':' in src or '\n' in src:
            parser.error('--source cannot contain ":" or a newline')
        if '@' in src:
            if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.+/-]*@[A-Za-z0-9][A-Za-z0-9_.+-]*', src):
                parser.error(f'--source: not a snapshot name: {src!r}')
        elif not src.startswith('/'):
            parser.error('--source: give an absolute path, or DATASET@SNAP')
        elif args.method == 'zfs':
            parser.error('--method zfs needs a snapshot (DATASET@SNAP)')
    elif args.source or args.method != 'tar':
        parser.error("--source and --method are for LEVEL 'oneshot'")

    args.snar_base = None
    base = args.level if args.level != 'oneshot' else None
    if args.level.startswith('snar='):
        args.snar_base = base = args.level[len('snar='):]
        if not base:
            parser.error("give a snapshot name after 'snar='")
    for name in (args.snapshot, base):
        if name and ('@' in name or '/' in name):
            parser.error(f'give snapshot names without dataset or @: {name!r}')
    if args.snapshot and args.snapshot == base:
        parser.error('source snapshot and base snapshot are the same')
    if args.skip_zfs and not is_snar(args.level):
        parser.error('--skip-zfs only applies to snar levels')
    if args.tapes is not None:
        tapes = [t.strip() for t in args.tapes.split(',') if t.strip()]
        if not tapes:
            parser.error('--tapes: empty tape list')
        if len(set(tapes)) != len(tapes):
            parser.error('--tapes: a tape is listed twice')
        if any(':' in t or ' ' in t for t in tapes):
            parser.error('--tapes: tape names cannot contain ":" or spaces')
        args.tapes = tapes
    return args


def prepare_first_tape():
    """Put the first listed tape in the drive (a no-op if it's already
    there, which keeps its current position) and position it for writing."""
    if TAPES:
        print(f'Tapes allowed, in order: {",".join(TAPES)}', flush=True)
        run_live([CHANGE_SCRIPT, '--drive', str(DRIVE_ELEMENT),
                  '--load', TAPES[0]])
    volume = loaded_volume()
    if TAPES and volume != TAPES[0]:
        raise BackupError(f'drive {DRIVE_ELEMENT} holds {volume}, '
                          f'not {TAPES[0]}')
    if EOD:
        print(f'Moving to the end of data on {volume} (--eod)', flush=True)
        seek_eod()
    elif tapelabel:
        try:
            tapelabel.prepare_for_write(MT, TAPE_NST, volume,
                                        say=lambda m: print(m, flush=True))
        except tapelabel.LabelError as e:
            raise BackupError(str(e))
    print(f'Drive {DRIVE_ELEMENT} ({TAPE_NST}): tape {volume}, '
          f'file {tape_file_number()}', flush=True)


def oneshot(host, source, method):
    """Back up one directory or snapshot (LEVEL 'oneshot')."""
    level = f'oneshot-{method}'
    remote = HOSTS[host]
    # Check the source before touching the tape.
    if '@' in source:
        dataset, snap = source.split('@', 1)
        if snap not in list_snapshots(host, dataset):
            raise BackupError(f'{host}:{source} does not exist')
        srcdir = None if method == 'zfs' else snapshot_dir(mountpoint(host, dataset), snap)
    else:
        try:
            run(on_host(host, ['test', '-d', source]))
        except BackupError:
            raise BackupError(f'{host}:{source} is not a directory')
        srcdir = source
    print(f'One-shot: {host}:{source} ({method})', flush=True)

    prepare_first_tape()
    index_file = f'{VOL_DIR}{host}-oneshot-{time.strftime("%Y%m%d-%H%M%S")}.txt'
    print(f'=== {host}:{source} ({method}, one-shot)', flush=True)
    volume = loaded_volume()
    filenum = tape_file_number()
    with open(index_file, 'a') as f:
        f.write(f'{host}:{source}:{volume}:{filenum}:{level}\n')
    try:
        if method == 'zfs':
            tmp = f'{SSD_TMP}{source.replace("/", "-")}.{os.getpid()}.zfs'
            try:
                with open(tmp, 'wb') as out:
                    run_live(on_host(host, ['zfs', 'send', source]), stdout=out)
                write_stream(tar_stream_command(stream_members(tmp)), host,
                             source, level, index_file, volume, filenum)
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)
        elif remote:
            write_stream(on_host(host, [REMOTE_TAR, srcdir]), host, source,
                         level, index_file, volume, filenum)
        else:
            write_stream(tar_stream_command(['-C', srcdir, '.']), host, source,
                         level, index_file, volume, filenum)
    except (BackupError, OSError) as e:
        with open(index_file + '.failed', 'a') as f:
            f.write(f'{host}:{source}:{volume}:{filenum}:{level}: {e}\n')
        raise BackupError(f'one-shot of {host}:{source} failed: {e}') from e
    print(f'Done. Index: {index_file}')


def main(argv):
    global FSLIST, TAPES, EOD
    configure()
    args = parse_args(argv)
    host, level, wanted = args.host, args.level, args.snapshot
    select_drive(args.drive)
    lock_drive(DRIVE_ELEMENT)
    TAPES = args.tapes
    EOD = args.eod
    if level == 'oneshot':
        return oneshot(host, args.source, args.method)
    FSLIST = args.fslist or (DEFAULT_FSLIST if DB_PATH else FSLIST_FILE)
    print(f'Datasets from {describe_fslist()}', flush=True)

    # Check every dataset before writing anything to tape.
    datasets = [(ds, method, pick_snapshot(host, ds, wanted, level))
                for ds, method in read_fslist(host)]

    names = {name for _, _, name in datasets}
    if len(names) != 1:
        detail = ', '.join(f'{ds}@{name}' for ds, _, name in datasets)
        raise BackupError(f'latest snapshots are not consistent: {detail}')
    snap = names.pop()
    print(f'Source snapshot: {snap}  Level: {level}', flush=True)

    # Work out each dataset's level (and .snar base) before touching tape.
    plans = []
    skipped = []
    for dataset, method, _ in datasets:
        if not is_snar(level):
            plans.append((dataset, method, level, None))
        elif method == 'zfs':
            skipped.append(dataset)
        else:
            created = snapshot_creation(host, f'{dataset}@{snap}')
            os.makedirs(SNAR_DIR, exist_ok=True)
            base, base_snar = pick_snar_base(host, dataset, snap, created,
                                             args.snar_base)
            plans.append((dataset, method, f'snar={base}', base_snar))
            print(f'  {dataset}: .snar differential from {base}', flush=True)
    if skipped and not args.skip_zfs:
        raise BackupError(f".snar differentials need 'tar' datasets; these are "
                          f"'zfs': {', '.join(skipped)} (use --skip-zfs to "
                          f"back up the others)")
    for dataset in skipped:
        print(f'  {dataset}: SKIPPED (zfs method, --skip-zfs)', flush=True)

    prepare_first_tape()

    index_file = f'{VOL_DIR}{host}-{snap}.txt'
    for dataset, method, ds_level, base_snar in plans:
        backup_dataset(host, dataset, method, snap, ds_level, index_file,
                       snar_base=base_snar)
    if skipped:
        print(f'NOTE: not backed up (zfs method): {", ".join(skipped)}')
    print(f'Done. Index: {index_file}')


def _terminate(signum, frame):
    # Turn SIGTERM (e.g. Cancel in the web interface) into a normal failure,
    # so the .failed record and the .snar cleanup still happen.
    raise BackupError('cancelled (SIGTERM)')


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, _terminate)
    try:
        main(sys.argv)
    except BackupError as e:
        print(f'ERROR: {e}', file=sys.stderr)
        sys.exit(1)
