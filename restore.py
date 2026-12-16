#!/usr/bin/python3
"""
File-level restores from tape, using the catalog (see catalog.py).

Usage:
  restore.py catalogs [--host HOST]            backups that have a catalog
  restore.py search TEXT [--host HOST]         find files by name, or by path
                                               if TEXT contains a /
  restore.py ls CATALOG [DIR]                  list a directory in a backup
  restore.py extract CATALOG PATH... [options] restore files or directories
      -d DRIVE       drive to read with (default: the default drive)
      --to DIR       where to put them (default: a new folder under the
                     restore_dir setting, e.g. /root/restore/42-20261211-1802/)
      --host HOST    restore onto that host (over ssh) instead of this one;
                     needs --to
      --overwrite    replace files that already exist there (default: keep
                     them and skip those files)
      --list FILE    read the paths from FILE, one per line
      --apply-script a zfs-snapshot differential, restored whole (PATH .)
                     over its base: first run the differential's restore
                     script in the --to folder, which renames and deletes
                     what was renamed and deleted since the base snapshot
  restore.py catalog INDEX_FILE LINE [-d DRIVE] [--format stream|multivol]
      Build the catalog of an older backup by reading it from tape: the
      backup whose first index line is LINE (1, 2, ...) of INDEX_FILE.

PATHs are as the catalog shows them (./etc/fstab). A directory brings
everything under it. Restored files keep their owners, permissions and
times. Nothing is ever restored over the original location unless you
choose it with --host/--to and --overwrite.

Differentials: restore the full backup, then each differential in order
(with --overwrite and the same --to). For zfs-snapshot differentials add
--apply-script (and restore . from each): the restore script stored in the
differential then moves renamed folders and deletes what was deleted, so
the folder ends up exactly as the snapshot was. .snar differentials have no
such script: files deleted between backups are not removed.

How it works: the catalog says at which 512-byte block of the backup's tar
stream each file starts, and which tape (and tape file) each stretch of the
stream is on. restore.py loads the right tape, skips ahead with `mt fsr`
(or reads forward if the drive can't), reads just the files' bytes, and
hands them to tar to extract. Files close together are read in one go
(the restore_gap_mb setting); a backup spread over several tapes is
followed from tape to tape.

Local backups made before December 2026 that span tapes are tar
multi-volume archives: those are read with tar -M from their beginning
(slower), and can only be restored to this machine.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time

import bkp
import catalog
from bkp import BackupError

try:
    import bkpdb
except ImportError:
    bkpdb = None

READ_MAX = 4 << 20            # bytes per read; larger than any tape block we write
RESTORE_DIR = '/root/restore/'
GAP_MB = 2048


def configure():
    global RESTORE_DIR, GAP_MB
    bkp.configure()
    if bkpdb:
        try:
            cfg = bkpdb.config()
            RESTORE_DIR, GAP_MB = cfg['restore_dir'], cfg['restore_gap_mb']
            catalog.CATALOG_DB = cfg['catalog_db']
        except bkpdb.DBError:
            pass


def say(msg):
    print(msg, flush=True)


# --- Tape positioning and reading ---------------------------------------------


def load_at(drive, tape, filenum):
    """Load `tape` in the drive and position it at the start of `filenum`."""
    bkp.run_live([bkp.CHANGE_SCRIPT, '--drive', str(drive), '--load', tape])
    if bkp.loaded_volume() != tape:
        raise BackupError(f'{tape} did not end up in drive {drive}')
    bkp.seek_file(int(filenum))
    say(f'Reading {tape}, file {filenum}')


def read_range(drive, segs, record_bytes, start_block, end_block, sink):
    """Pass the stream's bytes [start_block, end_block) * 512 to sink()."""
    i = max(k for k, s in enumerate(segs) if s['start_block'] <= start_block)
    load_at(drive, segs[i]['tape'], segs[i]['file'])
    skip = (start_block - segs[i]['start_block']) * 512
    if record_bytes and skip >= record_bytes:
        records = skip // record_bytes
        try:
            bkp.run([bkp.MT, '-f', bkp.TAPE_NST, 'fsr', str(records)])
            skip -= records * record_bytes
            say(f'Skipped {records} records with mt fsr')
        except BackupError as e:
            say(f'mt fsr did not work ({e}); reading forward instead')
            bkp.seek_file(int(segs[i]['file']))
    remaining = (end_block - start_block) * 512
    fd = os.open(bkp.TAPE_NST, os.O_RDONLY)
    try:
        while remaining > 0:
            data = os.read(fd, READ_MAX)
            bkp.note_progress('read', len(data))
            if not data:                       # end of this tape file
                os.close(fd)
                fd = None
                i += 1
                if i >= len(segs):
                    raise BackupError('the backup ends before the data asked for '
                                      '(is a tape missing from the catalog?)')
                load_at(drive, segs[i]['tape'], segs[i]['file'])
                fd = os.open(bkp.TAPE_NST, os.O_RDONLY)
                continue
            if skip:
                if skip >= len(data):
                    skip -= len(data)
                    continue
                data, skip = data[skip:], 0
            piece = data[:remaining]
            sink(piece)
            remaining -= len(piece)
    finally:
        if fd is not None:
            os.close(fd)


def clusters(items, gap_blocks):
    """Group (row, end_block) items, in stream order, into ranges to read."""
    out = []
    for row, end in items:
        if out and row['block'] - out[-1][1] <= gap_blocks:
            out[-1][1] = max(out[-1][1], end)
            out[-1][2].append(row)
        else:
            out.append([row['block'], end, [row]])
    return out


# --- Commands -------------------------------------------------------------------


def cmd_catalogs(args):
    conn = catalog.connect()
    sql = 'SELECT * FROM catalogs'
    params = []
    if args.host:
        sql += ' WHERE host = ?'
        params.append(args.host)
    for c in conn.execute(sql + ' ORDER BY created DESC', params):
        segs = ' '.join(f"{s['tape']}:{s['file']}" for s in catalog.segments(conn, c['id']))
        print(f"{c['id']:5}  {time.strftime('%Y-%m-%d %H:%M', time.localtime(c['created']))}  "
              f"{c['host']}:{c['source']} {c['level']}  {c['members']} entries  "
              f"{'' if c['complete'] else 'INCOMPLETE  '}{segs}")
    return 0


def cmd_search(args):
    conn = catalog.connect()
    rows = catalog.search(conn, args.text, host=args.host)
    for r in rows:
        when = time.strftime('%Y-%m-%d', time.localtime(r['created']))
        print(f"{r['cat_id']:5}  {when}  {r['host']}:{r['source']} {r['level']:10}  "
              f"{r['size']:>12}  {catalog.display(catalog.join_path(r['dir'], r['name']))}")
    if len(rows) == 500:
        print('(first 500 matches; narrow the search)')
    return 0


def cmd_ls(args):
    conn = catalog.connect()
    for r in catalog.listdir(conn, args.catalog, args.dir.rstrip('/') or '.'):
        mt = time.strftime('%Y-%m-%d %H:%M', time.localtime(r['mtime'] or 0))
        print(f"{r['type']}  {r['size']:>12}  {mt}  "
              f"{catalog.display(r['name'])}{'/' if r['type'] == 'd' else ''}")
    return 0


def cmd_extract(args):
    conn = catalog.connect()
    cat = conn.execute('SELECT * FROM catalogs WHERE id = ?', (args.catalog,)).fetchone()
    if not cat:
        raise BackupError(f'no catalog {args.catalog}')
    paths = list(args.paths)
    if args.list:
        with open(args.list) as f:
            paths += [line.rstrip('\n') for line in f if line.strip()]
    if not paths:
        raise BackupError('nothing to restore: give paths, or --list FILE')
    try:
        items = catalog.expand(conn, cat['id'], paths)
    except KeyError as e:
        raise BackupError(f'not in catalog {cat["id"]}: {e.args[0]}')
    segs = catalog.segments(conn, cat['id'])
    if not segs:
        raise BackupError(f'catalog {cat["id"]} does not say where its data is')
    if not cat['complete']:
        say(f'NOTE: catalog {cat["id"]} is incomplete ({cat["note"].strip()}); '
            f'restoring what it lists')
    if args.host and not args.to:
        raise BackupError('with --host, say where with --to DIR')
    remote = bkp.HOSTS.get(args.host) if args.host else None
    if args.host and args.host not in bkp.HOSTS:
        raise BackupError(f'unknown host {args.host}')
    target = args.to or f'{RESTORE_DIR}{cat["id"]}-{time.strftime("%Y%m%d-%H%M%S")}'
    where = f'{args.host}:{target}' if args.host else target
    total = sum(r['size'] for r, _ in items)
    say(f'Restore: {len(items)} entries ({total} bytes) from {cat["host"]}:'
        f'{cat["source"]} ({cat["level"]}) to {where}')

    script = None
    if args.apply_script:
        script = catalog.script_entry(conn, cat)
        if script is None:
            raise BackupError(f'{cat["host"]}:{cat["source"]} ({cat["level"]}) has no '
                              f'restore script: only zfs-snapshot differentials record '
                              f'renames and deletions')
        if [catalog.canonical(p).rstrip('/') for p in paths] not in (['.'], ['']):
            raise BackupError('--apply-script works on the whole differential: '
                              'restore . (everything)')
        if not args.to:
            raise BackupError('--apply-script needs --to: the folder where the base '
                              'backup was restored')
        if cat['format'] == 'multivol':
            raise BackupError('--apply-script: not for multi-volume archives')
        test = (bkp.on_host(args.host, ['test', '-d', target]) if args.host and remote
                else ['test', '-d', target])
        if subprocess.run(test).returncode != 0:
            raise BackupError(f'{where} does not exist: restore the base backup '
                              f'(and any earlier differentials) there first')

    bkp.select_drive(args.drive)
    bkp.lock_drive(args.drive)
    if script is not None:
        run_restore_script(args, cat, segs, script, target, remote)

    names = [catalog.join_path(r['dir'], r['name']) for r, _ in items]
    listfile = f'/tmp/bkp-restore-{os.getpid()}.list'
    with open(listfile, 'w') as f:
        f.write(''.join(n + '\n' for n in names))
    skip_old = [] if args.overwrite else ['--skip-old-files']
    tar_x = ['tar', '-x', '-p', '-B', '-f', '-', '--no-recursion', *skip_old]
    try:
        if cat['format'] == 'multivol':
            if args.host and remote:
                raise BackupError('this backup is a tar multi-volume archive: restore '
                                  'it to this machine, then copy the files')
            return extract_multivol(args.drive, segs, target, listfile, skip_old)
        if args.host and remote:
            rlist = f'/tmp/bkp-restore-{os.getpid()}-{os.uname().nodename}.list'
            bkp.run(['scp', '-q', listfile, f'{remote}:{rlist}'])
            cmd = bkp.on_host(args.host, ['sh', '-c', f'mkdir -p {shlex.quote(target)} && '
                                          f'exec {shlex.join(tar_x)} -C {shlex.quote(target)} '
                                          f'-T {shlex.quote(rlist)}'])
        else:
            os.makedirs(target, exist_ok=True)
            cmd = tar_x + ['-C', target, '-T', listfile]
        say('+ ' + shlex.join(cmd))
        tar = subprocess.Popen(cmd, stdin=subprocess.PIPE)
        sent = [0]

        def sink(piece):
            tar.stdin.write(piece)
            sent[0] += len(piece)

        gap = GAP_MB * 1024 * 1024 // 512
        groups = clusters(items, gap)
        say(f'Reading {len(groups)} stretch(es) of the backup')
        try:
            for start, end, rows in groups:
                say(f'=== blocks {start}-{end}: {len(rows)} entries, first '
                    f'{catalog.display(catalog.join_path(rows[0]["dir"], rows[0]["name"]))}')
                read_range(args.drive, segs, cat['record_bytes'], start, end, sink)
            tar.stdin.write(b'\0' * 1024)        # end of archive
            tar.stdin.close()
        except BaseException:
            tar.kill()
            tar.wait()
            raise
        rc = tar.wait()
        if args.host and remote:
            subprocess.run(bkp.on_host(args.host, ['rm', '-f', rlist]), capture_output=True)
        if rc != 0:
            raise BackupError(f'tar exited with status {rc}')
        say(f'Total bytes read: {sent[0]}')
        say(f'Restored {len(items)} entries to {where}')
        return 0
    finally:
        if os.path.exists(listfile):
            os.remove(listfile)


def run_restore_script(args, cat, segs, script, target, remote):
    """Read a differential's restore script from tape and run it in the
    target folder, before the differential's files are extracted."""
    end = conn_end(cat, script)
    name = catalog.join_path(script['dir'], script['name'])
    say(f'Restore script: {catalog.display(name)}')
    buf = bytearray()
    read_range(args.drive, segs, cat['record_bytes'], script['block'], end, buf.extend)
    lst = f'/tmp/bkp-restore-script-{os.getpid()}.list'
    with open(lst, 'w') as f:
        f.write(name + '\n')
    try:
        r = subprocess.run(['tar', '-x', '-O', '-f', '-', '-T', lst],
                           input=bytes(buf) + b'\0' * 1024, capture_output=True)
    finally:
        os.remove(lst)
    if r.returncode != 0 or not r.stdout.startswith(b'#!/bin/sh'):
        raise BackupError(f'could not read the restore script from tape: '
                          f'{r.stderr.decode(errors="replace").strip()}')
    text = r.stdout
    cmds = [l for l in text.splitlines() if l.strip() and not l.startswith(b'#')]
    where = f'{args.host}:{target}' if args.host else target
    say(f'Running the restore script in {where}: {len(cmds)} rename/delete commands')
    if args.host and remote:
        cmd = bkp.on_host(args.host, ['sh', '-c', f'cd {shlex.quote(target)} && exec sh -e -x'])
        proc = subprocess.run(cmd, input=text)
    else:
        proc = subprocess.run(['sh', '-e', '-x'], input=text, cwd=target)
    if proc.returncode != 0:
        raise BackupError(f'the restore script failed (status {proc.returncode}); the '
                          f'commands before the failing one were done, no files were '
                          f'extracted yet')
    say('Restore script done')


def conn_end(cat, entry):
    """Block where the member after `entry` starts."""
    conn = catalog.connect()
    nxt = conn.execute('SELECT MIN(block) FROM entries WHERE cat_id = ? AND block > ?',
                       (cat['id'], entry['block'])).fetchone()[0]
    return nxt if nxt is not None else cat['end_block']


def extract_multivol(drive, segs, target, listfile, skip_old):
    """Old tar -M archives: read from the start with tar itself."""
    state = write_volume_state(drive, segs)
    try:
        load_at(drive, segs[0]['tape'], segs[0]['file'])
        os.makedirs(target, exist_ok=True)
        cmd = ['tar', '-x', '-p', '-M', '-b', bkp.BLOCK_SIZE, '-f', bkp.TAPE_NST,
               f'--new-volume-script={shlex.join([sys.executable, os.path.abspath(__file__), "--next-volume", state])}',
               '--no-recursion', *skip_old, '-C', target, '-T', listfile]
        bkp.run_live(cmd)
        say(f'Restored to {target}')
        return 0
    finally:
        os.remove(state)


def write_volume_state(drive, segs):
    state = f'/tmp/bkp-volumes-{os.getpid()}.json'
    with open(state, 'w') as f:
        json.dump({'drive': drive, 'next': 1,
                   'volumes': [[s['tape'], s['file']] for s in segs]}, f)
    return state


def next_volume(state_file):
    """Called by tar -M: load the next volume of the backup."""
    with open(state_file) as f:
        state = json.load(f)
    if state['next'] >= len(state['volumes']):
        print('restore.py: no more volumes in this backup', file=sys.stderr)
        return 1
    tape, filenum = state['volumes'][state['next']]
    bkp.select_drive(state['drive'])          # the parent holds the drive lock
    load_at(state['drive'], tape, filenum)
    state['next'] += 1
    with open(state_file, 'w') as f:
        json.dump(state, f)
    return 0


def backup_lines(index_file, line_no):
    """The index line LINE of INDEX_FILE, and the lines that continue that
    backup on further tapes: [(host, source, tape, file, level), ...]."""
    path = index_file if '/' in index_file else os.path.join(bkp.VOL_DIR, index_file)
    with open(path) as f:
        lines = [l.strip().split(':', 4) for l in f if l.strip()]
    if not 1 <= line_no <= len(lines) or len(lines[line_no - 1]) != 5:
        raise BackupError(f'{index_file} has no backup on line {line_no}')
    first = lines[line_no - 1]
    out = [first]
    for parts in lines[line_no:]:
        if len(parts) != 5 or (parts[0], parts[1], parts[4]) != (first[0], first[1], first[4]):
            break
        out.append(parts)
    return path, out


def cmd_catalog(args):
    path, parts = backup_lines(args.index_file, args.line)
    host, source, _, _, level = parts[0]
    segs = [{'start_block': None, 'tape': p[2], 'file': int(p[3])} for p in parts]
    fmt = args.format
    conn = catalog.connect()
    old = catalog.find_catalog(conn, host, source, level, segs[0]['tape'],
                               segs[0]['file'], path)
    if old and old['complete'] and not args.again:
        say(f'Already catalogued: catalog {old["id"]} ({old["members"]} entries)')
        return 0
    bkp.select_drive(args.drive)
    bkp.lock_drive(args.drive)
    if fmt == 'auto':
        fmt = detect_format(args.drive, segs)
    say(f'Cataloguing {host}:{source} ({level}) from {path}, '
        f'{len(segs)} tape(s), {fmt} format')
    if fmt == 'multivol':
        return catalog_multivol(args.drive, host, source, level, path, segs)

    w = catalog.Writer(host, source, level, path, 0, note='built from tape')
    sizes, total, i = set(), 0, 0
    load_at(args.drive, segs[0]['tape'], segs[0]['file'])
    w.segment(0, 0, segs[0]['tape'], segs[0]['file'])
    fd = os.open(bkp.TAPE_NST, os.O_RDONLY)
    ok = False
    try:
        while not w.walker.done:
            data = os.read(fd, READ_MAX)
            bkp.note_progress('read', len(data))
            if not data:
                os.close(fd)
                fd = None
                i += 1
                if i >= len(segs):
                    raise BackupError('the backup ends before its end-of-archive '
                                      'marker: a tape is missing from the index, or '
                                      'the backup was cut short')
                if total % 512:
                    raise BackupError('the tape change is not on a 512-byte boundary; '
                                      'this backup cannot be catalogued')
                load_at(args.drive, segs[i]['tape'], segs[i]['file'])
                w.segment(i, total // 512, segs[i]['tape'], segs[i]['file'])
                fd = os.open(bkp.TAPE_NST, os.O_RDONLY)
                continue
            sizes.add(len(data))
            total += len(data)
            w.feed(data)
            if w.error:
                raise BackupError(w.error)
        ok = True
    finally:
        if fd is not None:
            os.close(fd)
        cat_id = w.finish(ok)
    record = sizes.pop() if len(sizes) == 1 else 0
    with catalog.connect() as c:
        c.execute('UPDATE catalogs SET record_bytes = ? WHERE id = ?', (record, cat_id))
    say(f'Catalogued {w.walker.members} entries (catalog {cat_id}); '
        + (f'records of {record} bytes, so restores can skip ahead'
           if record else 'tape blocks vary in size, so restores read forward'))
    return 0


def detect_format(drive, segs):
    """'multivol' if the backup is a tar multi-volume archive (its second
    tape starts with a volume header), else 'stream'."""
    if len(segs) < 2:
        return 'stream'
    load_at(drive, segs[1]['tape'], segs[1]['file'])
    fd = os.open(bkp.TAPE_NST, os.O_RDONLY)
    try:
        first = os.read(fd, READ_MAX)
    finally:
        os.close(fd)
    hdr = first[:512]
    if len(hdr) == 512 and catalog._checksum_ok(hdr):
        kind = hdr[156:157]
        if kind in (b'M', b'V') or (kind in (b'x', b'g') and b'GNU.volume' in first[:8192]):
            say(f'{segs[1]["tape"]} starts with a tar volume header: a tar '
                f'multi-volume archive')
            return 'multivol'
    return 'stream'


def catalog_multivol(drive, host, source, level, path, segs):
    """Old tar -M archives: list them with tar itself."""
    import re
    line_re = re.compile(r'^(\S)\S{9} \S+\s+(\S+) (\d{4}-\d\d-\d\d \d\d:\d\d) (.*)$')
    w = catalog.Writer(host, source, level, path, 0, fmt='multivol',
                       note='built from tape (tar multi-volume)')
    for k, s in enumerate(segs):
        w.segment(k, 0, s['tape'], s['file'])
    state = write_volume_state(drive, segs)
    ok = False
    try:
        load_at(drive, segs[0]['tape'], segs[0]['file'])
        cmd = ['tar', '-t', '-v', '-v', '-M', '-b', bkp.BLOCK_SIZE, '-f', bkp.TAPE_NST,
               f'--new-volume-script={shlex.join([sys.executable, os.path.abspath(__file__), "--next-volume", state])}']
        say('+ ' + shlex.join(cmd))
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True,
                                env=dict(os.environ, LC_ALL='C'), errors='replace')
        n = 0
        for line in proc.stdout:
            m = line_re.match(line.rstrip('\n'))
            if not m:
                continue
            kind, size, when, name = m.groups()
            if kind == 'l':
                name = name.split(' -> ', 1)[0]
            elif kind == 'h':
                name = name.split(' link to ', 1)[0]
            typ = {'-': 'f', 'd': 'd', 'l': 'l', 'h': 'h', 'c': 'c', 'b': 'b',
                   'p': 'p'}.get(kind, '?')
            d, nm = catalog.split_path(name)
            mtime = int(time.mktime(time.strptime(when, '%Y-%m-%d %H:%M')))
            w.rows.append((w.id, n, int(size) if size.isdigit() else 0, mtime, typ, d, nm))
            n += 1
            w.walker.members = n
            if len(w.rows) >= w.BATCH:
                w._flush()
        rc = proc.wait()
        if rc != 0:
            raise BackupError(f'tar -t exited with status {rc}')
        w.walker.done = True
        ok = True
    finally:
        os.remove(state)
        cat_id = w.finish(ok)
    say(f'Catalogued {n} entries (catalog {cat_id}); this backup is read from its '
        f'beginning when restoring')
    return 0


def main(argv):
    if len(argv) == 3 and argv[1] == '--next-volume':
        bkp.configure()
        return next_volume(argv[2])
    configure()
    p = argparse.ArgumentParser(prog='restore.py', description='File-level restores.',
                                epilog='See the top of restore.py for details.')
    sub = p.add_subparsers(dest='cmd', required=True)
    c = sub.add_parser('catalogs')
    c.add_argument('--host')
    c = sub.add_parser('search')
    c.add_argument('text')
    c.add_argument('--host')
    c = sub.add_parser('ls')
    c.add_argument('catalog', type=int)
    c.add_argument('dir', nargs='?', default='.')
    c = sub.add_parser('extract')
    c.add_argument('catalog', type=int)
    c.add_argument('paths', nargs='*')
    c.add_argument('-d', '--drive', type=int, default=bkp.DEFAULT_DRIVE)
    c.add_argument('--to')
    c.add_argument('--host')
    c.add_argument('--overwrite', action='store_true')
    c.add_argument('--list')
    c.add_argument('--apply-script', action='store_true',
                   help="zfs-snapshot differentials: first run the backup's restore "
                        "script (renames and deletions) in the --to folder")
    c = sub.add_parser('catalog')
    c.add_argument('index_file')
    c.add_argument('line', type=int)
    c.add_argument('-d', '--drive', type=int, default=bkp.DEFAULT_DRIVE)
    c.add_argument('--format', choices=('auto', 'stream', 'multivol'), default='auto')
    c.add_argument('--again', action='store_true', help='even if already catalogued')
    args = p.parse_args(argv[1:])
    return {'catalogs': cmd_catalogs, 'search': cmd_search, 'ls': cmd_ls,
            'extract': cmd_extract, 'catalog': cmd_catalog}[args.cmd](args)


if __name__ == '__main__':
    import signal
    signal.signal(signal.SIGTERM, bkp._terminate)
    try:
        sys.exit(main(sys.argv))
    except (BackupError, OSError) as e:
        print(f'ERROR: {e}', file=sys.stderr)
        sys.exit(1)
