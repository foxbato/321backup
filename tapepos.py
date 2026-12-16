#!/usr/bin/python3
"""
Put a tape in a drive and position it, using the backup index.

Usage:
  tapepos.py [-d DRIVE] TAPE FILE     load TAPE, go to the start of file FILE
                                      (where a backup starts, for a restore)
  tapepos.py [-d DRIVE] TAPE eod      load TAPE, go to the end of its data
                                      (to append by hand)
  tapepos.py find TEXT                list index entries whose host, dataset,
                                      snapshot or tape contain TEXT

FILE is the file number from an index line, host:snapshot:tape:file:level.
Each backup of a dataset starts at its own file on a tape; when it carries
on onto the next tape, the index has another line for that tape, at the
file where it continues (0 unless the backup appended with --eod).

The drive is locked while it works (like a backup), and the tape is loaded
with changetape.py: if another tape is in the drive it goes back to its
slot. Settings, drives and the index location come from the database.

After positioning, read the backup with the drive's non-rewinding device,
e.g. for a 'tar' dataset backed up on this machine:
    tar -b 512 -xvpf /dev/tape/by-id/...-nst -C /restore/here
Add -M if the backup carries on onto further tapes (tar asks for each one),
and -G for a .snar differential. A dataset backed up from a remote host
(streamed) is a plain tar stream; see the notes at the top of bkp.py.
"""

import argparse
import glob
import os
import sys

import bkp
from bkp import BackupError


def find(text):
    rows = []
    for path in glob.glob(os.path.join(bkp.VOL_DIR, '*.txt')):
        with open(path, errors='replace') as f:
            for line in f:
                parts = line.strip().split(':', 4)
                if len(parts) == 5 and text in line:
                    rows.append((os.path.getmtime(path), os.path.basename(path), parts))
    if not rows:
        print(f'nothing in {bkp.VOL_DIR}*.txt matches {text!r}')
        return 1
    print(f'{"index file":32} {"host":8} {"snapshot":44} {"tape":10} {"file":>5}  level')
    for _, name, (host, snap, tape, filenum, level) in sorted(rows):
        print(f'{name:32} {host:8} {snap:44} {tape:10} {filenum:>5}  {level}')
    return 0


def main(argv):
    bkp.configure()
    if len(argv) == 3 and argv[1] == 'find':
        return find(argv[2])
    p = argparse.ArgumentParser(prog='tapepos.py',
                                description='Load a tape and position it.',
                                epilog='See the top of tapepos.py for details.')
    p.add_argument('-d', '--drive', type=int, choices=sorted(bkp.DRIVES),
                   default=bkp.DEFAULT_DRIVE)
    p.add_argument('tape', help='tape barcode')
    p.add_argument('where', metavar='FILE|eod',
                   help='file number from the index, or eod')
    args = p.parse_args(argv[1:])
    if args.where != 'eod' and not args.where.isdigit():
        p.error('give a file number (0, 1, 2, ...) or eod')
    if not args.tape.isalnum():
        p.error('tape names are letters and digits')

    bkp.select_drive(args.drive)
    bkp.lock_drive(args.drive)
    bkp.run_live([bkp.CHANGE_SCRIPT, '--drive', str(args.drive),
                  '--load', args.tape])
    volume = bkp.loaded_volume()
    if volume != args.tape:
        raise BackupError(f'drive {args.drive} holds {volume}, not {args.tape}')

    if args.where == 'eod':
        print(f'Moving to the end of data on {volume}', flush=True)
        pos = bkp.seek_eod()
        print(f'Positioned: drive {args.drive}, tape {volume}, file {pos} '
              f'(end of data; the next write appends here)', flush=True)
    else:
        n = int(args.where)
        print(f'Moving to file {n} on {volume}', flush=True)
        pos = bkp.seek_file(n)
        print(f'Positioned: drive {args.drive}, tape {volume}, file {pos} '
              f'(start of that backup)', flush=True)
        print(f'Read it with:  tar -b {bkp.BLOCK_SIZE} -tvf {bkp.TAPE_NST}'
              f'   (-t lists; use -xvpf ... -C DIR to restore)', flush=True)
    return 0


if __name__ == '__main__':
    import signal
    signal.signal(signal.SIGTERM, bkp._terminate)
    try:
        sys.exit(main(sys.argv))
    except BackupError as e:
        print(f'ERROR: {e}', file=sys.stderr)
        sys.exit(1)
