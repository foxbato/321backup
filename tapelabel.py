#!/usr/bin/python3
"""
Tape labels: read or write the label at the start of a tape.

Usage:
  tapelabel.py [-d DRIVE] TAPE read
  tapelabel.py [-d DRIVE] TAPE write --erase [--name NAME]

A label is a small tar archive in file 0 of the tape, holding one file,
BKP-TAPE-LABEL.json: the tape's barcode, a name, when it was written and on
which host. Writing a label ERASES THE TAPE: everything on it is lost, which
is why `write` needs --erase. Protected tapes (see the Tapes page or
`bkpdb.py tapes`) can't be labelled; unprotect them first.

How backups use it (bkp.py for the first tape, changetape.py for tape
changes), unless they append (--eod):
  * a protected tape is never written; a tape change asks for another tape
  * a tape at its beginning is checked for a label: if there is one, its
    barcode must match the tape in the drive, and the backup is written
    after it (file 1), so the label stays
  * a tape that is part-way through is written where it is, as before
Names, notes and protection live in the database, so they can change without
rewriting the tape.
"""

import io
import json
import os
import re
import socket
import subprocess
import sys
import tarfile
import time

try:
    import bkpdb
except ImportError:
    bkpdb = None

LABEL_FILE = 'BKP-TAPE-LABEL.json'
LABEL_FORMAT = 'bkp-tape-label'


class LabelError(Exception):
    """A tape must not be written (protected, or wrong label)."""


def _mt(mt, device, *args):
    proc = subprocess.run([mt, '-f', device, *map(str, args)],
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise OSError(f'mt {" ".join(map(str, args))} failed: '
                      f'{proc.stderr.strip() or proc.returncode}')
    return proc.stdout


def position(mt, device):
    """(file number, block number) from mt status; -1 if unknown."""
    out = _mt(mt, device, 'status')
    def num(word):
        m = re.search(word + r' number\s*=\s*(-?\d+)', out, re.IGNORECASE)
        return int(m.group(1)) if m else -1
    return num('file'), num('block')


def make_label(barcode, name):
    info = {'format': LABEL_FORMAT, 'version': 1, 'barcode': barcode,
            'name': name or '', 'labelled': time.strftime('%Y-%m-%d %H:%M:%S'),
            'host': socket.gethostname()}
    data = (json.dumps(info, indent=1) + '\n').encode()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w', format=tarfile.PAX_FORMAT) as tar:
        member = tarfile.TarInfo(LABEL_FILE)
        member.size, member.mtime, member.mode = len(data), int(time.time()), 0o644
        tar.addfile(member, io.BytesIO(data))
    return info, buf.getvalue()


def parse_label(block):
    """The label in `block` (the first block of a tape), or None."""
    try:
        with tarfile.open(fileobj=io.BytesIO(block), mode='r:') as tar:
            f = tar.extractfile(LABEL_FILE)
            info = json.loads(f.read())
    except (tarfile.TarError, KeyError, AttributeError, ValueError):
        return None
    return info if info.get('format') == LABEL_FORMAT else None


def read_label(mt, device):
    """('label', info), ('data', None) or ('blank', None). Leaves the tape
    at its beginning."""
    _mt(mt, device, 'rewind')
    try:
        fd = os.open(device, os.O_RDONLY)
        try:
            block = os.read(fd, 1 << 20)
        finally:
            os.close(fd)
    except OSError:
        block = b''                       # a blank tape reads as an error
    _mt(mt, device, 'rewind')
    if not block:
        return 'blank', None
    info = parse_label(block)
    return ('label', info) if info else ('data', None)


def write_label(mt, device, barcode, name):
    """Write a label at the beginning of the tape (ERASES THE TAPE). Leaves
    the tape just after it, at file 1."""
    info, block = make_label(barcode, name)
    _mt(mt, device, 'rewind')
    fd = os.open(device, os.O_WRONLY)
    try:
        n = os.write(fd, block)           # one tape block
        if n != len(block):
            raise OSError(f'short write: {n} of {len(block)} bytes')
    finally:
        os.close(fd)                      # closing writes the filemark
    return info


def tape_info(barcode):
    """The tape's database row, or None (no database: nothing known)."""
    if bkpdb is None:
        return None
    try:
        conn = bkpdb.connect()
    except bkpdb.DBError:
        return None
    try:
        return bkpdb.tape(conn, barcode)
    finally:
        conn.close()


def prepare_for_write(mt, device, barcode, say=print):
    """Get a tape ready to be written without --eod. Raises LabelError if
    it must not be written. Returns where writing will start: 'start' (a
    tape without a label), 'after label' or 'here' (part-way through)."""
    info = tape_info(barcode)
    why = bkpdb.protection(info) if bkpdb else None
    if why:
        raise LabelError(f'{why}; it is only written with Append (--eod)')
    filenum, block = position(mt, device)
    if (filenum, block) != (0, 0):
        return 'here'
    kind, label = read_label(mt, device)
    if kind != 'label':
        return 'start'
    if label.get('barcode') != barcode:
        raise LabelError(f'the tape in the drive is labelled '
                         f'{label.get("barcode")!r} ({label.get("name", "")}), '
                         f'but the library says it is {barcode}')
    _mt(mt, device, 'fsf', 1)
    say(f'{barcode} is labelled {label.get("name") or "(no name)"} '
        f'({label.get("labelled", "")[:10]}): writing after the label')
    return 'after label'


# --- Command line -------------------------------------------------------------


def main(argv):
    import argparse
    import bkp
    bkp.configure()
    p = argparse.ArgumentParser(prog='tapelabel.py',
                                description='Read or write a tape label.',
                                epilog='See the top of tapelabel.py.')
    p.add_argument('-d', '--drive', type=int, choices=sorted(bkp.DRIVES),
                   default=bkp.DEFAULT_DRIVE)
    p.add_argument('tape')
    p.add_argument('action', choices=('read', 'write'))
    p.add_argument('--erase', action='store_true',
                   help='confirm that writing the label erases the tape')
    p.add_argument('--name', help='name to write in the label (default: the '
                                  "tape's name in the database)")
    args = p.parse_args(argv[1:])
    if not args.tape.isalnum():
        p.error('tape names are letters and digits')
    if args.action == 'write' and not args.erase:
        p.error('writing a label erases the tape; add --erase to confirm')

    info = tape_info(args.tape)
    if args.action == 'write':
        why = bkpdb.protection(info) if bkpdb else None
        if why:
            raise bkp.BackupError(f'{why}; unprotect it before labelling')

    bkp.select_drive(args.drive)
    bkp.lock_drive(args.drive)
    bkp.run_live([bkp.CHANGE_SCRIPT, '--drive', str(args.drive),
                  '--load', args.tape])
    volume = bkp.loaded_volume()
    if volume != args.tape:
        raise bkp.BackupError(f'drive {args.drive} holds {volume}, not {args.tape}')

    if args.action == 'read':
        kind, label = read_label(bkp.MT, bkp.TAPE_NST)
        if kind == 'label':
            print(f'Label: {json.dumps(label)}', flush=True)
            if label.get('barcode') != args.tape:
                print(f'WARNING: the label says {label.get("barcode")}, but the '
                      f'library says {args.tape}', flush=True)
        elif kind == 'blank':
            print(f'Label: none ({args.tape} is blank)', flush=True)
        else:
            print(f'Label: none ({args.tape} has data at its beginning, but no '
                  f'label)', flush=True)
        return 0

    name = args.name if args.name is not None else (info or {}).get('name', '')
    print(f'Writing a label on {args.tape} (this erases it)', flush=True)
    label = write_label(bkp.MT, bkp.TAPE_NST, args.tape, name)
    print(f'Label: {json.dumps(label)}', flush=True)
    if bkpdb:
        try:
            conn = bkpdb.connect()
            bkpdb.ensure_schema(conn)
            if args.name is not None:
                bkpdb.save_tape(conn, args.tape, name=args.name)
            bkpdb.set_labelled(conn, args.tape, label['labelled'], name)
            conn.close()
        except bkpdb.DBError as e:
            print(f'WARNING: label written, but not recorded: {e}', flush=True)
    print(f'Labelled {args.tape}. Backups written to it from its beginning '
          f'now start after the label, at file 1.', flush=True)
    return 0


if __name__ == '__main__':
    import signal
    import bkp
    signal.signal(signal.SIGTERM, bkp._terminate)
    try:
        sys.exit(main(sys.argv))
    except (bkp.BackupError, LabelError, OSError) as e:
        print(f'ERROR: {e}', file=sys.stderr)
        sys.exit(1)
