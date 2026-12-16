#!/usr/bin/python3
"""
Write a tar stream of a snapshot directory to stdout, for bkp.py.

Usage: bkp-tape.py [--snar FILE] SNAPDIR                     full / .snar
       bkp-tape.py SNAPDIR INCFILE SCRIPTFILE                zfs diff differential

  --snar FILE  GNU tar snapshot file (tar -g). bkp.py copies it here first
               (empty for a full, the base's for a differential) and copies
               it back afterwards.

Runs on the remote host (dwarf). bkp.py, on the tape host, writes the
stream to tape and changes tapes itself, so there is no --new-volume-script
here: tar can't see the end of the tape through a pipe.

Exits with tar's status, so a failure here fails the backup on the tape
host. The file list goes to stderr (GNU tar does that with -f -).
"""

import subprocess
import sys

BLOCK_SIZE = '512'  # must match BLOCK_SIZE in bkp.py
# Must match SNAR_FLAGS in bkp.py, and come after -v (see there).
SNAR_FLAGS = ['--no-check-device', '--warning=no-new-directory']


def main(argv):
    args = argv[1:]
    snar = None
    if args[:1] == ['--snar']:
        if len(args) < 2:
            print(__doc__.strip(), file=sys.stderr)
            return 2
        snar, args = args[1], args[2:]
    if len(args) not in (1, 3) or (snar and len(args) == 3):
        print(__doc__.strip(), file=sys.stderr)
        return 2

    snapdir = args[0]
    cmd = ['tar', '-b', BLOCK_SIZE, '--format=posix', '-clpvf', '-']
    if snar:
        cmd += [*SNAR_FLAGS, '-g', snar]
    cmd += ['-C', snapdir]
    if len(args) == 3:
        inc_file, script_file = args[1], args[2]
        cmd += ['--verbatim-files-from', '-T', inc_file, script_file]
    else:
        cmd += ['.']
    try:
        return subprocess.run(cmd).returncode
    except FileNotFoundError:
        print('bkp-tape.py: tar not found', file=sys.stderr)
        return 127


if __name__ == '__main__':
    sys.exit(main(sys.argv))
