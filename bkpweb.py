#!/usr/bin/python3
"""
bkpweb: web interface and scheduler for bkp.py.

  bkpweb.py set-password    set the login password (stored as a hash)
  bkpweb.py serve           run the web server and scheduler (systemd runs this)

Configuration and state live in the shared database (bkpdb.py, default
/var/lib/bkpweb/bkp.db): settings, drives, hosts, dataset lists, schedules
and job history. On first start the database is created and the old files
(/etc/bkpweb.json, /root/bkp/tapefs*.txt, schedules, jobs) are imported.
Job logs are files in the log_dir setting (default /var/lib/bkpweb/jobs/).

What it does:
  * Starts bkp.py with options chosen in a form, as a "job": its output is
    kept in a log, with the key lines (datasets, tape changes, errors)
    pulled out. A drive runs one job at a time; others wait in its queue.
  * Runs jobs on schedules (cron syntax, server local time).
  * Shows the library (mtx status), jobs, schedules and the index files.
  * Edits settings, drives, hosts, dataset lists and the password.

Cancelling a job sends SIGTERM to bkp.py and its tar; bkp.py records the
failure as usual. Stopping the service cancels running jobs the same way.
bkp.py also locks each drive, so a cron run and a web run can't collide;
a job whose drive is locked by another backup waits until it's free.

Only Python's standard library is used.
"""

import base64
import getpass
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import shlex
import signal
import ssl
import subprocess
import sys
import threading
import time
import fcntl
import urllib.parse
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from contextlib import closing

import sqlite3
import bkpdb
import catalog

# Settings, drives and hosts from the database; reload_config() refreshes it
# (once per request and per scheduler tick), so changes made with bkpdb.py
# apply without a restart (except the listen address, port and TLS files).
CFG = {}


def db():
    return bkpdb.connect()


def reload_config():
    global CFG
    with closing(db()) as conn:
        cfg = bkpdb.settings(conn)
        cfg['drives'] = bkpdb.drives(conn)
        cfg['hosts'] = bkpdb.hosts(conn)
    catalog.CATALOG_DB = cfg['catalog_db']
    CFG = cfg


def cat_db():
    return catalog.connect()


# --- Passwords --------------------------------------------------------------

PBKDF2_ROUNDS = 300_000


def hash_password(password):
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac('sha256', password.encode(), salt, PBKDF2_ROUNDS)
    return f'pbkdf2_sha256${PBKDF2_ROUNDS}${salt.hex()}${dk.hex()}'


def check_password(password, stored):
    try:
        algo, rounds, salt, want = stored.split('$')
        if algo != 'pbkdf2_sha256':
            return False
        dk = hashlib.pbkdf2_hmac('sha256', password.encode(),
                                 bytes.fromhex(salt), int(rounds))
        return hmac.compare_digest(dk.hex(), want)
    except (ValueError, AttributeError):
        return False


# --- Cron expressions -------------------------------------------------------

CRON_ALIASES = {'@hourly': '0 * * * *', '@daily': '0 0 * * *',
                '@weekly': '0 0 * * 0', '@monthly': '0 0 1 * *'}


class Cron:
    """Five-field cron: minute hour day-of-month month day-of-week.
    Supports *, lists (1,2), ranges (1-5), steps (*/15, 1-30/5).
    Day of week 0-7, 0 and 7 both Sunday. As in cron, when both day fields
    are restricted, a day matches if either does."""

    LIMITS = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]

    def __init__(self, expr):
        self.expr = expr.strip()
        fields = CRON_ALIASES.get(self.expr, self.expr).split()
        if len(fields) != 5:
            raise ValueError('need 5 fields: minute hour day month weekday')
        self.sets = [self._field(f, lo, hi)
                     for f, (lo, hi) in zip(fields, self.LIMITS)]
        if 7 in self.sets[4]:
            self.sets[4] = (self.sets[4] - {7}) | {0}
        self.dom_any = fields[2] == '*'
        self.dow_any = fields[4] == '*'

    @staticmethod
    def _field(text, lo, hi):
        out = set()
        for part in text.split(','):
            m = re.fullmatch(r'(\*|\d+(?:-\d+)?)(?:/(\d+))?', part)
            if not m:
                raise ValueError(f'bad field {text!r}')
            rng, step = m.group(1), int(m.group(2) or 1)
            if rng == '*':
                a, b = lo, hi
            elif '-' in rng:
                a, b = map(int, rng.split('-'))
            else:
                a = b = int(rng)
                if m.group(2):
                    b = hi
            if not (lo <= a <= b <= hi) or step < 1:
                raise ValueError(f'{part!r} out of range {lo}-{hi}')
            out.update(range(a, b + 1, step))
        return out

    def _day_ok(self, d):
        dom = d.day in self.sets[2]
        dow = (d.weekday() + 1) % 7 in self.sets[4]
        if self.dom_any and self.dow_any:
            return True
        if self.dom_any:
            return dow
        if self.dow_any:
            return dom
        return dom or dow

    def matches(self, dt):
        return (dt.minute in self.sets[0] and dt.hour in self.sets[1]
                and dt.month in self.sets[3] and self._day_ok(dt))

    def next_after(self, dt):
        start = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
        day = start.replace(hour=0, minute=0)
        for _ in range(366 * 5):
            if day.month in self.sets[3] and self._day_ok(day):
                for h in sorted(self.sets[1]):
                    for m in sorted(self.sets[0]):
                        t = day.replace(hour=h, minute=m)
                        if t >= start:
                            return t
            day += timedelta(days=1)
        return None


# --- Job parameters -> bkp.py command line ----------------------------------

NAME_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:+-]{0,127}')
TAPE_RE = re.compile(r'[A-Za-z0-9]{1,32}')
LEVELS = ('full', 'zfsdiff', 'snar', 'oneshot')
SNAPSHOT_SOURCE_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.+/-]*@[A-Za-z0-9][A-Za-z0-9_.+-]*')


def tape_names():
    """{barcode: name} for tapes that have a name."""
    try:
        with closing(db()) as conn:
            return {b: t['name'] for b, t in bkpdb.tapes(conn).items() if t['name']}
    except bkpdb.DBError:
        return {}


def tape_label(tag, names):
    """'T05 · Offsite A', or just 'T05'."""
    return f'{tag} · {names[tag]}' if names.get(tag) else tag


class InvalidParams(ValueError):
    pass


def fslists():
    """Names of the dataset lists in the database."""
    with closing(db()) as conn:
        return [name for name, _, _ in bkpdb.fslists(conn)]


# --- Snapshots and what has been backed up, for the New backup form --------

_SNAP_CACHE = {}
_SNAP_LOCK = threading.Lock()


def host_snapshots(host, datasets):
    """{snapshot name: {'created': newest creation time, 'datasets': set}}
    for the datasets on `host`, and a warning (or None). Cached 20 s."""
    key = (host, tuple(datasets))
    with _SNAP_LOCK:
        hit = _SNAP_CACHE.get(key)
        if hit and time.time() - hit[0] < 20:
            return hit[1], hit[2]
    cmd = ['zfs', 'list', '-H', '-p', '-t', 'snapshot', '-o', 'name,creation',
           '-s', 'creation', '-d', '1', *datasets]
    remote = CFG['hosts'].get(host)
    if remote:
        cmd = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', remote,
               shlex.join(cmd)]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as err:
        raise InvalidParams(f'could not list snapshots on {host}: {err}')
    snaps = {}
    for line in r.stdout.splitlines():
        name, _, created = line.partition('\t')
        ds, at, snap = name.partition('@')
        if not at:
            continue
        info = snaps.setdefault(snap, {'created': 0, 'datasets': set()})
        info['datasets'].add(ds)
        try:
            info['created'] = max(info['created'], int(created))
        except ValueError:
            pass
    warning = None
    if r.returncode != 0:
        msg = r.stderr.strip().splitlines()
        if not snaps:
            raise InvalidParams(f'could not list snapshots on {host}: '
                                f'{msg[-1] if msg else "exit status " + str(r.returncode)}')
        warning = msg[-1] if msg else None
    with _SNAP_LOCK:
        _SNAP_CACHE[key] = (time.time(), snaps, warning)
    return snaps, warning


def backed_up(host):
    """{snapshot name: [(dataset, level)]} from the index files: backups of
    `host` that did not fail."""
    out = {}
    d = CFG['vol_dir']
    try:
        names = [n for n in os.listdir(d) if n.endswith('.txt')]
    except OSError:
        return out
    for name in names:
        failed = set()
        try:
            with open(os.path.join(d, name + '.failed'), errors='replace') as f:
                for line in f:
                    parts = line.split(':', 5)
                    if len(parts) >= 5:
                        failed.add((parts[0], parts[1], parts[4].strip()))
        except OSError:
            pass
        try:
            with open(os.path.join(d, name), errors='replace') as f:
                lines = f.read().splitlines()
        except OSError:
            continue
        for line in lines:
            parts = line.split(':', 4)
            if len(parts) != 5 or parts[0] != host or '@' not in parts[1]:
                continue
            level = parts[4].strip()
            if (parts[0], parts[1], level) in failed or level.startswith('oneshot'):
                continue
            ds, snap = parts[1].split('@', 1)
            entry = (ds, level)
            lst = out.setdefault(snap, [])
            if entry not in lst:
                lst.append(entry)
    return out


def snapshot_choices(host, fslist):
    """What the New backup form offers for this host and dataset list."""
    with closing(db()) as conn:
        try:
            entries = bkpdb.fslist(conn, fslist)
        except bkpdb.DBError as err:
            raise InvalidParams(str(err))
    datasets = [ds for h, ds, _ in entries if h == host]
    if not datasets:
        return {'snapshots': [], 'total': 0,
                'warning': f'list {fslist} has no datasets on {host}'}
    snaps, warning = host_snapshots(host, datasets)
    done = backed_up(host)
    wanted = set(datasets)
    out = []
    for snap, info in sorted(snaps.items(), key=lambda kv: kv[1]['created'], reverse=True):
        have = info['datasets'] & wanted
        kinds = {}
        for ds, level in done.get(snap, []):
            if ds not in wanted:
                continue
            kind = ('full' if level == 'full' else
                    '.snar diff' if level == 'snar' else
                    f'.snar diff from {level[5:]}' if level.startswith('snar=') else
                    f'diff from {level}')
            kinds.setdefault(kind, set()).add(ds)
        tags = [k if len(v) == len(wanted) else f'{k} {len(v)}/{len(wanted)}'
                for k, v in sorted(kinds.items(), key=lambda kv: (kv[0] != 'full', kv[0]))]
        out.append({'name': snap, 'created': info['created'], 'have': len(have),
                    'backups': tags,
                    'full': 'full' in kinds,
                    'snar_base': any(k == 'full' or k.startswith('.snar') for k in kinds)})
    return {'snapshots': out, 'total': len(wanted), 'warning': warning}


def clean_params(form):
    """Validate form values; return the params dict stored with a job."""
    g = lambda k: (form.get(k) or '').strip()
    p = {}
    p['host'] = g('host')
    if p['host'] not in CFG['hosts']:
        raise InvalidParams('choose a host')
    p['level'] = g('level')
    if p['level'] not in LEVELS:
        raise InvalidParams('choose a level')
    if p['level'] == 'oneshot':
        src = g('source')
        if not src:
            raise InvalidParams('a one-shot needs a source: a directory, or DATASET@SNAP')
        if ':' in src or '\n' in src or len(src) > 4096:
            raise InvalidParams('the source cannot contain ":"')
        if '@' in src:
            if not SNAPSHOT_SOURCE_RE.fullmatch(src):
                raise InvalidParams(f'not a snapshot name: {src}')
        elif not src.startswith('/'):
            raise InvalidParams('give an absolute path, or DATASET@SNAP')
        p['source'] = src
        p['method'] = g('method') or 'tar'
        if p['method'] not in ('tar', 'zfs'):
            raise InvalidParams('choose tar or zfs send')
        if p['method'] == 'zfs' and '@' not in src:
            raise InvalidParams('zfs send needs a snapshot (DATASET@SNAP)')
    p['base'] = g('base')
    if p['level'] == 'zfsdiff' and not p['base']:
        raise InvalidParams('a zfs diff differential needs a base snapshot')
    if p['level'] in ('full', 'oneshot'):
        p['base'] = ''
    p['snapshot'] = g('snapshot') if p['level'] != 'oneshot' else ''
    for k in ('base', 'snapshot'):
        if p[k] and not NAME_RE.fullmatch(p[k]):
            raise InvalidParams(f'{k}: use the snapshot name only '
                                f'(letters, digits, _ . : + -)')
    if p['snapshot'] and p['snapshot'] == p['base']:
        raise InvalidParams('snapshot and base are the same')
    try:
        p['drive'] = int(g('drive') or CFG['default_drive'])
    except ValueError:
        raise InvalidParams('bad drive')
    if p['drive'] not in CFG['drives']:
        raise InvalidParams('choose a drive')
    if not CFG['drives'][p['drive']]:
        raise InvalidParams(f"drive {p['drive']} has no device set (Settings)")
    tapes = [t for t in re.split(r'[\s,]+', g('tapes')) if t]
    for t in tapes:
        if not TAPE_RE.fullmatch(t):
            raise InvalidParams(f'bad tape name {t!r}')
    if len(set(tapes)) != len(tapes):
        raise InvalidParams('a tape is listed twice')
    p['tapes'] = ','.join(tapes)
    if p['level'] == 'oneshot':
        p['fslist'] = ''
    else:
        p['fslist'] = g('fslist') or CFG['default_fslist']
        if p['fslist'] not in fslists():
            raise InvalidParams('choose a dataset list')
    p['skip_zfs'] = bool(form.get('skip_zfs')) and p['level'] == 'snar'
    p['eod'] = bool(form.get('eod'))
    return p


def clean_position(form):
    """Validate a 'position a tape' request."""
    g = lambda k: (form.get(k) or '').strip()
    tape, where = g('tape'), g('where')
    if not TAPE_RE.fullmatch(tape):
        raise InvalidParams('choose a tape')
    if where != 'eod' and not where.isdigit():
        raise InvalidParams("give a file number (0, 1, 2, ...) or 'eod'")
    try:
        drive = int(g('drive') or CFG['default_drive'])
    except ValueError:
        raise InvalidParams('bad drive')
    if not CFG['drives'].get(drive):
        raise InvalidParams(f'drive {drive} has no device set (Settings)')
    return {'kind': 'position', 'tape': tape, 'where': where, 'drive': drive,
            'note': g('note')[:200]}


def clean_label(form, barcode):
    """Validate a 'read/write the tape's label' request."""
    g = lambda k: (form.get(k) or '').strip()
    action = g('action')
    if action not in ('read', 'write'):
        raise InvalidParams('read or write?')
    if action == 'write' and not form.get('erase'):
        raise InvalidParams('tick the box to confirm that writing a label erases '
                            'the tape')
    try:
        drive = int(g('drive') or CFG['default_drive'])
    except ValueError:
        raise InvalidParams('bad drive')
    if not CFG['drives'].get(drive):
        raise InvalidParams(f'drive {drive} has no device set (Settings)')
    name = g('name')[:100]
    if '\n' in name:
        raise InvalidParams('the name must be one line')
    return {'kind': 'label', 'tape': barcode, 'action': action, 'drive': drive,
            'name': name}


def _drive(form):
    try:
        drive = int((form.get('drive') or '').strip() or CFG['default_drive'])
    except ValueError:
        raise InvalidParams('bad drive')
    if not CFG['drives'].get(drive):
        raise InvalidParams(f'drive {drive} has no device set (Settings)')
    return drive


def clean_restore(form, paths, cat):
    """Validate a 'restore these files' request."""
    g = lambda k: (form.get(k) or '').strip()
    paths = [x for x in paths if x.strip()]
    if not paths:
        raise InvalidParams('tick the files or folders to restore')
    if len(paths) > 20000:
        raise InvalidParams('too many entries ticked; tick their folder instead')
    if any('\n' in x for x in paths):
        raise InvalidParams('bad path')
    p = {'kind': 'restore', 'catalog': cat['id'], 'paths': paths,
         'drive': _drive(form), 'what': f"{cat['host']}:{cat['source']} ({cat['level']})",
         'overwrite': bool(form.get('overwrite'))}
    dest = g('dest') or 'default'
    if form.get('apply_script'):
        if [catalog.canonical(x).rstrip('/') for x in paths] not in (['.'], ['']):
            raise InvalidParams("applying the renames and deletions works on the whole "
                                "differential: tick only 'everything in this backup'")
        if dest == 'default':
            raise InvalidParams('applying the renames and deletions needs the folder where '
                                'the base backup was restored: choose it under Restore to')
        p['apply_script'] = True
    if dest == 'default':
        return p
    to = g('to')
    if not to.startswith('/') or '\n' in to or len(to) > 1000:
        raise InvalidParams('the destination folder must be a full path, starting with /')
    p['to'] = to
    if dest == 'host':
        host = g('host')
        if host not in CFG['hosts']:
            raise InvalidParams('choose a host')
        if CFG['hosts'][host] and cat['format'] == 'multivol':
            raise InvalidParams('this backup is a tar multi-volume archive: restore it '
                                'to a folder on this machine, then copy the files')
        if CFG['hosts'][host]:
            p['host'] = host
    return p


def clean_offsite(form):
    """Validate an offsite run (snapshots, offsite copy, clean-up)."""
    steps = [k for k in ('snapshot', 'send', 'prune') if form.get(k)]
    if not steps:
        raise InvalidParams('tick at least one of: snapshots, offsite copy, clean-up')
    return {'kind': 'offsite', 'drive': 'offsite', 'steps': steps,
            'dry_run': bool(form.get('dry_run'))}


def clean_catalog(form):
    """Validate a 'catalog this backup from tape' request."""
    name = (form.get('index_file') or '').strip()
    if '/' in name or not name.endswith('.txt'):
        raise InvalidParams('bad index file')
    try:
        line = int(form.get('line') or '')
    except ValueError:
        raise InvalidParams('bad line')
    return {'kind': 'catalog', 'index_file': name, 'line': line,
            'drive': _drive(form), 'what': (form.get('what') or '')[:200]}


def build_argv(p):
    if p.get('kind') == 'offsite':
        argv = [sys.executable, CFG['offsite_script'], 'run']
        argv += [f'--no-{k}' for k in ('snapshot', 'send', 'prune') if k not in p['steps']]
        return argv + (['--dry-run'] if p.get('dry_run') else [])
    if p.get('kind') == 'restore':
        argv = [sys.executable, CFG['restore_script'], 'extract', str(p['catalog']),
                '-d', str(p['drive'])]
        if p.get('to'):
            argv += ['--to', p['to']]
        if p.get('host'):
            argv += ['--host', p['host']]
        if p.get('overwrite'):
            argv += ['--overwrite']
        if p.get('apply_script'):
            argv += ['--apply-script']
        return argv + ['--', *p['paths']]
    if p.get('kind') == 'catalog':
        return [sys.executable, CFG['restore_script'], 'catalog', p['index_file'],
                str(p['line']), '-d', str(p['drive'])]
    if p.get('kind') == 'label':
        argv = [sys.executable, CFG['tapelabel_script'], '-d', str(p['drive']),
                p['tape'], p['action']]
        if p['action'] == 'write':
            argv += ['--erase', '--name', p.get('name', '')]
        return argv
    if p.get('kind') == 'position':
        return [sys.executable, CFG['tapepos_script'], '-d', str(p['drive']),
                p['tape'], p['where']]
    argv = [sys.executable, CFG['bkp_script'], '-d', str(p['drive'])]
    if p['level'] != 'oneshot':
        argv += ['-f', p['fslist']]
    if p.get('eod'):
        argv += ['--eod']
    if p.get('tapes'):
        argv += ['-t', p['tapes']]
    if p.get('snapshot'):
        argv += ['-s', p['snapshot']]
    if p.get('skip_zfs'):
        argv += ['--skip-zfs']
    if p['level'] == 'oneshot':
        return argv + ['--source', p['source'], '--method', p.get('method', 'tar'),
                       p['host'], 'oneshot']
    level = {'full': 'full', 'zfsdiff': p.get('base', ''),
             'snar': f"snar={p['base']}" if p.get('base') else 'snar'}[p['level']]
    return argv + [p['host'], level]


def describe(p):
    if p.get('kind') == 'offsite':
        names = {'snapshot': 'snapshots', 'send': 'offsite copy', 'prune': 'clean-up'}
        steps = [names[k] for k in ('snapshot', 'send', 'prune') if k in p['steps']]
        if p.get('dry_run') and 'prune' in p['steps']:
            steps[-1] += ' (dry run)'
        return 'offsite: ' + ', '.join(steps)
    if p.get('kind') == 'restore':
        n = len(p['paths'])
        what = catalog.display(p['paths'][0]) if n == 1 else f'{n} entries'
        to = (f"{p['host']}:{p['to']}" if p.get('host') else p.get('to')
              or 'the restore folder')
        over = ', overwriting' if p.get('overwrite') else ''
        if p.get('apply_script'):
            over += ', applying renames and deletions'
        return (f"restore {what} from {p.get('what', 'catalog ' + str(p['catalog']))} "
                f"to {to}{over}, drive {p['drive']}")
    if p.get('kind') == 'catalog':
        return (f"catalog {p.get('what') or 'backup'} from tape "
                f"({p['index_file']} line {p['line']}), drive {p['drive']}")
    if p.get('kind') == 'label':
        what = (f"write label{' ' + repr(p['name']) if p.get('name') else ''} on"
                if p['action'] == 'write' else 'read label of')
        return f"{what} tape {p['tape']}, drive {p['drive']}"
    if p.get('level') == 'oneshot':
        how = 'zfs send' if p.get('method') == 'zfs' else 'tar'
        append = ', append' if p.get('eod') else ''
        return f"{p['host']} one-shot {p['source']} ({how}), drive {p['drive']}{append}"
    if p.get('kind') == 'position':
        where = 'end of data' if p['where'] == 'eod' else f"file {p['where']}"
        note = f" ({p['note']})" if p.get('note') else ''
        return f"position tape {p['tape']} at {where}, drive {p['drive']}{note}"
    level = {'full': 'full', 'zfsdiff': f"zfs diff from {p.get('base')}",
             'snar': f"snar from {p.get('base') or 'latest'}"}[p['level']]
    snap = p.get('snapshot') or 'newest'
    append = ', append' if p.get('eod') else ''
    return f"{p['host']} {level}, snapshot {snap}, drive {p['drive']}{append}"


# --- Drive locks (shared with bkp.py) ---------------------------------------


def drive_lock_holder(drive):
    """Text in the drive's lock file if another process holds it, else None."""
    name = 'bkp-offsite.lock' if drive == 'offsite' else f'bkp-drive{drive}.lock'
    path = os.path.join(CFG['lock_dir'], name)
    try:
        f = open(path)
    except OSError:
        return None
    with f:
        try:
            fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return f.read().strip() or 'locked'
        fcntl.flock(f, fcntl.LOCK_UN)
    return None


# --- Jobs -------------------------------------------------------------------

EVENT_RE = re.compile(
    r'^(===|ERROR|WARNING|NOTE|Done\.|Source snapshot|Drive \d|Tapes allowed|'
    r'Datasets from|Saved |changetape:|  \S+: (\.snar|SKIPPED)|\d+ changes:|'
    r'bkp\.py: error|Positioned:|Moving to|Read it with|Total bytes written|'
    r'One-shot:|Label:|Writing a label|Labelled |\S+ is labelled|Restore:|Restored |'
    r'Reading |Skipped \d+ records|mt fsr did not|Total bytes read|Cataloguing |'
    r'Catalogued |Already catalogued|Running the restore script|Restore script|Offsite: (?!snapshot )|\S+ starts with a tar volume|restore\.py: error)')
ACTIVE = ('queued', 'running')
WAITING = 'waiting for a tape (choose one on the Overview page)'


JOB_COLUMNS = ('id', 'created', 'source', 'params', 'argv', 'drive', 'status',
               'started', 'ended', 'exit_code', 'pid', 'summary', 'dataset',
               'tape', 'index_file', 'lines', 'log_file', 'cancel_requested')


def job_from_row(conn, row):
    job = dict(row)
    job['params'] = json.loads(job['params'])
    job['argv'] = json.loads(job['argv'])
    job['cancel_requested'] = bool(job['cancel_requested'])
    job['events'] = [[r['at'], r['line']] for r in conn.execute(
        'SELECT at, line FROM events WHERE job_id = ? ORDER BY seq', (job['id'],))]
    return job


class Jobs:
    """Jobs live in the database. Queued and running ones are also kept in
    memory (self.active), where the scheduler and the output reader update
    them; they are written back as they change."""

    def __init__(self):
        self.lock = threading.Lock()
        self.active = {}
        self.procs = {}
        with closing(db()) as conn:
            with conn:
                conn.execute(
                    "UPDATE jobs SET status = 'interrupted', "
                    "ended = COALESCE(ended, ?), "
                    "summary = 'service stopped while it was running' "
                    "WHERE status = 'running'", (time.time(),))
            for row in conn.execute("SELECT * FROM jobs WHERE status = 'queued'"):
                job = job_from_row(conn, row)
                job['_seq'] = len(job['events'])
                self.active[job['id']] = job

    def _save(self, job, conn=None):
        values = [job[c] for c in JOB_COLUMNS]
        values[3], values[4] = json.dumps(job['params']), json.dumps(job['argv'])
        values[-1] = int(bool(job.get('cancel_requested')))
        sql = (f'INSERT INTO jobs ({", ".join(JOB_COLUMNS)}) VALUES '
               f'({", ".join("?" * len(JOB_COLUMNS))}) ON CONFLICT(id) DO UPDATE SET '
               + ', '.join(f'{c} = excluded.{c}' for c in JOB_COLUMNS[1:]))
        own = conn is None
        conn = conn or db()
        try:
            with conn:
                conn.execute(sql, values)
        finally:
            if own:
                conn.close()

    def log_path(self, job):
        return job.get('log_file') or os.path.join(CFG['log_dir'], job['id'] + '.log')

    def add(self, params, source):
        job_id = datetime.now().strftime('%Y%m%d-%H%M%S-') + secrets.token_hex(2)
        job = {'id': job_id, 'created': time.time(), 'source': source,
               'params': params, 'argv': build_argv(params),
               'drive': params['drive'], 'status': 'queued', 'started': None,
               'ended': None, 'exit_code': None, 'pid': None, 'summary': '',
               'events': [], 'lines': 0, 'dataset': '', 'tape': '',
               'index_file': '', 'cancel_requested': False, '_seq': 0,
               'log_file': os.path.join(CFG['log_dir'], job_id + '.log')}
        with self.lock:
            self._save(job)
            self.active[job_id] = job
        return job

    def get(self, job_id):
        job = self.active.get(job_id)
        if job:
            return job
        with closing(db()) as conn:
            row = conn.execute('SELECT * FROM jobs WHERE id = ?', (job_id,)).fetchone()
            return job_from_row(conn, row) if row else None

    def recent(self, n=200, where='', args=()):
        with closing(db()) as conn:
            rows = conn.execute(f'SELECT * FROM jobs {where} ORDER BY created DESC '
                                f'LIMIT ?', (*args, n)).fetchall()
            return [self.active.get(r['id']) or job_from_row(conn, r) for r in rows]

    def running_on(self, drive):
        return next((j for j in self.active.values()
                     if j['status'] == 'running' and j['drive'] == drive), None)

    def queued_on(self, drive):
        return sorted((j for j in self.active.values()
                       if j['status'] == 'queued' and j['drive'] == drive),
                      key=lambda j: j['created'])

    def dispatch(self):
        """Start the oldest queued job on each idle drive."""
        with self.lock:
            for drive in {j['drive'] for j in self.active.values()}:
                if self.running_on(drive):
                    continue
                queued = self.queued_on(drive)
                if not queued:
                    continue
                job = queued[0]
                holder = drive_lock_holder(drive)
                if holder:
                    summary = (f'waiting: another offsite run ({holder})' if drive == 'offsite'
                               else f'waiting: drive {drive} in use ({holder})')
                    if job['summary'] != summary:
                        job['summary'] = summary
                        self._save(job)
                    continue
                self._start(job)

    def _start(self, job):
        os.makedirs(CFG['log_dir'], exist_ok=True)
        log = open(self.log_path(job), 'ab', buffering=0)
        env = dict(os.environ, PYTHONUNBUFFERED='1', BKP_DB=bkpdb.DB_PATH)
        try:
            proc = subprocess.Popen(job['argv'], stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL,
                                    cwd=CFG['workdir'], env=env,
                                    start_new_session=True)
        except OSError as err:
            log.close()
            job.update(status='failed', ended=time.time(),
                       summary=f'could not start bkp.py: {err}')
            self._save(job)
            self.active.pop(job['id'], None)
            return
        job.update(status='running', started=time.time(), pid=proc.pid,
                   summary='')
        self.procs[job['id']] = proc
        self._save(job)
        threading.Thread(target=self._pump, args=(job, proc, log),
                         daemon=True).start()

    def _pump(self, job, proc, log):
        """Copy output to the log; keep key lines; finish the job."""
        last_save = time.time()
        conn = db()
        with log, closing(conn):
            for raw in proc.stdout:
                log.write(raw)
                line = raw.decode('utf-8', 'replace').rstrip('\n')
                job['lines'] += 1
                if EVENT_RE.match(line):
                    job['lines'] -= 1
                    now = time.time()
                    job['events'].append([now, line])
                    del job['events'][:-300]
                    with conn:
                        conn.execute('INSERT INTO events VALUES (?, ?, ?, ?)',
                                     (job['id'], job['_seq'], now, line))
                    job['_seq'] += 1
                    if line.startswith('=== '):
                        job['dataset'] = line[4:]
                    if line.startswith(('changetape:', 'Drive ')):
                        _library_cache['at'] = 0       # tape moved: re-read
                    m = re.search(r'tape ([^\s,]+),|now on ([^\s,]+)', line)
                    if m and (line.startswith(('Drive', 'Positioned'))
                              or 'now on' in line):
                        job['tape'] = m.group(1) or m.group(2)
                    m = re.match(r'Reading (\S+), file', line)
                    if m:
                        job['tape'] = m.group(1)
                    if line.startswith('Offsite: done'):
                        job['summary'] = line[len('Offsite: '):]
                    m = re.match(r'Offsite: sending (\S+)', line)
                    if m:
                        job['dataset'] = m.group(1)
                    if line.startswith(('Restored ', 'Catalogued ', 'Already catalogued')):
                        job['summary'] = line
                    if line.startswith('Done. Index: '):
                        job['index_file'] = line[len('Done. Index: '):]
                    if line.startswith(('ERROR', 'bkp.py: error', 'restore.py: error')):
                        job['summary'] = line
                    if 'WAITING for a tape' in line:
                        job['summary'] = WAITING
                        self._save(job, conn)
                    elif 'as chosen' in line and job['summary'] == WAITING:
                        job['summary'] = ''
                        self._save(job, conn)
                if time.time() - last_save > 5:
                    self._save(job, conn)
                    last_save = time.time()
            rc = proc.wait()
            with self.lock:
                self.procs.pop(job['id'], None)
                job['exit_code'] = rc
                job['ended'] = time.time()
                if job.get('cancel_requested'):
                    job['status'] = 'cancelled'
                else:
                    job['status'] = 'ok' if rc == 0 else 'failed'
                if rc == 0 and not job['summary']:
                    job['summary'] = 'done'
                elif rc != 0 and not job['summary']:
                    job['summary'] = f'exited with status {rc}'
                self._save(job, conn)
                self.active.pop(job['id'], None)

    def cancel(self, job_id):
        with self.lock:
            job = self.active.get(job_id)
            if not job:
                return
            if job['status'] == 'queued':
                job.update(status='cancelled', ended=time.time(),
                           summary='cancelled before it started')
                self._save(job)
                self.active.pop(job_id, None)
                return
            job['cancel_requested'] = True
            self._save(job)
            proc = self.procs.get(job_id)
        if proc:
            self._signal(proc, signal.SIGTERM)
            threading.Thread(target=self._kill_later, args=(proc,),
                             daemon=True).start()

    @staticmethod
    def _signal(proc, sig):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass

    def _kill_later(self, proc, grace=60):
        try:
            proc.wait(grace)
        except subprocess.TimeoutExpired:
            self._signal(proc, signal.SIGKILL)

    def stop_all(self, grace=45):
        """Cancel running jobs (service shutdown) and wait for them."""
        with self.lock:
            running = [j['id'] for j in self.active.values()
                       if j['status'] == 'running']
        for job_id in running:
            self.cancel(job_id)
        deadline = time.time() + grace
        for job_id in running:
            proc = self.procs.get(job_id)
            if proc:
                try:
                    proc.wait(max(0.1, deadline - time.time()))
                except subprocess.TimeoutExpired:
                    self._signal(proc, signal.SIGKILL)
        # give the output readers a moment to record the final status
        end = time.time() + 5
        while any(j in self.active for j in running) and time.time() < end:
            time.sleep(0.1)


# --- Schedules --------------------------------------------------------------


def schedule_from_row(row):
    s = dict(row)
    s['params'] = json.loads(s['params'])
    s['enabled'] = bool(s['enabled'])
    return s


class Schedules:
    def __init__(self, jobs):
        self.jobs = jobs
        self.lock = threading.Lock()

    @property
    def items(self):
        with closing(db()) as conn:
            return [schedule_from_row(r) for r in
                    conn.execute('SELECT * FROM schedules ORDER BY name')]

    def get(self, sid):
        with closing(db()) as conn:
            row = conn.execute('SELECT * FROM schedules WHERE id = ?',
                               (sid,)).fetchone()
        return schedule_from_row(row) if row else None

    def upsert(self, sid, name, cron, params, enabled):
        Cron(cron)                                   # raises ValueError
        with self.lock, closing(db()) as conn, conn:
            if sid and conn.execute('SELECT 1 FROM schedules WHERE id = ?',
                                    (sid,)).fetchone():
                conn.execute('UPDATE schedules SET name = ?, cron = ?, params = ?, '
                             'enabled = ? WHERE id = ?',
                             (name, cron, json.dumps(params), int(enabled), sid))
            else:
                sid = secrets.token_hex(4)
                conn.execute('INSERT INTO schedules VALUES (?, ?, ?, ?, ?, NULL, NULL)',
                             (sid, name, cron, int(enabled), json.dumps(params)))
        return sid

    def delete(self, sid):
        with self.lock, closing(db()) as conn, conn:
            conn.execute('DELETE FROM schedules WHERE id = ?', (sid,))

    def toggle(self, sid):
        with self.lock, closing(db()) as conn, conn:
            conn.execute('UPDATE schedules SET enabled = 1 - enabled WHERE id = ?',
                         (sid,))

    def fire(self, s, why, last_fired=None):
        job = self.jobs.add(s['params'], f"schedule: {s['name']} ({why})")
        with closing(db()) as conn, conn:
            conn.execute('UPDATE schedules SET last_job = ?, '
                         'last_fired = COALESCE(?, last_fired) WHERE id = ?',
                         (job['id'], last_fired, s['id']))
        return job

    def tick(self, now=None):
        """Queue the jobs of schedules due this minute (once per minute)."""
        now = (now or datetime.now()).replace(second=0, microsecond=0)
        key = now.strftime('%Y-%m-%d %H:%M')
        with self.lock:
            for s in self.items:
                if not s['enabled'] or s.get('last_fired') == key:
                    continue
                try:
                    due = Cron(s['cron']).matches(now)
                except ValueError:
                    continue
                if due:
                    try:
                        self.fire(s, 'scheduled', last_fired=key)
                    except InvalidParams as err:
                        print(f'schedule {s["name"]}: {err}', file=sys.stderr)


# --- Transfer rates -------------------------------------------------------
#
# Every backup holds its drive's lock file, which names bkp.py's process
# (web, cron or shell runs alike). Every few seconds the sampler follows that
# process and everything it started, and adds up what was written (wchar in
# /proc/PID/io) by the processes that have the tape drive open (local tar, or
# bkp.py itself for a streamed remote backup) or a staging file on the SSD
# ('zfs' datasets). tar's counter includes its file listing, so the rate can
# read a little high (usually well under 1%).

from collections import deque

RATE_WINDOW = 10          # seconds the current rate is averaged over
RATE_INTERVAL = 2         # seconds between samples


def _children_map():
    kids = {}
    for name in os.listdir('/proc'):
        if not name.isdigit():
            continue
        try:
            with open(f'/proc/{name}/stat') as f:
                ppid = int(f.read().rsplit(')', 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            continue
        kids.setdefault(ppid, []).append(int(name))
    return kids


def _tree(root, kids):
    out, i = [root], 0
    while i < len(out):
        out += kids.get(out[i], [])
        i += 1
    return out


def _io(pid):
    """(rchar, wchar) of a process, or None."""
    try:
        with open(f'/proc/{pid}/io') as f:
            vals = dict(line.split(':', 1) for line in f)
        return int(vals['rchar']), int(vals['wchar'])
    except (OSError, KeyError, ValueError):
        return None


def _writes_to(pid, tape, staging):
    """'tape' or 'staging' if the process has the drive or a staging file
    open, else None."""
    kind = None
    try:
        for fd in os.listdir(f'/proc/{pid}/fd'):
            try:
                target = os.readlink(f'/proc/{pid}/fd/{fd}')
            except OSError:
                continue
            if target == tape:
                try:
                    with open(f'/proc/{pid}/fdinfo/{fd}') as f:
                        flags = next(int(l.split()[1], 8) for l in f
                                     if l.startswith('flags:'))
                except (OSError, StopIteration, ValueError):
                    flags = 1
                return 'read' if flags & 3 == 0 else 'tape'
            if staging and target.startswith(staging):
                kind = 'staging'
    except OSError:
        pass
    return kind


def _progress_file(drive):
    """{'pid', 'written', 'read'} from bkp-drive<N>.progress, or None."""
    try:
        with open(os.path.join(CFG['lock_dir'], f'bkp-drive{drive}.progress')) as f:
            vals = dict(line.split(None, 1) for line in f if line.strip())
        return {'pid': int(vals['pid']), 'written': int(vals['written']),
                'read': int(vals['read'])}
    except (OSError, KeyError, ValueError):
        return None


class RateSampler:
    def __init__(self):
        self.lock = threading.Lock()
        self.state = {}           # drive -> tracking state

    def sample(self):
        kids = None
        now = time.monotonic()
        for drive, device in CFG['drives'].items():
            holder = drive_lock_holder(drive) if device else None
            m = re.match(r'pid (\d+):', holder or '')
            st = self.state.get(drive)
            if not m:
                with self.lock:
                    self.state.pop(drive, None)
                continue
            root = int(m.group(1))
            if not st or st['root'] != root:
                st = {'root': root, 'start': now, 'seen': None, 'last': {},
                      'tape': 0, 'staging': 0, 'read': 0, 'hist': deque(),
                      'phase': 'idle'}
            if kids is None:
                kids = _children_map()
            tape = os.path.realpath(device)
            staging = CFG['ssd_tmp']
            first = st['seen'] is None
            seen = set()
            tree = _tree(root, kids)
            # bkp.py / restore.py publish exact tape byte counts; a process's
            # total I/O (below) also counts its catalog database writes.
            exact = _progress_file(drive)
            exact_pid = exact['pid'] if exact and exact['pid'] in tree else None
            counters = []
            if exact_pid:
                counters += [((exact_pid, 'tape'), 'tape', exact['written'], True),
                             ((exact_pid, 'read'), 'read', exact['read'], True)]
            for pid in tree:
                io_ = _io(pid)
                if io_ is None:
                    continue
                kind = _writes_to(pid, tape, staging)
                if not kind or (pid == exact_pid and kind in ('tape', 'read')):
                    continue
                w = io_[0] if kind == 'read' else io_[1]
                counters.append(((pid, kind), kind, w, False))
            for key, kind, w, whole in counters:
                seen.add(key)
                prev = st['last'].get(key)
                if prev is None:
                    # started since we began watching, or an exact counter: count
                    # all of it; already running when we began: from now on
                    prev = w if first and not whole else 0
                st[kind] += max(0, w - prev)
                st['last'][key] = w
            st['last'] = {p: v for p, v in st['last'].items() if p in seen}
            st['seen'] = now
            st['hist'].append((now, st['tape'], st['staging'], st['read']))
            while st['hist'] and now - st['hist'][0][0] > RATE_WINDOW:
                st['hist'].popleft()
            with self.lock:
                self.state[drive] = st

    def rates(self):
        """{drive: {...}} for drives with a backup running."""
        out = {}
        with self.lock:
            items = list(self.state.items())
        for drive, st in items:
            h = st['hist']
            if len(h) < 2:
                out[drive] = {'phase': 'starting', 'rate': 0, 'avg': 0,
                              'total': st['tape']}
                continue
            dt = h[-1][0] - h[0][0]
            tape_rate = (h[-1][1] - h[0][1]) / dt if dt else 0
            stage_rate = (h[-1][2] - h[0][2]) / dt if dt else 0
            read_rate = (h[-1][3] - h[0][3]) / dt if dt else 0
            elapsed = h[-1][0] - st['start']
            phase = ('tape' if tape_rate > 0 else 'reading' if read_rate > 0 else
                     'staging' if stage_rate > 0 else 'idle')
            reading = phase == 'reading' or (phase == 'idle' and st['read'] > st['tape'])
            out[drive] = {'phase': phase,
                          'rate': {'tape': tape_rate, 'reading': read_rate,
                                   'staging': stage_rate}.get(phase, 0),
                          'avg': (st['read'] if reading else st['tape']) / elapsed
                          if elapsed > 0 else 0,
                          'total': st['read'] if reading else st['tape'],
                          'reading': reading}
        return out


RATES = RateSampler()


def fmt_bytes(n):
    for unit in ('B', 'kB', 'MB', 'GB', 'TB'):
        if n < 1000 or unit == 'TB':
            return f'{n:.0f} {unit}' if unit == 'B' else f'{n:.1f} {unit}'
        n /= 1000


def rate_texts(r):
    """(short, long) descriptions of one drive's transfer."""
    if not r:
        return '', ''
    if r['phase'] == 'starting':
        return 'measuring…', 'measuring…'
    total = (f"{fmt_bytes(r['total'])} read so far" if r.get('reading')
             else f"{fmt_bytes(r['total'])} to tape so far")
    if r['phase'] == 'reading':
        return (f"reading {fmt_bytes(r['rate'])}/s",
                f"{fmt_bytes(r['rate'])}/s from tape · average "
                f"{fmt_bytes(r['avg'])}/s · {total}")
    if r['phase'] == 'tape':
        return (f"{fmt_bytes(r['rate'])}/s",
                f"{fmt_bytes(r['rate'])}/s to tape · average "
                f"{fmt_bytes(r['avg'])}/s · {total}")
    if r['phase'] == 'staging':
        return (f"staging {fmt_bytes(r['rate'])}/s",
                f"staging the zfs stream on the SSD at {fmt_bytes(r['rate'])}/s · {total}")
    idle = 'not reading' if r.get('reading') else 'not writing'
    return idle, f'{idle} right now · {total}'


def tape_usage():
    """{barcode: [(index file mtime, index file name, line fields)]}, newest first."""
    out = {}
    d = CFG['vol_dir']
    try:
        names = [n for n in os.listdir(d) if n.endswith('.txt')]
    except OSError:
        return out
    for n in names:
        path = os.path.join(d, n)
        try:
            mtime = os.path.getmtime(path)
            with open(path, errors='replace') as f:
                for line in f:
                    parts = line.strip().split(':', 4)
                    if len(parts) == 5:
                        out.setdefault(parts[2], []).append((mtime, n, parts))
        except OSError:
            continue
    for v in out.values():
        v.sort(key=lambda x: x[0], reverse=True)
    return out


# --- Library ----------------------------------------------------------------

_library_cache = {'at': 0, 'data': None}


def library(refresh=False):
    """Parse mtx status: {'drives': {n: (tag, slot)|None}, 'slots': {n: (tag, io)}}"""
    if not refresh and time.time() - _library_cache['at'] < 20:
        return _library_cache['data']
    data = {'drives': {}, 'slots': {}, 'error': None,
            'at': datetime.now().strftime('%H:%M:%S')}
    try:
        lock = open(os.path.join(CFG['lock_dir'], 'bkp-changer.lock'), 'a')
    except OSError as err:
        data['error'] = f'cannot open the changer lock: {err}'
        return data
    try:
        for _ in range(10):
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(1)
        else:
            lock.close()
            old = dict(_library_cache['data'] or data)
            old['error'] = 'tape change in progress; showing the last reading'
            return old
        out = subprocess.run([CFG['mtx'], '-f', CFG['tape_changer'], 'status'],
                             capture_output=True, text=True, timeout=60)
        if out.returncode != 0:
            raise OSError(out.stderr.strip() or f'mtx exited {out.returncode}')
        tag_re = re.compile(r'VolumeTag\s*=\s*(\S+)')
        for line in out.stdout.splitlines():
            m = re.match(r'\s*Data Transfer Element (\d+):(\w+)', line)
            if m:
                tag = tag_re.search(line)
                src = re.search(r'Storage Element (\d+) Loaded', line)
                data['drives'][int(m.group(1))] = None if m.group(2) == 'Empty' \
                    else ((tag.group(1) if tag else '?'),
                          int(src.group(1)) if src else None)
                continue
            m = re.match(r'\s*Storage Element (\d+)( IMPORT/EXPORT)?:(\w+)', line)
            if m:
                tag = tag_re.search(line)
                data['slots'][int(m.group(1))] = (
                    tag.group(1) if tag and m.group(3) == 'Full' else
                    ('?' if m.group(3) == 'Full' else None), bool(m.group(2)))
    except (OSError, subprocess.TimeoutExpired) as e:
        data['error'] = str(e)
    finally:
        lock.close()
    _library_cache.update(at=time.time(), data=data)
    return data


# --- HTML -------------------------------------------------------------------

CSS = """
:root{--bg:#f6f7f9;--card:#fff;--fg:#1d2330;--mute:#6b7385;--line:#e2e5eb;
--acc:#2457d6;--ok:#1f8a4c;--bad:#c62f2f;--warn:#b7791f;--chip:#eef1f6}
@media (prefers-color-scheme:dark){:root{--bg:#14171d;--card:#1c2028;--fg:#e4e7ee;
--mute:#949cad;--line:#2c323d;--acc:#7aa2ff;--ok:#4cc38a;--bad:#ff6b6b;--warn:#f0b45a;
--chip:#262c37}}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,-apple-system,Segoe UI,
Roboto,sans-serif;background:var(--bg);color:var(--fg)}
header{display:flex;gap:22px;align-items:center;padding:12px 24px;background:var(--card);
border-bottom:1px solid var(--line)}header b{font-size:17px;margin-right:12px}
header a{color:var(--mute);text-decoration:none}header a.on,header a:hover{color:var(--fg)}
main{max-width:1150px;margin:22px auto;padding:0 20px}
h1{font-size:21px;margin:0 0 16px}h2{font-size:16px;margin:0 0 12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;
padding:16px 18px;margin-bottom:18px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:18px}
table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:7px 8px;
border-bottom:1px solid var(--line);vertical-align:top}th{color:var(--mute);font-weight:500;
font-size:13px}tr:last-child td{border-bottom:0}
a{color:var(--acc)}code,pre,.mono{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
font-size:13px}pre{background:var(--chip);padding:12px;border-radius:8px;overflow:auto;
max-height:520px;white-space:pre-wrap;word-break:break-all;margin:0}
.st{display:inline-block;padding:1px 9px;border-radius:99px;font-size:12px;font-weight:600;
background:var(--chip)}.st.ok{color:var(--ok)}.st.failed,.st.interrupted{color:var(--bad)}
.st.running{color:var(--acc)}.st.queued,.st.cancelled{color:var(--warn)}
.mute{color:var(--mute)}.small{font-size:13px}
label{display:block;font-size:13px;color:var(--mute);margin:12px 0 4px}
input[type=text],input[type=password],select{width:100%;padding:8px 10px;border:1px solid var(--line);
border-radius:7px;background:var(--bg);color:var(--fg);font:inherit}
.row{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:0 16px}
button,.btn{display:inline-block;padding:8px 16px;border-radius:7px;border:1px solid var(--line);
background:var(--card);color:var(--fg);font:inherit;cursor:pointer;text-decoration:none}
button.primary{background:var(--acc);border-color:var(--acc);color:#fff}
button.danger{color:var(--bad)}form.inline{display:inline}
.chips{display:flex;flex-wrap:wrap;gap:6px}.chip{padding:3px 9px;border-radius:6px;
background:var(--chip);font-size:12.5px;border:1px solid transparent;cursor:pointer}
.chip.empty{opacity:.45;cursor:default}.chip.io{border-color:var(--warn)}
.chip.picked{border-color:var(--acc);color:var(--acc)}
.drive{display:flex;justify-content:space-between;align-items:center;padding:8px 0;
border-bottom:1px solid var(--line)}.drive:last-child{border:0}
.err{background:color-mix(in srgb,var(--bad) 12%,transparent);color:var(--bad);
padding:10px 14px;border-radius:8px;margin-bottom:14px}
.kv{display:grid;grid-template-columns:140px 1fr;gap:6px 12px}.kv div:nth-child(odd){color:var(--mute)}
"""


def e(text):
    return html.escape(str(text if text is not None else ''))


def opt(vals, cur):
    return ''.join(
        f'<option value="{e(v)}"{" selected" if str(v) == str(cur) else ""}>{e(label)}</option>'
        for v, label in vals)


def fmt_day(ts):
    return time.strftime('%Y-%m-%d', time.localtime(ts)) if ts else ''


def fmt_time(ts):
    return datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M') if ts else ''


def fmt_dur(job):
    if not job.get('started'):
        return ''
    secs = int((job.get('ended') or time.time()) - job['started'])
    return f'{secs // 3600}h{secs % 3600 // 60:02d}m' if secs >= 3600 \
        else f'{secs // 60}m{secs % 60:02d}s'


def dur_html(job):
    """Duration that keeps counting in the browser while the job runs."""
    if not job.get('started'):
        return ''
    return (f'<span class="dur" data-start="{job["started"]}" '
            f'data-end="{job.get("ended") or ""}">{e(fmt_dur(job))}</span>')


def fmt_events(job):
    return '\n'.join(f'{datetime.fromtimestamp(at):%H:%M:%S} {line}'
                     for at, line in job['events'])


def status_badge(job):
    return f'<span class="st {e(job["status"])}">{e(job["status"])}</span>'


PAGE_JS = """
const skew=Date.now()/1000-parseFloat(document.body.dataset.now);
function fmtDur(s){s=Math.max(0,Math.floor(s));const p=n=>String(n).padStart(2,'0');
return s>=3600?Math.floor(s/3600)+'h'+p(Math.floor(s%3600/60))+'m':Math.floor(s/60)+'m'+p(s%60)+'s'}
function tick(){const now=Date.now()/1000-skew;document.querySelectorAll('.dur').forEach(el=>{
if(el.dataset.start&&!el.dataset.end)el.textContent=fmtDur(now-parseFloat(el.dataset.start))})}
setInterval(tick,1000);tick();
async function state(){try{const r=await fetch('/api/state');if(!r.ok)return;
const j=await r.json();document.querySelectorAll('.rate').forEach(el=>{
const x=(j.rates||{})[el.dataset.drive];el.textContent=x?(el.dataset.long?x.long:x.short):''});
const a=document.activeElement;if(a&&/^(INPUT|SELECT|TEXTAREA)$/.test(a.tagName))return;
if(j.sig!==document.body.dataset.sig)location.reload()}catch(err){}}
if(document.body.dataset.sig){state();setInterval(state,3000)}
"""


def page(title, body, nonce, active='', sig=''):
    nav = ''.join(f'<a href="{href}" class="{"on" if key == active else ""}">{name}</a>'
                  for key, href, name in [('home', '/', 'Overview'),
                                          ('new', '/new', 'New backup'),
                                          ('jobs', '/jobs', 'Jobs'),
                                          ('restore', '/restore', 'Restore'),
                                          ('offsite', '/offsite', 'Offsite'),
                                          ('sched', '/schedules', 'Schedules'),
                                          ('tapes', '/tapes', 'Tapes'),
                                          ('lists', '/lists', 'Dataset lists'),
                                          ('index', '/index', 'Index files'),
                                          ('settings', '/settings', 'Settings')])
    return f"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{e(title)} · tape backup</title><style nonce="{nonce}">{CSS}</style></head>
<body data-now="{time.time()}" data-sig="{e(sig)}"><header><b>Tape backup</b>{nav}</header>
<main>{body}</main><script nonce="{nonce}">{PAGE_JS}</script></body></html>"""


def jobs_table(jobs, empty='No jobs yet.'):
    if not jobs:
        return f'<p class="mute">{empty}</p>'
    rows = ''.join(
        f'<tr><td><a href="/jobs/{e(j["id"])}" class="mono">{e(j["id"])}</a></td>'
        f'<td>{status_badge(j)}</td><td>{e(describe(j["params"]))}'
        f'<div class="mute small">{e(j["source"])}</div></td>'
        f'<td class="small">{e(fmt_time(j["started"] or j["created"]))}'
        f'<div class="mute">{dur_html(j)}</div></td>'
        f'<td class="small">{e(j.get("summary") or j.get("dataset") or "")}'
        + (f'<div class="mute rate" data-drive="{j["drive"]}"></div>'
           if j['status'] == 'running' else '') + '</td></tr>'
        for j in jobs)
    return ('<table><tr><th>Job</th><th>Status</th><th>What</th><th>Started</th>'
            f'<th>Result</th></tr>{rows}</table>')


def params_form(p, csrf, action, extra='', submit='Start backup', schedule=False):
    p = p or {}
    opt = lambda vals, cur: ''.join(
        f'<option value="{e(v)}"{" selected" if str(v) == str(cur) else ""}>{e(label)}</option>'
        for v, label in vals)
    lib = library()
    names = tape_names()
    nm = lambda tag: f'<span class="mute"> {e(names[tag])}</span>' if names.get(tag) else ''
    chips = ''.join(
        f'<span class="chip{" io" if io else ""}" data-tape="{e(tag)}">{e(tag)}{nm(tag)}'
        f'<span class="mute"> ·{n}</span></span>'
        for n, (tag, io) in sorted(lib['slots'].items()) if tag and tag != '?')
    chips += ''.join(f'<span class="chip" data-tape="{e(v[0])}" data-drive="{d}">{e(v[0])}{nm(v[0])}'
                     f'<span class="mute"> ·drive {d}</span></span>'
                     for d, v in sorted(lib['drives'].items()) if v and v[0] != '?')
    level = p.get('level', 'full')
    return f"""<form method="post" action="{e(action)}" id="pf">
<input type="hidden" name="csrf" value="{e(csrf)}">{extra}
<div class="row">
 <div><label>Host</label><select name="host">{opt([(h, h) for h in CFG['hosts']], p.get('host'))}</select></div>
 <div><label>Level</label><select name="level" id="level">{opt([('full', 'Full'), ('zfsdiff', 'Differential (zfs diff)'), ('snar', 'Differential (.snar)'), ('oneshot', 'One-shot (a directory or snapshot)')], level)}</select></div>
 <div><label>Drive</label><select name="drive">{opt([(d, f'Drive {d}' + ('' if dev else ' (no device set)')) for d, dev in CFG['drives'].items()], p.get('drive', CFG['default_drive']))}</select></div>
</div>
<div class="row" id="onebox">
 <div style="grid-column:span 2"><label>Source: a directory, or DATASET@SNAP</label>
  <input type="text" name="source" value="{e(p.get('source'))}" placeholder="e.g. /srv/scans, or tank/vm@before-upgrade"></div>
 <div><label>Method</label><select name="method">{opt([('tar', 'tar (files)'), ('zfs', 'zfs send (snapshots only)')], p.get('method', 'tar'))}</select></div>
</div>
<div class="row" id="normalbox">
 <div><label>Source snapshot</label>
  <select id="snapsel" style="display:none"></select>
  <input type="text" name="snapshot" id="snapshot" value="{e(p.get('snapshot'))}" placeholder="blank = newest, or e.g. 20261201030001"></div>
 <div id="basebox"><label id="baselabel">Base</label>
  <select id="basesel" style="display:none"></select>
  <input type="text" name="base" id="base" value="{e(p.get('base'))}"></div>
 <div><label>Dataset list <a class="small" href="/lists">edit</a></label><select name="fslist">{opt([(f, f) for f in fslists()], p.get('fslist', CFG['default_fslist']))}</select></div>
</div>
<div id="snapnote" class="small mute" style="margin-top:6px;margin-bottom:12px"></div>
<label>Tapes, in order <span class="mute">(blank = tape in the drive, then mtx next; click a tape below to add it)</span></label>
<input type="text" name="tapes" id="tapes" value="{e(p.get('tapes'))}" placeholder="e.g. ABC001L8,ABC002L8">
<div id="drivenote" class="small" style="margin-top:6px;color:var(--accent,#2563eb)"></div>
<div class="chips" style="margin-top:8px">{chips or '<span class="mute small">Library not readable right now.</span>'}</div>
<label style="color:var(--fg)"><input type="checkbox" name="eod" value="1"{" checked" if p.get('eod') else ""}>
 Append: on each tape, move to the end of its data before writing (nothing is overwritten; not for blank tapes)</label>
<label id="skipbox" style="color:var(--fg)"><input type="checkbox" name="skip_zfs" value="1"{" checked" if p.get('skip_zfs') else ""}>
 Skip 'zfs' datasets (.snar only works for 'tar' datasets)</label>
<p style="margin-top:18px"><button class="primary">{e(submit)}</button></p>
</form>
<script nonce="__NONCE__">
const lv=document.getElementById('level'),bb=document.getElementById('basebox'),
bl=document.getElementById('baselabel'),b=document.getElementById('base'),
sk=document.getElementById('skipbox'),tp=document.getElementById('tapes'),
ob=document.getElementById('onebox'),nb=document.getElementById('normalbox');
function upd(){{const v=lv.value;bb.style.display=v=='full'?'none':'';sk.style.display=v=='snar'?'':'none';
ob.style.display=v=='oneshot'?'':'none';nb.style.display=v=='oneshot'?'none':'';
bl.innerHTML=v=='zfsdiff'?'Base snapshot':'Base backup <span class="mute">(blank = latest full or differential)</span>';
b.placeholder=v=='zfsdiff'?'snapshot name':'snapshot name of an earlier backup';marks();}}
function list(){{return tp.value.split(/[\\s,]+/).filter(x=>x)}}
function marks(){{const l=list();document.querySelectorAll('.chip[data-tape]').forEach(c=>
c.classList.toggle('picked',l.includes(c.dataset.tape)))}}
document.querySelectorAll('.chip[data-tape]').forEach(c=>c.onclick=()=>{{let l=list();
const t=c.dataset.tape;l=l.includes(t)?l.filter(x=>x!=t):l.concat([t]);tp.value=l.join(',');marks()}});
lv.onchange=upd;tp.oninput=marks;upd();
const dv=document.querySelector('#pf select[name=drive]'),dn=document.getElementById('drivenote');
function inDrive(){{if(SCHED)return;const first=list()[0];dn.textContent='';if(!first)return;
const c=document.querySelector('.chip[data-tape="'+CSS.escape(first)+'"][data-drive]');if(!c)return;
if(dv.value!=c.dataset.drive&&[...dv.options].some(x=>x.value==c.dataset.drive)){{dv.value=c.dataset.drive;
dn.textContent=first+' is in drive '+c.dataset.drive+': drive '+c.dataset.drive+' chosen, so it is used where it is.'}}}}
tp.addEventListener('input',inDrive);document.querySelectorAll('.chip[data-tape]').forEach(c=>c.addEventListener('click',inDrive));
const SCHED={'true' if schedule else 'false'},hs=document.querySelector('#pf select[name=host]'),
fl=document.querySelector('#pf select[name=fslist]'),ss=document.getElementById('snapsel'),
sn=document.getElementById('snapshot'),bs=document.getElementById('basesel'),note=document.getElementById('snapnote');
let snaps=null,baseTouched=!!b.value,srcTouched=!!sn.value||SCHED;
function o(v,t){{const x=document.createElement('option');x.value=v;x.textContent=t;return x}}
function lab(s){{let t=s.name;if(s.backups.length)t+='  —  '+s.backups.join(', ');
if(snaps.total>1&&s.have<snaps.total)t+='  ('+s.have+'/'+snaps.total+' datasets)';return t}}
function fillBase(){{if(!snaps||lv.value=='full'||lv.value=='oneshot')return;
const list=snaps.snapshots,src=sn.value?list.find(s=>s.name==sn.value):list[0];
const older=src?list.slice(list.indexOf(src)+1):list;
const snar=lv.value=='snar',ok=s=>snar?s.snar_base:s.backups.length>0;
bs.innerHTML='';if(snar)bs.appendChild(o('','latest full or differential (at run time)'));
older.forEach(s=>bs.appendChild(o(s.name,lab(s))));
if(b.value&&!older.some(s=>s.name==b.value))bs.appendChild(o(b.value,b.value+'  (not found, or not older than the source)'));
if(!baseTouched){{const d=older.find(ok);b.value=d?d.name:(snar?'':(older[0]?older[0].name:''))}}
bs.value=b.value;bs.style.display='';b.style.display='none'}}
function fillSrc(){{const list=snaps.snapshots;ss.innerHTML='';
ss.appendChild(o('','newest when the job runs'+(list[0]?' (now '+list[0].name+')':'')));
list.forEach(s=>ss.appendChild(o(s.name,lab(s))));
if(sn.value&&!list.some(s=>s.name==sn.value))ss.appendChild(o(sn.value,sn.value+'  (not found)'));
if(!srcTouched)sn.value=list[0]?list[0].name:'';
ss.value=sn.value;ss.style.display='';sn.style.display='none'}}
function plain(msg){{snaps=null;ss.style.display=bs.style.display='none';sn.style.display=b.style.display='';note.textContent=msg||''}}
async function loadSnaps(){{if(lv.value=='oneshot')return;note.textContent='Reading snapshots…';
try{{const r=await fetch('/api/snapshots?'+new URLSearchParams({{host:hs.value,fslist:fl.value}}));
const j=await r.json();if(j.error){{plain(j.error+' — type the names instead.');return}}
snaps=j;if(!j.snapshots.length){{plain(j.warning||'No snapshots found — type the names instead.');return}}
note.textContent=(j.warning?'Note: '+j.warning+'. ':'')+'Labels show the backups already made of each snapshot (from the index files).';
fillSrc();fillBase()}}catch(err){{plain('Could not read snapshots — type the names instead.')}}}}
ss.onchange=()=>{{sn.value=ss.value;srcTouched=true;fillBase()}};
bs.onchange=()=>{{b.value=bs.value;baseTouched=true}};
hs.addEventListener('change',()=>{{if(!SCHED){{srcTouched=false;sn.value=''}}baseTouched=false;b.value='';loadSnaps()}});
fl.addEventListener('change',loadSnaps);
lv.addEventListener('change',()=>{{if(snaps)fillBase();else if(lv.value!='oneshot')loadSnaps()}});
loadSnaps();inDrive();
</script>"""


# --- HTTP handler -----------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    server_version = 'bkpweb'
    jobs = None
    schedules = None
    csrf_key = secrets.token_bytes(32)

    # -- plumbing
    def log_message(self, fmt, *args):
        sys.stderr.write(f'{self.address_string()} {fmt % args}\n')

    def authorized(self):
        h = self.headers.get('Authorization', '')
        if h.startswith('Basic '):
            try:
                user, _, pw = base64.b64decode(h[6:]).decode().partition(':')
            except (ValueError, UnicodeDecodeError):
                return False
            if hmac.compare_digest(user, CFG['web_user']) and \
                    check_password(pw, CFG['web_password_hash']):
                return True
            time.sleep(1)
        return False

    def load(self):
        """Re-read settings from the database for this request."""
        try:
            reload_config()
            return True
        except bkpdb.DBError as err:
            self.send(500, f'Database error: {err}', 'text/plain; charset=utf-8')
            return False

    def state_sig(self):
        """Changes when a job starts/ends/waits or a tape request changes."""
        parts = sorted(f"{j['id']}:{j['status']}:{j.get('summary') == WAITING}"
                       for j in self.jobs.active.values())
        try:
            with closing(db()) as conn:
                reqs = bkpdb.requests(conn)
        except bkpdb.DBError:
            reqs = {}
        parts += [f"r{d}:{r['answer']}:{r['message']}" for d, r in sorted(reqs.items())]
        return hashlib.sha1('|'.join(parts).encode()).hexdigest()[:16]

    def tape_requests(self, drives=None):
        """Panels for backups waiting for a tape."""
        with closing(db()) as conn:
            reqs = bkpdb.requests(conn)
        if not reqs:
            return ''
        lib = library()
        out = ''
        for d, r in sorted(reqs.items()):
            if drives is not None and d not in drives:
                continue
            choices = [(n, tag, io) for n, (tag, io) in sorted(lib['slots'].items())
                       if tag and tag != '?' and tag not in r['used']]
            names = tape_names()
            with closing(db()) as conn:
                info = bkpdb.tapes(conn)
            opts = ''.join(f'<option value="{e(tag)}">{e(tape_label(tag, names))} · slot {n}'
                           f'{" (I/O)" if io else ""}'
                           f'{" · protected" if bkpdb.protection(info.get(tag)) else ""}'
                           f'</option>' for n, tag, io in choices)
            waited = int(time.time() - r['since']) // 60
            used = ', '.join(r['used']) or '—'
            problem = f'<div class="err">{e(r["message"])}</div>' if r['message'] else ''
            if r['answer'] and r['answer'] != 'abort':
                pick = f'<p><b>Loading {e(r["answer"])}…</b></p>'
            elif choices:
                pick = (f'<form method="post" action="/tape-request/{d}" class="row" '
                        f'style="align-items:end">{self.hidden()}'
                        f'<input type="hidden" name="back" value="{e(self.path)}">'
                        f'<div><label>Tape to load</label><select name="tape">{opts}</select></div>'
                        f'<div><button class="primary">Load and continue</button></div></form>')
            else:
                pick = ('<p><b>No unused tapes in the library.</b> Put one in the I/O slot, '
                        'then click Refresh library.</p>')
            out += f"""<div class="card" style="border:2px solid var(--warn)">
<h2>Drive {d} needs a tape</h2>
<p><b>{e(r['host'])}:{e(r['snapshot'])}</b> ({e(r['level'])}): {e(r['reason'])}.
Waiting {waited} min; the backup carries on as soon as a tape is loaded.</p>{problem}{pick}
<p class="small mute">Not offered, because they already hold part of this backup: {e(used)}.
The chosen tape is written from its beginning (or after its data, if the backup
appends), so pick a scratch tape. A tape put in the I/O slot shows up after Refresh library.</p>
<div style="display:flex;gap:8px">
<form method="post" action="/library/refresh" class="inline">{self.hidden()}
<input type="hidden" name="back" value="{e(self.path)}"><button>Refresh library</button></form>
<form method="post" action="/tape-request/{d}" class="inline">{self.hidden()}
<input type="hidden" name="back" value="{e(self.path)}"><input type="hidden" name="tape" value="abort">
<button class="danger">Give up (fail the backup)</button></form></div></div>"""
        return out

    def back(self, f, default='/'):
        to = f.get('back', '')
        return to if to.startswith('/') and not to.startswith('//') else default

    def csrf(self):
        return hmac.new(self.csrf_key, CFG['web_user'].encode(), 'sha256').hexdigest()

    def send(self, code, body, ctype='text/html; charset=utf-8', headers=()):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('X-Frame-Options', 'DENY')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Referrer-Policy', 'same-origin')
        self.send_header('Cache-Control', 'no-store')
        if ctype.startswith('text/html'):
            self.send_header('Content-Security-Policy',
                             f"default-src 'self'; script-src 'nonce-{self.nonce}'; "
                             f"style-src 'unsafe-inline'")
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(data)

    def html(self, title, body, active='', code=200):
        # Overview and job pages reload themselves when a job starts, ends,
        # or starts waiting for a tape.
        sig = self.state_sig() if active in ('home', 'jobs') and code == 200 else ''
        self.send(code, page(title, body, self.nonce, active, sig)
                  .replace('__NONCE__', self.nonce))

    def redirect(self, to):
        self.send(303, '', headers=[('Location', to)])

    def not_found(self):
        self.html('Not found', '<h1>Not found</h1>', code=404)

    def form(self):
        length = int(self.headers.get('Content-Length') or 0)
        if length > 4_000_000:
            return {}
        data = urllib.parse.parse_qs(self.rfile.read(length).decode(),
                                     keep_blank_values=True)
        self.form_lists = data
        return {k: v[-1] for k, v in data.items()}

    # -- dispatch
    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        self.nonce = secrets.token_urlsafe(12)
        if not self.load():
            return
        if not self.authorized():
            return self.send(401, 'Login required', 'text/plain',
                             [('WWW-Authenticate', 'Basic realm="tape backup"')])
        url = urllib.parse.urlsplit(self.path)
        q = dict(urllib.parse.parse_qsl(url.query))
        parts = [urllib.parse.unquote(x) for x in url.path.strip('/').split('/') if x]
        try:
            if not parts:
                return self.overview(q)
            if parts == ['new']:
                return self.new_job(q)
            if parts == ['api', 'snapshots']:
                try:
                    host = q.get('host', '')
                    if host not in CFG['hosts']:
                        raise InvalidParams('choose a host')
                    data = snapshot_choices(host, q.get('fslist', ''))
                except InvalidParams as err:
                    data = {'error': str(err)}
                return self.send(200, json.dumps(data), 'application/json')
            if parts == ['api', 'state']:
                rates = {str(d): dict(zip(('short', 'long'), rate_texts(r)))
                         for d, r in RATES.rates().items()}
                return self.send(200, json.dumps({'sig': self.state_sig(),
                                                  'rates': rates}),
                                 'application/json')
            if parts == ['jobs']:
                return self.html('Jobs', '<h1>Jobs</h1>' + self.tape_requests()
                                 + '<div class="card">'
                                 + jobs_table(self.jobs.recent()) + '</div>', 'jobs')
            if parts[0] == 'jobs' and len(parts) >= 2:
                job = self.jobs.get(parts[1])
                if not job:
                    return self.not_found()
                if len(parts) == 2:
                    return self.job_page(job)
                if parts[2:] == ['log']:
                    return self.job_log(job, q)
                if parts[2:] == ['log.txt']:
                    return self.job_log_file(job)
            if parts == ['schedules']:
                return self.schedules_page()
            if parts[0] == 'schedules' and len(parts) == 3 and parts[2] == 'edit':
                s = self.schedules.get(parts[1])
                return self.schedule_edit(s) if s else self.not_found()
            if parts == ['settings']:
                return self.settings_page()
            if parts == ['settings', 'export.json']:
                with closing(db()) as conn:
                    data = json.dumps(bkpdb.export(conn), indent=2)
                return self.send(200, data, 'application/json', [
                    ('Content-Disposition',
                     f'attachment; filename="bkp-config-{datetime.now():%Y%m%d}.json"')])
            if parts == ['lists']:
                return self.lists_page()
            if parts == ['lists', 'new']:
                return self.list_edit(None)
            if parts[0] == 'lists' and len(parts) == 2:
                return self.list_edit(parts[1])
            if parts == ['tapes']:
                return self.tapes_page(q)
            if parts[0] == 'tapes' and len(parts) == 2 and TAPE_RE.fullmatch(parts[1]):
                return self.tape_page(parts[1])
            if parts == ['index']:
                return self.index_list()
            if parts == ['offsite']:
                return self.offsite_page()
            if parts == ['api', 'offsite-status']:
                return self.offsite_status()
            if parts == ['restore']:
                return self.restore_page(q)
            if parts[:2] == ['restore', 'cat'] and len(parts) == 3 and parts[2].isdigit():
                return self.catalog_page(int(parts[2]), q)
            if parts[0] == 'index' and len(parts) == 2:
                return self.index_file(parts[1])
            return self.not_found()
        except BrokenPipeError:
            pass

    def do_POST(self):
        self.nonce = secrets.token_urlsafe(12)
        if not self.load():
            return
        if not self.authorized():
            return self.send(401, 'Login required', 'text/plain',
                             [('WWW-Authenticate', 'Basic realm="tape backup"')])
        f = self.form()
        origin = self.headers.get('Origin')
        if not hmac.compare_digest(f.get('csrf', ''), self.csrf()) or (
                origin and urllib.parse.urlsplit(origin).netloc
                != self.headers.get('Host')):
            return self.send(403, 'Bad form token; reload the page.', 'text/plain')
        parts = [urllib.parse.unquote(x) for x in self.path.strip('/').split('/') if x]
        if parts == ['jobs']:
            try:
                params = clean_params(f)
            except InvalidParams as err:
                return self.new_job({}, f, str(err))
            job = self.jobs.add(params, 'manual')
            self.jobs.dispatch()
            return self.redirect(f'/jobs/{job["id"]}')
        if len(parts) == 3 and parts[0] == 'jobs' and parts[2] == 'cancel':
            self.jobs.cancel(parts[1])
            return self.redirect(f'/jobs/{parts[1]}')
        if parts and parts[0] in ('settings', 'lists'):
            return self.post_config(parts, f)
        if len(parts) >= 2 and parts[0] == 'tapes' and TAPE_RE.fullmatch(parts[1]):
            return self.post_tape(parts[1], parts[2:], f)
        if parts[:2] == ['restore', 'cat'] and len(parts) == 3 and parts[2].isdigit():
            return self.post_restore(int(parts[2]), f)
        if parts == ['offsite']:
            try:
                params = clean_offsite(f)
            except InvalidParams as err:
                return self.offsite_page(str(err))
            job = self.jobs.add(params, 'manual')
            self.jobs.dispatch()
            return self.redirect(f'/jobs/{job["id"]}')
        if parts == ['catalog']:
            try:
                params = clean_catalog(f)
            except InvalidParams as err:
                return self.html('Catalog a backup', f'<h1>Catalog a backup</h1>'
                                 f'<div class="err">{e(err)}</div>'
                                 f'<p><a href="javascript:history.back()">Back</a></p>',
                                 code=400)
            job = self.jobs.add(params, 'manual')
            self.jobs.dispatch()
            return self.redirect(f'/jobs/{job["id"]}')
        if parts == ['position']:
            try:
                params = clean_position(f)
            except InvalidParams as err:
                return self.html('Position a tape', f'<h1>Position a tape</h1>'
                                 f'<div class="err">{e(err)}</div>'
                                 f'<p><a href="javascript:history.back()">Back</a></p>',
                                 code=400)
            job = self.jobs.add(params, 'manual')
            self.jobs.dispatch()
            return self.redirect(f'/jobs/{job["id"]}')
        if parts == ['library', 'refresh']:
            library(refresh=True)
            return self.redirect(self.back(f))
        if len(parts) == 2 and parts[0] == 'tape-request' and parts[1].isdigit():
            try:
                with closing(db()) as conn:
                    bkpdb.answer_request(conn, int(parts[1]), f.get('tape', ''))
            except bkpdb.DBError as err:
                return self.html('Tape request', f'<h1>Tape request</h1>'
                                 f'<div class="err">{e(err)}</div>'
                                 f'<p><a href="{e(self.back(f))}">Back</a></p>', code=400)
            return self.redirect(self.back(f))
        if parts == ['schedules'] or (len(parts) == 2 and parts[0] == 'schedules'):
            sid = parts[1] if len(parts) == 2 else None
            try:
                params = clean_offsite(f) if f.get('kind') == 'offsite' else clean_params(f)
                name = f.get('name', '').strip() or 'unnamed'
                self.schedules.upsert(sid, name[:80], f.get('cron', '').strip(),
                                      params, bool(f.get('enabled')))
            except (InvalidParams, ValueError) as err:
                s = {'id': sid, 'name': f.get('name', ''), 'cron': f.get('cron', ''),
                     'enabled': bool(f.get('enabled')), 'params': f}
                return self.schedule_edit(s, str(err))
            return self.redirect('/schedules')
        if len(parts) == 3 and parts[0] == 'schedules':
            sid, action = parts[1], parts[2]
            s = self.schedules.get(sid)
            if not s:
                return self.not_found()
            if action == 'delete':
                self.schedules.delete(sid)
            elif action == 'toggle':
                self.schedules.toggle(sid)
            elif action == 'run':
                job = self.schedules.fire(s, 'run now')
                self.jobs.dispatch()
                return self.redirect(f'/jobs/{job["id"]}')
            return self.redirect('/schedules')
        return self.not_found()

    # -- pages
    def overview(self, q):
        lib = library()
        names = tape_names()
        drives = ''
        for d in CFG['drives']:
            held = lib['drives'].get(d)
            job = self.jobs.running_on(d)
            queued = len(self.jobs.queued_on(d))
            holder = None if job else drive_lock_holder(d)
            state = (f'<a href="/jobs/{e(job["id"])}">running</a> · {e(job.get("dataset"))}'
                     if job else f'<span class="st failed">busy</span> '
                     f'<span class="small mute">{e(holder)}</span>' if holder
                     else '<span class="mute">idle</span>')
            if job or holder:
                state += f'<div class="rate mute" data-drive="{d}" style="text-align:right"></div>'
            tape = (f'<b class="mono">{e(held[0])}</b>'
                    + (f' {e(names[held[0]])}' if names.get(held[0]) else '')
                    + f' <span class="mute small">from slot {e(held[1])}</span>'
                    if held else '<span class="mute">empty</span>')
            drives += (f'<div class="drive"><div><b>Drive {d}</b> · {tape}</div>'
                       f'<div class="small">{state}'
                       f'{f" · {queued} queued" if queued else ""}</div></div>')
        slots = ''.join(
            f'<span class="chip{" io" if io else ""}{"" if tag else " empty"}" '
            f'title="slot {n}{" (I/O)" if io else ""}">{n}: {e(tag or "—")}'
            f'{" <span class=mute>" + e(names[tag]) + "</span>" if tag and names.get(tag) else ""}</span>'
            for n, (tag, io) in sorted(lib['slots'].items()))
        err = f'<div class="err">mtx: {e(lib["error"])}</div>' if lib['error'] else ''
        upcoming = []
        now = datetime.now()
        for s in self.schedules.items:
            if s['enabled']:
                try:
                    upcoming.append((Cron(s['cron']).next_after(now), s))
                except ValueError:
                    pass
        upcoming.sort(key=lambda x: x[0] or datetime.max)
        up = ''.join(f'<tr><td>{e(t.strftime("%a %Y-%m-%d %H:%M") if t else "never")}</td>'
                     f'<td>{e(s["name"])}</td><td class="small">{e(describe(s["params"]))}</td></tr>'
                     for t, s in upcoming[:6]) or \
            '<tr><td class="mute">No schedules enabled.</td></tr>'
        active = [j for j in self.jobs.recent() if j['status'] in ACTIVE]
        tags = sorted({t for t, _ in lib['slots'].values() if t and t != '?'}
                      | {v[0] for v in lib['drives'].values() if v and v[0] != '?'})
        tape_opts = ''.join(f'<option value="{e(t)}">{e(tape_label(t, names))}</option>'
                            for t in tags)
        drive_opts = ''.join(
            f'<option value="{d}"{" selected" if d == CFG["default_drive"] else ""}>Drive {d}</option>'
            for d, dev in CFG['drives'].items() if dev)
        body = f"""<h1>Overview</h1>{err}{self.tape_requests()}
<div class="grid"><div class="card"><h2>Drives <span class="mute small">read at {e(lib['at'])}</span></h2>{drives}</div>
<div class="card"><h2>Next scheduled</h2><table>{up}</table></div></div>
<div class="card"><h2>Running and queued</h2>{jobs_table(active, 'Nothing running.')}</div>
<div class="card"><h2>Recent jobs</h2>{jobs_table([j for j in self.jobs.recent(8) if j['status'] not in ACTIVE], 'No finished jobs yet.')}</div>
<div class="card"><h2>Library slots <span class="mute small">read at {e(lib['at'])}</span></h2>
<div class="chips">{slots or '<span class="mute">—</span>'}</div>
<form method="post" action="/library/refresh" style="margin-top:12px">
<input type="hidden" name="csrf" value="{e(self.csrf())}"><button>Refresh</button></form></div>
<div class="card"><h2>Position a tape</h2>
<form method="post" action="/position" class="row" style="align-items:end">
<input type="hidden" name="csrf" value="{e(self.csrf())}">
<div><label>Tape</label><select name="tape">{tape_opts}</select></div>
<div><label>Drive</label><select name="drive">{drive_opts}</select></div>
<div><label>Where <span class="mute">(file number, or eod)</span></label>
<input type="text" name="where" value="eod"></div>
<div><button class="primary">Position</button></div></form>
<p class="small mute">Loads the tape (any other tape in that drive goes back to its slot)
and moves to the start of that file, or to the end of data. To restore a particular
backup, use the Position buttons in its <a href="/index">index file</a>.</p></div>"""
        self.html('Overview', body, 'home')

    def new_job(self, q, form=None, error=None):
        p = form
        if p is None and q.get('from'):
            job = self.jobs.get(q['from'])
            p = job['params'] if job else None
        err = f'<div class="err">{e(error)}</div>' if error else ''
        self.html('New backup', f'<h1>New backup</h1>{err}<div class="card">'
                  + params_form(p, self.csrf(), '/jobs') + '</div>', 'new',
                  code=400 if error else 200)

    def job_page(self, job):
        p = job['params']
        cancel = (f'<form method="post" action="/jobs/{e(job["id"])}/cancel" class="inline">'
                  f'<input type="hidden" name="csrf" value="{e(self.csrf())}">'
                  f'<button class="danger">Cancel</button></form>'
                  if job['status'] in ACTIVE else '')
        idx = (f'<a href="/index/{e(os.path.basename(job["index_file"]))}">'
               f'{e(os.path.basename(job["index_file"]))}</a>' if job.get('index_file') else '')
        waiting = (self.tape_requests([job['drive']])
                   if job['status'] == 'running' else '')
        body = f"""<h1>Job <span class="mono">{e(job['id'])}</span> {status_badge(job)}</h1>{waiting}
<div class="card"><div class="kv">
<div>What</div><div>{e(describe(p))}</div>
<div>Source</div><div>{e(job['source'])}</div>
<div>Command</div><div class="mono">{e(shlex.join(job['argv'][1:]))}</div>
<div>Queued</div><div>{e(fmt_time(job['created']))}</div>
<div>Started</div><div>{e(fmt_time(job['started']))} <span class="mute">{dur_html(job)}</span></div>
<div>Now</div><div id="now">{e(job.get('dataset'))} {('· tape ' + e(job['tape'])) if job.get('tape') else ''}</div>
<div>Transfer</div><div class="rate" data-drive="{job['drive']}" data-long="1">{'—' if job['status'] != 'running' else ''}</div>
<div>Files listed</div><div id="lines">{e(job['lines'])}</div>
<div>Result</div><div id="summary">{e(job.get('summary'))}</div>
<div>Index</div><div>{idx}</div>
</div><p style="margin-top:14px">{cancel}
{'' if p.get('kind') else f'<a class="btn" href="/new?from={e(job["id"])}">Run again…</a>'}
{f'<a class="btn" href="/restore/cat/{p["catalog"]}">Back to the files</a>' if p.get('kind') == 'restore' else ''}
<a class="btn" href="/jobs/{e(job['id'])}/log.txt">Full log</a></p></div>
<div class="card"><h2>Key events</h2><pre id="events">{e(fmt_events(job)) or '—'}</pre></div>
<div class="card"><h2>Log <span class="mute small">(end)</span></h2><pre id="log"></pre></div>
<script nonce="__NONCE__">
let off=-65536,active={json.dumps(job['status'] in ACTIVE)};const lg=document.getElementById('log');
async function poll(){{const r=await fetch('/jobs/{e(job['id'])}/log?offset='+off);if(!r.ok)return;
const j=await r.json();const atEnd=lg.scrollTop+lg.clientHeight>=lg.scrollHeight-30;
lg.textContent=(lg.textContent+j.data).slice(-200000);off=j.offset;
if(atEnd)lg.scrollTop=lg.scrollHeight;
document.getElementById('events').textContent=j.events||'—';
document.getElementById('lines').textContent=j.lines;
document.getElementById('summary').textContent=j.summary;
document.getElementById('now').textContent=j.now;
if(j.status!='queued'&&j.status!='running')return;
setTimeout(poll,2000)}}
poll();
</script>"""
        self.html(f'Job {job["id"]}', body, 'jobs')

    def job_log(self, job, q):
        path = self.jobs.log_path(job)
        try:
            size = os.path.getsize(path)
        except OSError:
            size = 0
        try:
            off = int(q.get('offset', 0))
        except ValueError:
            off = 0
        if off < 0:
            off = max(0, size + off)
        off = min(off, size)
        data = b''
        if size > off:
            with open(path, 'rb') as f:
                f.seek(off)
                data = f.read(min(size - off, 512 * 1024))
        now = (job.get('dataset') or '') + (f' · tape {job["tape"]}' if job.get('tape') else '')
        self.send(200, json.dumps({
            'data': data.decode('utf-8', 'replace'), 'offset': off + len(data),
            'status': job['status'], 'events': fmt_events(job),
            'lines': job['lines'], 'summary': job.get('summary', ''), 'now': now}),
            'application/json')

    def job_log_file(self, job):
        path = self.jobs.log_path(job)
        try:
            size = os.path.getsize(path)
        except OSError:
            return self.send(200, '', 'text/plain; charset=utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; charset=utf-8')
        self.send_header('Content-Length', str(size))
        self.send_header('Content-Disposition',
                         f'inline; filename="bkp-{job["id"]}.log"')
        self.end_headers()
        with open(path, 'rb') as f:
            while chunk := f.read(1 << 20):
                self.wfile.write(chunk)

    def schedules_page(self):
        now = datetime.now()
        rows = ''
        for s in self.schedules.items:
            try:
                nxt = Cron(s['cron']).next_after(now) if s['enabled'] else None
                nxt = nxt.strftime('%a %Y-%m-%d %H:%M') if nxt else '—'
            except ValueError as err:
                nxt = f'invalid: {err}'
            last = (f'<a href="/jobs/{e(s["last_job"])}" class="mono small">{e(s["last_job"])}</a>'
                    if s.get('last_job') else '<span class="mute">—</span>')
            btn = lambda action, label, cls='': (
                f'<form method="post" action="/schedules/{e(s["id"])}/{action}" class="inline">'
                f'<input type="hidden" name="csrf" value="{e(self.csrf())}">'
                f'<button class="{cls}">{label}</button></form>')
            on_off = ('<span class="st ok">on</span>' if s['enabled']
                      else '<span class="st">off</span>')
            rows += (f'<tr><td><b>{e(s["name"])}</b><div class="small mute">'
                     f'{e(describe(s["params"]))}</div></td>'
                     f'<td class="mono">{e(s["cron"])}</td>'
                     f'<td>{on_off}</td>'
                     f'<td class="small">{e(nxt)}</td><td>{last}</td>'
                     f'<td style="white-space:nowrap"><a class="btn" href="/schedules/{e(s["id"])}/edit">Edit</a> '
                     f'{btn("toggle", "Disable" if s["enabled"] else "Enable")} '
                     f'{btn("run", "Run now")} {btn("delete", "Delete", "danger")}</td></tr>')
        table = (f'<table><tr><th>Name</th><th>When</th><th></th><th>Next run</th>'
                 f'<th>Last job</th><th></th></tr>{rows}</table>' if rows
                 else '<p class="mute">No schedules yet.</p>')
        body = (f'<h1>Schedules</h1><div class="card">{table}</div>'
                f'<div class="card"><h2>New backup schedule</h2>'
                f'{self.schedule_fields(None)}</div>'
                f'<div class="card"><h2>New offsite schedule</h2>'
                f'<p class="small mute">Daily snapshots, the offsite copy and the clean-up of old '
                f'snapshots (<a href="/offsite">Offsite</a>).</p>'
                f'{self.offsite_schedule_fields(None)}</div>')
        self.html('Schedules', body, 'sched')

    def schedule_fields(self, s, error=None):
        s = s or {'id': None, 'name': '', 'cron': '', 'enabled': True, 'params': {}}
        if s['params'].get('kind') == 'offsite':
            return self.offsite_schedule_fields(s, error)
        extra = f"""<div class="row"><div><label>Name</label>
<input type="text" name="name" value="{e(s['name'])}" placeholder="e.g. Weekly full dwarf"></div>
<div><label>When (cron: minute hour day month weekday, server time)</label>
<input type="text" name="cron" value="{e(s['cron'])}" placeholder="e.g. 30 3 * * 0  = Sundays 03:30"></div></div>
<label style="color:var(--fg)"><input type="checkbox" name="enabled" value="1"{' checked' if s['enabled'] else ''}> Enabled</label>
<p class="small mute">Examples: <code>30 3 * * 0</code> Sundays 03:30 · <code>0 2 * * 1-6</code> Mon–Sat 02:00 ·
<code>0 4 1 * *</code> 1st of the month 04:00. A job whose drive is busy waits in that drive's queue.</p>"""
        err = f'<div class="err">{e(error)}</div>' if error else ''
        action = f'/schedules/{s["id"]}' if s.get('id') else '/schedules'
        return err + params_form(s['params'], self.csrf(), action, extra,
                                 'Save schedule', schedule=True)

    def offsite_steps(self, p):
        steps = p.get('steps', ['snapshot', 'send', 'prune'])
        box = lambda k, label: (f'<label style="color:var(--fg)"><input type="checkbox" name="{k}" '
                                f'value="1"{" checked" if k in steps else ""}> {label}</label>')
        return (box('snapshot', 'take today\'s snapshots')
                + box('send', 'open the offsite disk and send the offsite datasets (then the '
                              'extra command and the clean-up of the offsite pool)')
                + box('prune', 'delete old snapshots (local, and on the offsite pool)')
                + f'<label style="color:var(--fg)"><input type="checkbox" name="dry_run" value="1"'
                  f'{" checked" if p.get("dry_run") else ""}> dry run: only list the snapshots '
                  f'it would delete</label>')

    def offsite_schedule_fields(self, s, error=None):
        s = s or {'id': None, 'name': 'Daily offsite', 'cron': '0 1 * * *', 'enabled': True,
                  'params': {'kind': 'offsite'}}
        err = f'<div class="err">{e(error)}</div>' if error else ''
        action = f'/schedules/{s["id"]}' if s.get('id') else '/schedules'
        return f"""{err}<form method="post" action="{action}">
<input type="hidden" name="csrf" value="{e(self.csrf())}"><input type="hidden" name="kind" value="offsite">
<div class="row"><div><label>Name</label><input type="text" name="name" value="{e(s['name'])}"></div>
<div><label>When (cron: minute hour day month weekday, server time)</label>
<input type="text" name="cron" value="{e(s['cron'])}" placeholder="e.g. 0 1 * * *  = daily 01:00"></div></div>
{self.offsite_steps(s['params'])}
<label style="color:var(--fg)"><input type="checkbox" name="enabled" value="1"{' checked' if s['enabled'] else ''}> Enabled</label>
<p style="margin-top:12px"><button>Save schedule</button></p></form>"""

    def offsite_page(self, error=None):
        names = {'offsite': CFG['offsite_fslist'], 'snapshots': CFG['snapshot_fslist']}
        try:
            with closing(db()) as conn:
                conn.execute("""CREATE TABLE IF NOT EXISTS offsite_state (
                    host TEXT NOT NULL, dataset TEXT NOT NULL, snapshot TEXT NOT NULL,
                    target TEXT NOT NULL, sent REAL NOT NULL, bytes INTEGER,
                    PRIMARY KEY (host, dataset))""")
                sent = {(r['host'], r['dataset']): r
                        for r in conn.execute('SELECT * FROM offsite_state')}
                lists = {k: (bkpdb.fslist(conn, n) if bkpdb.fslist_exists(conn, n) else None)
                         for k, n in names.items()}
        except sqlite3.Error as err:
            return self.html('Offsite', f'<h1>Offsite</h1><div class="err">{e(err)}</div>', 'offsite')
        rows = ''
        for kind, label in (('offsite', 'offsite'), ('snapshots', 'snapshots only')):
            for host, ds, _ in lists[kind] or []:
                st = sent.get((host, ds)) if kind == 'offsite' else None
                last = (f'@{e(st["snapshot"])} <span class="mute small">{e(fmt_time(st["sent"]))}'
                        f'{" · " + e(fmt_bytes(st["bytes"])) if st["bytes"] else ""}</span>'
                        if st else ('<span class="mute">not yet</span>' if kind == 'offsite' else ''))
                rows += (f'<tr><td class="mono small">{e(host)}:{e(ds)}</td>'
                         f'<td class="small">{label}</td>'
                         f'<td class="mono small" data-newest="{e(host)}:{e(ds)}"><span class="mute">…</span></td>'
                         f'<td class="small">{last}</td>'
                         f'<td class="mono small mute">{e(st["target"]) if st else ""}</td></tr>')
        missing = ''.join(
            f'<div class="err">Dataset list <b>{e(n)}</b> does not exist: make it on the '
            f'<a href="/lists">Lists</a> page, or run <code>offsite.py import</code> once to make '
            f'it from the old bkpfs.txt / snpfs.txt.</div>'
            for k, n in names.items() if lists[k] is None)
        holder = drive_lock_holder('offsite')
        busy = (f'<div class="card"><b>Running:</b> <span class="small">{e(holder)}</span></div>'
                if holder else '')
        jobs = [j for j in self.jobs.recent(400) if j['params'].get('kind') == 'offsite'][:8]
        jrows = ''.join(f'<tr><td><a href="/jobs/{e(j["id"])}" class="mono small">{e(j["id"])}</a></td>'
                        f'<td>{status_badge(j)}</td><td class="small">{e(describe(j["params"]))}</td>'
                        f'<td class="small">{e(j.get("summary"))}</td></tr>' for j in jobs)
        err = f'<div class="err">{e(error)}</div>' if error else ''
        body = f"""<h1>Offsite and snapshots</h1>{err}{missing}{busy}
<div class="card"><h2>Datasets</h2>
<table><tr><th>Dataset</th><th>Kind</th><th>Newest snapshot</th><th>Last offsite copy</th><th>On the offsite pool as</th></tr>
{rows or '<tr><td colspan="5" class="mute">No datasets.</td></tr>'}</table>
<p class="small mute" style="margin-top:10px">Lists: <a href="/lists">{e(names['offsite'])}</a> (sent offsite) and
<a href="/lists">{e(names['snapshots'])}</a> (snapshots only). Disk, pool, retention and commands:
<a href="/settings">Settings</a>, Offsite group. A dataset new to the offsite list needs one full copy first:
<code>offsite.py send HOST:DATASET --full</code>.</p></div>
<div class="card"><h2>Run now</h2><form method="post" action="/offsite">
<input type="hidden" name="csrf" value="{e(self.csrf())}">{self.offsite_steps({})}
<p style="margin-top:12px"><button>Start</button></p></form>
<p class="small mute">To run it every day, add an offsite schedule on the <a href="/schedules">Schedules</a> page
(or keep a cron line: <code>{e(CFG['offsite_script'])} run</code>).</p></div>
<div class="card"><h2>Recent runs</h2>{f'<table>{jrows}</table>' if jrows else '<p class="mute">None yet.</p>'}</div>
<script nonce="__NONCE__">
fetch('/api/offsite-status').then(r=>r.json()).then(j=>{{
 const by={{}};(j.rows||[]).forEach(r=>by[r.host+':'+r.dataset]=r);
 document.querySelectorAll('[data-newest]').forEach(td=>{{const r=by[td.dataset.newest];
  td.textContent=j.error?'?':(r&&r.newest?'@'+r.newest+'  ('+r.count+')':(r?String(r.count):'none'))}});
 if(j.error){{const p=document.createElement('div');p.className='err';p.textContent=j.error;document.querySelector('h1').after(p)}}
}});
</script>"""
        self.html('Offsite', body, 'offsite')

    def offsite_status(self):
        try:
            r = subprocess.run([sys.executable, CFG['offsite_script'], 'status', '--json'],
                               capture_output=True, text=True, timeout=120,
                               env=dict(os.environ, BKP_DB=bkpdb.DB_PATH))
            data = ({'rows': json.loads(r.stdout)} if r.returncode == 0 else
                    {'error': (r.stdout + r.stderr).strip().splitlines()[-1:] or ['offsite.py failed']})
            if isinstance(data.get('error'), list):
                data['error'] = data['error'][0]
        except (OSError, subprocess.TimeoutExpired, ValueError) as err:
            data = {'error': f'offsite.py status: {err}'}
        return self.send(200, json.dumps(data), 'application/json')

    def schedule_edit(self, s, error=None):
        self.html('Edit schedule', f'<h1>Edit schedule</h1><div class="card">'
                  f'{self.schedule_fields(s, error)}</div>', 'sched',
                  code=400 if error else 200)

    def index_list(self):
        d = CFG['vol_dir']
        try:
            names = [n for n in os.listdir(d) if n.endswith(('.txt', '.failed'))]
        except OSError as err:
            return self.html('Index files', f'<h1>Index files</h1><div class="err">{e(err)}</div>', 'index')
        names.sort(key=lambda n: os.path.getmtime(os.path.join(d, n)), reverse=True)
        rows = ''.join(
            f'<tr><td><a href="/index/{e(urllib.parse.quote(n))}" class="mono">{e(n)}</a></td>'
            f'<td class="small">{e(fmt_time(os.path.getmtime(os.path.join(d, n))))}</td></tr>'
            for n in names[:300])
        self.html('Index files', f'<h1>Index files</h1><div class="card"><table>'
                  f'<tr><th>File</th><th>Changed</th></tr>{rows}</table></div>', 'index')

    def index_file(self, name):
        if '/' in name or not name.endswith(('.txt', '.failed')):
            return self.not_found()
        path = os.path.join(CFG['vol_dir'], name)
        try:
            with open(path, errors='replace') as f:
                lines = f.read().splitlines()
        except OSError:
            return self.not_found()
        drive_opts = ''.join(
            f'<option value="{d}"{" selected" if d == CFG["default_drive"] else ""}>Drive {d}</option>'
            for d, dev in CFG['drives'].items() if dev)
        names = tape_names()
        rows = ''
        lineno, prev = 0, None
        try:
            cconn = cat_db()
        except sqlite3.Error:
            cconn = None
        for line in lines:
            parts = line.split(':', 4)
            if line.strip():
                lineno += 1
            if len(parts) == 5:
                host, snap, tape, filenum, level = parts
                action = ''
                first = prev != (host, snap, level)
                prev = (host, snap, level)
                if (first and cconn is not None and filenum.isdigit()
                        and TAPE_RE.fullmatch(tape) and not name.endswith('.failed')):
                    c = catalog.find_catalog(cconn, host, snap, level, tape, filenum, name)
                    if c is not None and c['complete']:
                        action += (f'<a class="btn" href="/restore/cat/{c["id"]}" '
                                   f'style="margin-bottom:6px">Browse files</a>')
                    else:
                        action += (f'<form method="post" action="/catalog" class="inline" '
                                   f'style="display:flex;gap:6px;margin-bottom:6px">{self.hidden()}'
                                   f'<input type="hidden" name="index_file" value="{e(name)}">'
                                   f'<input type="hidden" name="line" value="{lineno}">'
                                   f'<input type="hidden" name="what" value="{e(host + ":" + snap + " " + level)}">'
                                   f'<select name="drive" style="width:auto">{drive_opts}</select>'
                                   f'<button title="read this backup from tape once to list its files">'
                                   f'{"Rebuild catalog" if c is not None else "Build catalog"}</button></form>')
                if filenum.isdigit() and TAPE_RE.fullmatch(tape) and not name.endswith('.failed'):
                    action += (f'<form method="post" action="/position" class="inline" '
                              f'style="display:flex;gap:6px">{self.hidden()}'
                              f'<input type="hidden" name="tape" value="{e(tape)}">'
                              f'<input type="hidden" name="where" value="{e(filenum)}">'
                              f'<input type="hidden" name="note" value="{e(host + ":" + snap + " " + level)}">'
                              f'<select name="drive" style="width:auto">{drive_opts}</select>'
                              f'<button>Position</button></form>')
                cells = [e(host), e(snap),
                         f'<a href="/tapes/{e(tape)}">{e(tape)}</a>'
                         + (f' <span class="mute">{e(names[tape])}</span>' if names.get(tape) else ''),
                         e(filenum), e(level)]
                rows += ('<tr>' + ''.join(f'<td class="mono small">{x}</td>' for x in cells)
                         + f'<td>{action}</td></tr>')
            else:
                rows += f'<tr><td colspan="6" class="mono small">{e(line)}</td></tr>'
        self.html(name, f'<h1 class="mono">{e(name)}</h1><div class="card"><table>'
                  '<tr><th>Host</th><th>Snapshot</th><th>Tape</th><th>File</th>'
                  f'<th>Level</th><th></th></tr>{rows}</table>'
                  '<p class="small mute" style="margin-top:12px">Position loads that tape in '
                  'the chosen drive and stops at the start of that backup, ready to read with '
                  'tar. A backup that carried on onto another tape has a line for each tape; '
                  'start from its first line. <b>Browse files</b> picks files to restore; '
                  '<b>Build catalog</b> first reads a backup that has no list of its files '
                  '(written before catalogues existed) from tape.</p></div>', 'index')
        if cconn is not None:
            cconn.close()


    # -- restore
    def restore_page(self, q):
        text = (q.get('q') or '').strip()
        host = q.get('host') or ''
        found = ''
        try:
            with closing(cat_db()) as conn:
                cats = conn.execute('SELECT * FROM catalogs ORDER BY created DESC').fetchall()
                segs = {}
                for r in conn.execute('SELECT * FROM segments ORDER BY cat_id, seq'):
                    segs.setdefault(r['cat_id'], []).append(r)
                hits = catalog.search(conn, text, host=host or None) if text else []
        except sqlite3.Error as err:
            return self.html('Restore', f'<h1>Restore</h1><div class="err">catalog '
                             f'database: {e(err)}</div>', 'restore')
        names = tape_names()
        host_opts = opt([('', 'all hosts')] + [(h, h) for h in CFG['hosts']], host)
        if text:
            rows = ''.join(
                f'<tr><td class="small">{e(fmt_day(r["created"]))}</td>'
                f'<td class="mono small">{e(r["host"])}:{e(r["source"])} '
                f'<span class="mute">{e(r["level"])}</span></td>'
                f'<td class="mono small"><a href="/restore/cat/{r["cat_id"]}?'
                f'{e(urllib.parse.urlencode({"dir": r["dir"], "sel": catalog.join_path(r["dir"], r["name"])}))}">'
                f'{e(catalog.display(catalog.join_path(r["dir"], r["name"])))}'
                f'{"/" if r["type"] == "d" else ""}</a></td>'
                f'<td class="small" style="text-align:right">{"" if r["type"] == "d" else e(fmt_bytes(r["size"]))}</td></tr>'
                for r in hits)
            more = ('<p class="small mute">Only the first 500 matches are shown; '
                    'search for more of the name or path.</p>' if len(hits) >= 500 else '')
            found = (f'<div class="card"><h2>{len(hits)} match{"es" if len(hits) != 1 else ""} '
                     f'for <span class="mono">{e(text)}</span></h2>'
                     + (f'<table><tr><th>Backup date</th><th>Backup</th><th>Path</th>'
                        f'<th style="text-align:right">Size</th></tr>{rows}</table>{more}'
                        if hits else '<p class="mute">Nothing found.</p>')
                     + '<p class="small mute" style="margin-top:10px">Click a path to see it '
                       'in its backup, ticked, ready to restore. Newest backups first.</p></div>')
        crow = ''
        for c in cats:
            if host and c['host'] != host:
                continue
            tapes = ', '.join(dict.fromkeys(tape_label(s['tape'], names)
                                            for s in segs.get(c['id'], [])))
            state = ('' if c['complete'] else
                     f' <span class="st failed" title="{e(c["note"] or "")}">incomplete</span>')
            fmt = ' <span class="mute small">(multi-volume)</span>' if c['format'] == 'multivol' else ''
            crow += (f'<tr><td><a href="/restore/cat/{c["id"]}">{e(fmt_time(c["created"]))}</a></td>'
                     f'<td class="mono small">{e(c["host"])}:{e(c["source"])}</td>'
                     f'<td class="small">{e(c["level"])}{fmt}{state}</td>'
                     f'<td class="small" style="text-align:right">{c["members"]:,}</td>'
                     f'<td class="small" style="text-align:right">{e(fmt_bytes(c["bytes"] or 0))}</td>'
                     f'<td class="small">{e(tapes)}</td></tr>')
        body = f"""<h1>Restore files</h1>
<div class="card"><form method="get" action="/restore" style="display:flex;gap:8px;align-items:center">
<input name="q" value="{e(text)}" placeholder="file or folder name, or part of a path with a /" autofocus style="flex:1;width:auto">
<select name="host" style="width:auto">{host_opts}</select><button>Search</button></form></div>
{found}
<div class="card"><h2>Catalogued backups</h2>
{f'<table><tr><th>Written</th><th>Backup</th><th>Level</th><th style="text-align:right">Entries</th><th style="text-align:right">Size</th><th>Tapes</th></tr>{crow}</table>' if crow else '<p class="mute">None yet.</p>'}
<p class="small mute" style="margin-top:10px">Backups are catalogued as they are written.
For a backup written before catalogues existed, open its index file
(<a href="/index">Index files</a>) and use <b>Build catalog</b>: that reads the backup
from tape once.</p></div>"""
        self.html('Restore', body, 'restore')

    def catalog_page(self, cat_id, q, error=None, form=None):
        d = (q.get('dir') or '.').rstrip('/') or '.'
        sel = set(q.get('sel', '').split('\n')) if q.get('sel') else set()
        form = form or {}
        try:
            offset = max(0, int(q.get('offset') or 0))
        except ValueError:
            offset = 0
        page_size = 1000
        with closing(cat_db()) as conn:
            cat = conn.execute('SELECT * FROM catalogs WHERE id = ?', (cat_id,)).fetchone()
            if not cat:
                return self.not_found()
            segs = catalog.segments(conn, cat_id)
            rows = catalog.listdir(conn, cat_id, d, page_size + 1, offset)
            script = catalog.script_entry(conn, cat)
        more = len(rows) > page_size
        rows = rows[:page_size]
        link = lambda dd, **kw: (f'/restore/cat/{cat_id}?'
                                 + urllib.parse.urlencode({'dir': dd, **kw}))
        # breadcrumb
        crumbs = [f'<a href="{e(link("."))}">{e(cat["source"])}</a>']
        if d != '.':
            acc = ''
            for part in d.split('/'):
                acc = part if not acc else acc + '/' + part
                if acc == '.':
                    continue
                crumbs.append(f'<a href="{e(link(acc))}">{e(catalog.display(part))}</a>')
        names = tape_names()
        tapes = ', '.join(dict.fromkeys(tape_label(s['tape'], names) for s in segs))
        lines = ''
        if d == '.':
            lines += ('<tr><td><input type="checkbox" name="path" value="." '
                      f'{"checked" if "." in sel else ""}></td>'
                      '<td colspan="3"><i>everything in this backup</i></td></tr>')
        else:
            lines += ('<tr><td><input type="checkbox" name="path" '
                      f'value="{e(d)}" {"checked" if d in sel else ""}></td>'
                      f'<td colspan="3"><i>this whole folder</i> '
                      f'<a href="{e(link(catalog.split_path(d)[0]))}" class="small">(up)</a></td></tr>')
        for r in rows:
            full = catalog.join_path(r['dir'], r['name'])
            name = e(catalog.display(r['name']))
            if r['type'] == 'd':
                name = f'<a href="{e(link(full))}">{name}/</a>'
            elif r['type'] == 'l':
                name += ' <span class="mute small">(link)</span>'
            lines += (f'<tr><td style="width:26px"><input type="checkbox" name="path" '
                      f'value="{e(full)}" {"checked" if full in sel else ""}></td>'
                      f'<td class="mono small">{name}</td>'
                      f'<td class="small" style="text-align:right">'
                      f'{"" if r["type"] == "d" else e(fmt_bytes(r["size"]))}</td>'
                      f'<td class="small mute">{e(fmt_time(r["mtime"]))}</td></tr>')
        if not rows and offset == 0:
            lines += '<tr><td></td><td colspan="3" class="mute">Empty folder.</td></tr>'
        pager = ''
        if offset or more:
            prev = (f'<a href="{e(link(d, offset=max(0, offset - page_size)))}">« previous</a> '
                    if offset else '')
            nxt = f'<a href="{e(link(d, offset=offset + page_size))}">next »</a>' if more else ''
            pager = (f'<p class="small">{prev}entries {offset + 1}–{offset + len(rows)} '
                     f'{nxt}</p>')
        drive_opts = ''.join(
            f'<option value="{dd}"{" selected" if str(dd) == str(form.get("drive", CFG["default_drive"])) else ""}>Drive {dd}</option>'
            for dd, dev in CFG['drives'].items() if dev)
        remote = cat['format'] != 'multivol'
        host_opts = opt([(h, h) for h in CFG['hosts'] if remote or not CFG['hosts'][h]],
                        form.get('host', cat['host']))
        dest = form.get('dest', 'default')
        chk = lambda v: ' checked' if dest == v else ''
        err = f'<div class="err">{e(error)}</div>' if error else ''
        note = ''
        if not cat['complete']:
            note += (f'<div class="err">This catalog is incomplete ({e(cat["note"] or "")}): '
                     'files the backup holds past that point are not listed.</div>')
        if cat['format'] == 'multivol':
            note += ('<p class="small mute">This backup is an older tar multi-volume '
                     'archive: a restore reads it from its first tape, and can only go to '
                     'this machine.</p>')
        apply = ''
        if script is not None:
            sname = catalog.display(catalog.join_path(script['dir'], script['name']))
            apply = f"""<label style="color:var(--fg);margin-top:14px"><input type="checkbox" name="apply_script" value="1"{' checked' if form.get('apply_script') else ''}>
apply this differential's renames and deletions first (runs its restore script in that folder)</label>
<p class="small mute">This is a zfs-snapshot differential from @{e(cat['level'])}. To bring a folder to
exactly how @{e(cat['source'].split('@', 1)[-1])} was: restore the base backup there first, then tick
<i>everything in this backup</i>, choose the same folder, tick <i>replace</i> and this box. The script
(<span class="mono">{e(sname)}</span>) moves renamed folders and deletes what was deleted; without it,
the restore only adds and replaces files.</p>"""
        body = f"""<h1>Restore from {e(cat['host'])}:{e(cat['source'])}
<span class="mute small">{e(cat['level'])} · {e(fmt_time(cat['created']))}</span></h1>{err}
<div class="card small">{cat['members']:,} entries, {e(fmt_bytes(cat['bytes'] or 0))} ·
tapes {e(tapes)} · index <a href="/index/{e(urllib.parse.quote(cat['index_file'] or ''))}">{e(cat['index_file'] or '')}</a>
{note}</div>
<form method="post" action="/restore/cat/{cat_id}">{self.hidden()}
<input type="hidden" name="dir" value="{e(d)}">
<div class="card"><h2 class="mono" style="font-weight:500">{' / '.join(crumbs)}</h2>
<table><tr><th></th><th>Name</th><th style="text-align:right">Size</th><th>Modified</th></tr>{lines}</table>
{pager}<p class="small mute">Tick files or folders (a ticked folder brings everything in it).
Ticks are kept for this folder only: restore, then come back for another folder.</p></div>
<div class="card"><h2>Restore to</h2>
<label style="color:var(--fg)"><input type="radio" name="dest" value="default"{chk('default')}>
a new folder under <span class="mono">{e(CFG['restore_dir'])}</span> on this machine</label>
<label style="color:var(--fg)"><input type="radio" name="dest" value="local"{chk('local')}>
this folder on this machine:</label>
<label style="color:var(--fg)"><input type="radio" name="dest" value="host"{chk('host')}>
a folder on host <select name="host" style="width:auto">{host_opts}</select> (the original host is
{e(cat['host'])})</label>
<input name="to" value="{e(form.get('to', ''))}" placeholder="/full/path/of/the/folder" class="mono" style="margin-top:6px;width:100%;max-width:640px">
<p class="small mute">Files go under this folder with their paths from the backup (the
backup's paths start at <span class="mono">{e(cat['source'])}</span>); give the original
folder to put them back where they were.</p>
<label style="color:var(--fg)"><input type="checkbox" name="overwrite" value="1"{' checked' if form.get('overwrite') else ''}>
replace files that already exist there (otherwise they are kept and skipped)</label>
{apply}<div style="display:flex;gap:10px;align-items:end;margin-top:12px">
<div><label>Drive</label><select name="drive" style="width:auto">{drive_opts}</select></div>
<button>Restore</button></div></div></form>"""
        self.html('Restore', body, 'restore', code=400 if error else 200)

    def post_restore(self, cat_id, f):
        with closing(cat_db()) as conn:
            cat = conn.execute('SELECT * FROM catalogs WHERE id = ?', (cat_id,)).fetchone()
        if not cat:
            return self.not_found()
        paths = self.form_lists.get('path', [])
        try:
            params = clean_restore(f, paths, cat)
        except InvalidParams as err:
            return self.catalog_page(cat_id, {'dir': f.get('dir', '.'),
                                              'sel': '\n'.join(paths)}, str(err), f)
        job = self.jobs.add(params, 'manual')
        self.jobs.dispatch()
        return self.redirect(f'/jobs/{job["id"]}')

    # -- tapes
    def tapes_page(self, q, notice=None):
        with closing(db()) as conn:
            info = bkpdb.tapes(conn)
        lib = library()
        where = {}
        for n, (tag, io) in lib['slots'].items():
            if tag and tag != '?':
                where[tag] = f'slot {n}' + (' (I/O)' if io else '')
        for d, v in lib['drives'].items():
            if v and v[0] != '?':
                where[v[0]] = f'drive {d}'
        usage = tape_usage()
        find = q.get('q', '').strip()
        rows = ''
        for tag in sorted(set(info) | set(where) | set(usage)):
            t = info.get(tag) or {'barcode': tag, 'name': '', 'notes': '', 'protected': 0,
                                  'protect_until': '', 'labelled': '', 'label_name': ''}
            if find and find.lower() not in f"{tag} {t['name']} {t['notes']}".lower():
                continue
            prot = bkpdb.protection(t)
            badge = ('<span class="st failed">protected'
                     + (f" until {e(t['protect_until'])}" if t['protect_until'] else '')
                     + '</span>') if prot else ''
            last = usage.get(tag)
            last_html = (f'<a href="/index/{e(urllib.parse.quote(last[0][1]))}" class="small">'
                         f'{e(fmt_time(last[0][0]))}</a>' if last else '<span class="mute">—</span>')
            rows += (f'<tr><td><a href="/tapes/{e(tag)}" class="mono"><b>{e(tag)}</b></a></td>'
                     f'<td>{e(t["name"])}<div class="small mute">{e(t["notes"][:90])}</div></td>'
                     f'<td>{badge}</td>'
                     f'<td class="small">{"label " + e(t["labelled"][:10]) if t["labelled"] else ""}</td>'
                     f'<td class="small">{e(where.get(tag, "not in library"))}</td>'
                     f'<td>{last_html}</td></tr>')
        ok = f'<div class="card" style="color:var(--ok)">{e(notice)}</div>' if notice else ''
        body = f"""<h1>Tapes</h1>{ok}<div class="card">
<form method="get" action="/tapes" style="display:flex;gap:8px;margin-bottom:12px">
<input type="text" name="q" value="{e(find)}" placeholder="Search barcode, name or notes">
<button>Search</button></form>
<table><tr><th>Tape</th><th>Name / notes</th><th></th><th>On-tape label</th><th>Where</th>
<th>Last written</th></tr>{rows or '<tr><td class="mute">No tapes match.</td></tr>'}</table>
<p class="small mute" style="margin-top:12px">Every tape the library holds, every tape with a name,
and every tape the index files mention. Click a barcode to name, protect or label it.</p></div>"""
        self.html('Tapes', body, 'tapes')

    def tape_page(self, tag, error=None):
        with closing(db()) as conn:
            t = bkpdb.tape(conn, tag) or {'barcode': tag, 'name': '', 'notes': '',
                                          'protected': 0, 'protect_until': '',
                                          'labelled': '', 'label_name': ''}
        prot = bkpdb.protection(t)
        drive_opts = ''.join(
            f'<option value="{d}"{" selected" if d == CFG["default_drive"] else ""}>Drive {d}</option>'
            for d, dev in CFG['drives'].items() if dev)
        used = tape_usage().get(tag, [])
        rows = ''.join(
            f'<tr><td class="small">{e(fmt_time(mt))}</td>'
            f'<td><a href="/index/{e(urllib.parse.quote(fn))}" class="mono small">{e(fn)}</a></td>'
            f'<td class="mono small">{e(host)}:{e(snap)}</td><td class="mono small">{e(filenum)}</td>'
            f'<td class="mono small">{e(level)}</td></tr>'
            for mt, fn, (host, snap, _, filenum, level) in used[:200])
        label_now = (f"Written {e(t['labelled'])} with the name "
                     f"<b>{e(t['label_name'] or '(none)')}</b>." if t['labelled']
                     else 'No label has been written by this system.')
        write = (f'<p class="err">{e(prot)}: unprotect it before writing a label.</p>' if prot else
                 f"""<form method="post" action="/tapes/{e(tag)}/label">{self.hidden()}
<input type="hidden" name="action" value="write">
<div class="row" style="align-items:end"><div><label>Name in the label</label>
<input type="text" name="name" value="{e(t['name'])}"></div>
<div><label>Drive</label><select name="drive">{drive_opts}</select></div></div>
<label style="color:var(--fg)"><input type="checkbox" name="erase" value="1">
 I understand: writing a label <b>erases {e(tag)}</b>; every backup on it is lost.</label>
<p><button class="danger">Write label</button></p></form>""")
        err = f'<div class="err">{e(error)}</div>' if error else ''
        until = e(t['protect_until'])
        body = f"""<h1>Tape <span class="mono">{e(tag)}</span> {'<span class="st failed">protected</span>' if prot else ''}</h1>{err}
<div class="grid">
<div class="card"><h2>Name and protection</h2>
<form method="post" action="/tapes/{e(tag)}">{self.hidden()}
<label>Name</label><input type="text" name="name" value="{e(t['name'])}" placeholder="e.g. Offsite set A">
<label>Notes</label><textarea name="notes" rows="3" style="width:100%;padding:8px 10px;border:1px solid var(--line);border-radius:7px;background:var(--bg);color:var(--fg);font:inherit">{e(t['notes'])}</textarea>
<label style="color:var(--fg)"><input type="checkbox" name="protected" value="1"{' checked' if t['protected'] else ''}>
 Protected: never written from its beginning (appending is still allowed)</label>
<label>Protected until <span class="mute">(optional; blank = until you untick it)</span></label>
<input type="date" name="protect_until" value="{until}" style="padding:7px 10px;border:1px solid var(--line);border-radius:7px;background:var(--bg);color:var(--fg)">
<p style="margin-top:14px"><button class="primary">Save</button> <a class="btn" href="/tapes">Back</a></p></form></div>
<div class="card"><h2>Label on the tape</h2><p>{label_now}</p>
<form method="post" action="/tapes/{e(tag)}/label" style="display:flex;gap:8px;align-items:end;margin-bottom:16px">
{self.hidden()}<input type="hidden" name="action" value="read">
<div><label>Drive</label><select name="drive" style="width:auto">{drive_opts}</select></div>
<button>Read label</button></form>
{write}
<p class="small mute">A labelled tape keeps its label: backups that start it fresh write after it.
Backups check the label's barcode against the library's before writing.</p></div></div>
<div class="card"><h2>Backups on this tape <span class="mute small">(from the index files)</span></h2>
{('<table><tr><th>Index changed</th><th>Index file</th><th>What</th><th>File</th><th>Level</th></tr>' + rows + '</table>') if rows else '<p class="mute">None recorded.</p>'}
</div>"""
        self.html(f'Tape {tag}', body, 'tapes', code=400 if error else 200)

    def post_tape(self, tag, rest, f):
        if not rest:
            until = (f.get('protect_until') or '').strip()
            try:
                with closing(db()) as conn:
                    bkpdb.save_tape(conn, tag, name=f.get('name', ''),
                                    notes=f.get('notes', ''),
                                    protected=bool(f.get('protected')),
                                    protect_until=until)
            except bkpdb.DBError as err:
                return self.tape_page(tag, str(err))
            return self.redirect(f'/tapes/{tag}')
        if rest == ['label']:
            try:
                params = clean_label(f, tag)
                if params['action'] == 'write':
                    with closing(db()) as conn:
                        why = bkpdb.protection(bkpdb.tape(conn, tag))
                    if why:
                        raise InvalidParams(f'{why}: unprotect it first')
            except InvalidParams as err:
                return self.tape_page(tag, str(err))
            job = self.jobs.add(params, 'manual')
            self.jobs.dispatch()
            return self.redirect(f'/jobs/{job["id"]}')
        return self.not_found()

    # -- settings and dataset lists
    def hidden(self):
        return f'<input type="hidden" name="csrf" value="{e(self.csrf())}">'

    def settings_page(self, error=None, notice=None, form=None):
        form = form or {}
        groups = {}
        for key, kind, default, group, desc in bkpdb.SETTINGS:
            if group is None:
                continue
            val = form.get(key, CFG[key])
            if key == 'default_fslist':
                field = (f'<select name="{key}">' + ''.join(
                    f'<option{" selected" if n == val else ""}>{e(n)}</option>'
                    for n in fslists()) + '</select>')
            elif key == 'default_drive':
                field = (f'<select name="{key}">' + ''.join(
                    f'<option{" selected" if str(n) == str(val) else ""}>{n}</option>'
                    for n in CFG['drives']) + '</select>')
            else:
                field = f'<input type="text" name="{key}" value="{e(val)}">'
            groups.setdefault(group, []).append(
                f'<div><label>{e(desc)} <span class="mono">{key}</span></label>{field}</div>')
        settings_html = ''.join(
            f'<h2 style="margin-top:8px">{e(g)}</h2><div class="row">{"".join(items)}</div>'
            for g, items in groups.items())

        drive_rows = ''.join(f"""<tr><td><b>Drive {n}</b></td><td>
<form method="post" action="/settings/drive" class="inline" style="display:flex;gap:8px">
{self.hidden()}<input type="hidden" name="number" value="{n}">
<input type="text" name="device" value="{e(dev or '')}" placeholder="/dev/tape/by-id/...-nst (blank = not set)">
<button>Save</button></form></td><td>
<form method="post" action="/settings/drive/delete" class="inline">{self.hidden()}
<input type="hidden" name="number" value="{n}"><button class="danger">Remove</button></form></td></tr>"""
            for n, dev in CFG['drives'].items())
        host_rows = ''.join(f"""<tr><td><b>{e(name)}</b></td><td>
<form method="post" action="/settings/host" class="inline" style="display:flex;gap:8px">
{self.hidden()}<input type="hidden" name="name" value="{e(name)}">
<input type="text" name="ssh" value="{e(ssh or '')}" placeholder="blank = this machine">
<button>Save</button></form></td><td>
<form method="post" action="/settings/host/delete" class="inline">{self.hidden()}
<input type="hidden" name="name" value="{e(name)}"><button class="danger">Remove</button></form></td></tr>"""
            for name, ssh in CFG['hosts'].items())

        err = f'<div class="err">{e(error)}</div>' if error else ''
        ok = f'<div class="card" style="color:var(--ok)">{e(notice)}</div>' if notice else ''
        body = f"""<h1>Settings</h1>{err}{ok}
<div class="card"><form method="post" action="/settings">{self.hidden()}
{settings_html}<p style="margin-top:18px"><button class="primary">Save settings</button>
<span class="small mute">&nbsp; Listen address, port and TLS take effect after
<code>systemctl restart bkpweb</code>.</span></p></form></div>
<div class="grid">
<div class="card"><h2>Drives</h2><table>{drive_rows}</table>
<form method="post" action="/settings/drive" style="display:flex;gap:8px;margin-top:12px">
{self.hidden()}<input type="text" name="number" placeholder="number" style="width:90px">
<input type="text" name="device" placeholder="device"><button>Add</button></form></div>
<div class="card"><h2>Hosts</h2><table>{host_rows}</table>
<form method="post" action="/settings/host" style="display:flex;gap:8px;margin-top:12px">
{self.hidden()}<input type="text" name="name" placeholder="name" style="width:140px">
<input type="text" name="ssh" placeholder="ssh destination, blank = this machine">
<button>Add</button></form>
<p class="small mute">A remote host needs bkp-tape.py at the remote_tar path, and
root ssh from this machine without a password.</p></div></div>
<div class="grid">
<div class="card"><h2>Password</h2><form method="post" action="/settings/password">{self.hidden()}
<label>Login name</label><input type="text" name="user" value="{e(CFG['web_user'])}">
<label>Current password</label><input type="password" name="current">
<label>New password (8+ characters)</label><input type="password" name="new">
<label>New password again</label><input type="password" name="again">
<p style="margin-top:14px"><button>Change password</button></p></form></div>
<div class="card"><h2>Configuration backup</h2>
<p>Everything on this page, the dataset lists and the schedules, as one JSON file
(no job history, no password).</p>
<p><a class="btn" href="/settings/export.json">Download export</a></p>
<p class="small mute">Restore with <code>bkpdb.py import FILE</code>. Database:
<code>{e(bkpdb.DB_PATH)}</code></p></div></div>"""
        self.html('Settings', body, 'settings', code=400 if error else 200)

    def lists_page(self, error=None):
        with closing(db()) as conn:
            lists = bkpdb.fslists(conn)
            used = {}
            for sch in conn.execute('SELECT name, params FROM schedules'):
                used.setdefault(json.loads(sch['params']).get('fslist'), []).append(sch['name'])
        rows = ''
        for name, desc, count in lists:
            default = name == CFG['default_fslist']
            make_default = '' if default else (
                f'<form method="post" action="/lists/{e(urllib.parse.quote(name))}/default" '
                f'class="inline">{self.hidden()}<button>Make default</button></form>')
            badge = ' <span class="st ok">default</span>' if default else ''
            rows += (f'<tr><td><a href="/lists/{e(urllib.parse.quote(name))}"><b>{e(name)}</b></a>{badge}'
                     f'<div class="small mute">{e(desc)}</div></td><td>{count}</td>'
                     f'<td class="small">{e(", ".join(used.get(name, [])))}</td>'
                     f'<td style="white-space:nowrap"><a class="btn" href="/lists/{e(urllib.parse.quote(name))}">Edit</a> '
                     f'{make_default}</td></tr>')
        table = (f'<table><tr><th>List</th><th>Datasets</th><th>Used by schedules</th><th></th></tr>'
                 f'{rows}</table>' if rows else '<p class="mute">No dataset lists yet.</p>')
        err = f'<div class="err">{e(error)}</div>' if error else ''
        self.html('Dataset lists', f'<h1>Dataset lists</h1>{err}<div class="card">{table}'
                  f'<p style="margin-top:14px"><a class="btn" href="/lists/new">New list</a></p></div>',
                  'lists', code=400 if error else 200)

    def list_edit(self, name, error=None, form=None):
        if form is not None:
            cur = {'name': form.get('name', ''), 'description': form.get('description', ''),
                   'text': form.get('entries', ''), 'old': form.get('old_name', '')}
        elif name:
            with closing(db()) as conn:
                try:
                    entries = bkpdb.fslist(conn, name)
                except bkpdb.DBError:
                    return self.not_found()
                cur = {'name': name, 'description': bkpdb.fslist_description(conn, name),
                       'text': bkpdb.format_fslist(entries), 'old': name}
        else:
            cur = {'name': '', 'description': '', 'text': '', 'old': ''}
        hosts = ', '.join(f'<code>{e(h)}</code>' for h in CFG['hosts'])
        err = f'<div class="err" style="white-space:pre-wrap">{e(error)}</div>' if error else ''
        delete = ''
        if cur['old'] and cur['old'] != CFG['default_fslist']:
            delete = (f'<form method="post" action="/lists/{e(urllib.parse.quote(cur["old"]))}/delete" '
                      f'class="inline">{self.hidden()}<button class="danger">Delete list</button></form>')
        title = f'Dataset list {cur["old"]}' if cur['old'] else 'New dataset list'
        body = f"""<h1>{e(title)}</h1>{err}<div class="card">
<form method="post" action="/lists">{self.hidden()}
<input type="hidden" name="old_name" value="{e(cur['old'])}">
<div class="row"><div><label>Name</label><input type="text" name="name" value="{e(cur['name'])}" placeholder="e.g. media"></div>
<div><label>Description</label><input type="text" name="description" value="{e(cur['description'])}"></div></div>
<label>Datasets, one per line: <span class="mono">host:dataset:method</span> (method
<code>tar</code> or <code>zfs</code>; lines starting with # are ignored). Hosts: {hosts}</label>
<textarea name="entries" rows="16" spellcheck="false" style="width:100%;padding:10px;border:1px solid var(--line);border-radius:7px;background:var(--bg);color:var(--fg);font:13px ui-monospace,Menlo,Consolas,monospace">{e(cur['text'])}</textarea>
<p style="margin-top:14px"><button class="primary">Save list</button>
<a class="btn" href="/lists">Back</a></p></form>{delete}</div>"""
        self.html(title, body, 'lists', code=400 if error else 200)

    def post_config(self, parts, f):
        conn = db()
        try:
            if parts == ['settings']:
                for key, *_ in bkpdb.SETTINGS:
                    if key in f and key not in bkpdb.HIDDEN_KEYS:
                        bkpdb.coerce(key, f[key])          # check all first
                if 'default_fslist' in f and not bkpdb.fslist_exists(conn, f['default_fslist']):
                    raise bkpdb.DBError('choose an existing default dataset list')
                for key, *_ in bkpdb.SETTINGS:
                    if key in f and key not in bkpdb.HIDDEN_KEYS:
                        bkpdb.set_setting(conn, key, f[key])
                reload_config()
                return self.settings_page(notice='Settings saved.')
            if parts == ['settings', 'drive']:
                bkpdb.set_drive(conn, f.get('number', ''), f.get('device', ''))
            elif parts == ['settings', 'drive', 'delete']:
                n = int(f.get('number', -1))
                if any(j['drive'] == n for j in self.jobs.active.values()):
                    raise bkpdb.DBError(f'drive {n} has queued or running jobs')
                if n == CFG['default_drive']:
                    raise bkpdb.DBError(f'drive {n} is the default drive')
                bkpdb.delete_drive(conn, n)
            elif parts == ['settings', 'host']:
                bkpdb.set_host(conn, f.get('name', '').strip(), f.get('ssh', ''))
            elif parts == ['settings', 'host', 'delete']:
                bkpdb.delete_host(conn, f.get('name', ''))
            elif parts == ['settings', 'password']:
                if not check_password(f.get('current', ''), CFG['web_password_hash']):
                    time.sleep(1)
                    raise bkpdb.DBError('the current password is wrong')
                user = f.get('user', '').strip()
                if not re.fullmatch(r'[A-Za-z0-9_.@-]{1,64}', user):
                    raise bkpdb.DBError('login name: letters, digits, _ . @ -')
                if len(f.get('new', '')) < 8:
                    raise bkpdb.DBError('use at least 8 characters')
                if f.get('new') != f.get('again'):
                    raise bkpdb.DBError('the new passwords differ')
                bkpdb.set_setting(conn, 'web_user', user)
                bkpdb.set_setting(conn, 'web_password_hash', hash_password(f['new']))
                return self.redirect('/')              # browser will ask again
            elif parts == ['lists']:
                old = f.get('old_name', '').strip() or None
                name = f.get('name', '').strip()
                if not old and bkpdb.fslist_exists(conn, name):
                    raise bkpdb.DBError(f'a list named {name!r} already exists')
                try:
                    entries = bkpdb.parse_fslist(f.get('entries', ''), set(CFG['hosts']))
                except bkpdb.DBError as err:
                    return self.list_edit(None, str(err), f)
                if not entries:
                    return self.list_edit(None, 'the list has no datasets', f)
                bkpdb.save_fslist(conn, name, entries, f.get('description', ''), old)
                return self.redirect('/lists')
            elif len(parts) == 3 and parts[0] == 'lists' and parts[2] == 'delete':
                bkpdb.delete_fslist(conn, parts[1])
                return self.redirect('/lists')
            elif len(parts) == 3 and parts[0] == 'lists' and parts[2] == 'default':
                if not bkpdb.fslist_exists(conn, parts[1]):
                    return self.not_found()
                bkpdb.set_setting(conn, 'default_fslist', parts[1])
                return self.redirect('/lists')
            else:
                return self.not_found()
            return self.redirect('/settings')
        except (bkpdb.DBError, ValueError) as err:
            reload_config()
            if parts[0] == 'lists':
                if parts == ['lists']:
                    return self.list_edit(None, str(err), f)
                return self.lists_page(str(err))
            return self.settings_page(error=str(err), form=f if parts == ['settings'] else None)
        finally:
            conn.close()


# --- Main -------------------------------------------------------------------


def serve():
    conn, created = bkpdb.init()
    conn.close()
    if created:
        print(f'created {bkpdb.DB_PATH}', file=sys.stderr)
    reload_config()
    if not CFG.get('web_password_hash'):
        sys.exit(f'No password set. Run: {sys.argv[0]} set-password')
    jobs = Jobs()
    schedules = Schedules(jobs)
    Handler.jobs, Handler.schedules = jobs, schedules

    server = ThreadingHTTPServer((CFG['web_listen'], int(CFG['web_port'])), Handler)
    server.daemon_threads = True
    scheme = 'http'
    if CFG.get('web_tls_cert') and CFG.get('web_tls_key'):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(CFG['web_tls_cert'], CFG['web_tls_key'])
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        scheme = 'https'

    stop = threading.Event()

    def loop():
        while not stop.is_set():
            try:
                reload_config()
                schedules.tick()
                jobs.dispatch()
            except Exception as err:                      # keep the loop alive
                print(f'scheduler: {err!r}', file=sys.stderr)
            stop.wait(5)

    threading.Thread(target=loop, daemon=True).start()

    def sample_rates():
        while not stop.is_set():
            try:
                RATES.sample()
            except Exception as err:                      # keep sampling
                print(f'rates: {err!r}', file=sys.stderr)
            stop.wait(RATE_INTERVAL)

    threading.Thread(target=sample_rates, daemon=True).start()

    def shutdown(signum, frame):
        print('stopping: cancelling running jobs', file=sys.stderr)
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    print(f'bkpweb listening on {scheme}://{CFG["web_listen"]}:{CFG["web_port"]}/',
          file=sys.stderr, flush=True)
    server.serve_forever()
    jobs.stop_all()


def set_password():
    conn, created = bkpdb.init()
    if created:
        print(f'Created {bkpdb.DB_PATH}')
    cur = bkpdb.settings(conn)['web_user']
    user = input(f'User name [{cur}]: ').strip() or cur
    pw = getpass.getpass('New password: ')
    if len(pw) < 8:
        sys.exit('Use at least 8 characters.')
    if getpass.getpass('Again: ') != pw:
        sys.exit('The passwords differ.')
    bkpdb.set_setting(conn, 'web_user', user)
    bkpdb.set_setting(conn, 'web_password_hash', hash_password(pw))
    print(f'Saved in {bkpdb.DB_PATH}.')


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else ''
    if cmd == 'serve':
        serve()
    elif cmd == 'set-password':
        set_password()
    else:
        print(__doc__.strip())
        sys.exit(2)
