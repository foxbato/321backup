#!/usr/bin/python3
"""
bkpdb: the database shared by bkp.py, changetape.py and bkpweb.py.

One SQLite file (default /var/lib/bkpweb/bkp.db, or $BKP_DB) holds:
  settings        paths, devices, timeouts, web server options
  drives          library drive number -> non-rewinding device
  hosts           backup hosts; ssh destination, or '' for this machine
  tapes           tape names, notes, protection, on-tape label details
  fslists         named dataset lists (what tapefs*.txt used to be)
  schedules       scheduled backups (bkpweb)
  jobs, events    backup runs started by bkpweb, and their key log lines

Not in the database, on purpose: the tape index files (tape/vol/*.txt),
which you need to find your data even if this file is lost; .snar files,
which tar itself reads and writes; and job logs, which can be huge.

Command line:
  bkpdb.py init                  create the database; on first creation,
                                 import /etc/bkpweb.json, tapefs*.txt,
                                 bkpweb schedules and job history
  bkpdb.py show                  settings, drives, hosts, dataset lists
  bkpdb.py set KEY VALUE         change a setting
  bkpdb.py drive N DEVICE|none   set (or clear) a drive's device
  bkpdb.py drive N --delete      remove a drive
  bkpdb.py host NAME SSH|local   add or change a host
  bkpdb.py host NAME --delete    remove a host
  bkpdb.py list                  dataset lists
  bkpdb.py list show NAME        a list, in host:dataset:method form
  bkpdb.py list import NAME FILE create or replace a list from a file
  bkpdb.py list delete NAME
  bkpdb.py tapes                 tape names, notes and protection
  bkpdb.py tapes set BARCODE [name=TEXT] [notes=TEXT] [protect=yes|no]
                                 [until=YYYY-MM-DD|none]
  bkpdb.py requests              backups waiting for a tape
  bkpdb.py tape DRIVE TAPE|abort give a waiting backup a tape (or give up)
  bkpdb.py export [FILE]         everything except job history and the
                                 web password, as JSON
  bkpdb.py import FILE           restore an export (replaces settings,
                                 drives, hosts, lists and schedules)

Back this file up along with your other configuration: `bkpdb.py export`
gives a readable copy.
"""

import glob
import json
import os
import re
import sqlite3
import sys
import time

DB_PATH = os.environ.get('BKP_DB', '/var/lib/bkpweb/bkp.db')
SCHEMA_VERSION = 3

# key, type, default, group, description
SETTINGS = [
    ('tape_changer', str, '/dev/tape/by-id/scsi-1IBM_3573-TL_00X2U78L8208_LL0',
     'Library', 'Changer device (mtx -f)'),
    ('mtx', str, '/usr/sbin/mtx', 'Library', 'mtx program'),
    ('mt', str, '/usr/bin/mt', 'Library', 'mt program'),
    ('default_drive', int, 1, 'Library', 'Drive used when none is chosen'),
    ('last_slot', int, 22, 'Library',
     'Last storage slot: without a tape list, the next tape after it is the I/O slot'),
    ('io_slot', int, 23, 'Library', 'I/O (import/export) slot'),
    ('ready_timeout', int, 300, 'Library', 'Seconds to wait for a drive after a load'),
    ('poll_interval', int, 5, 'Library', 'Seconds between drive-ready checks'),
    ('changer_lock_timeout', int, 900, 'Library',
     'Seconds to wait for another tape change to finish'),
    ('tape_wait_hours', int, 24, 'Library',
     'Hours a backup that runs out of tapes waits for you to give it one '
     '(0 = fail at once)'),
    ('block_size', int, 512, 'Backup',
     'tar blocking factor (x 512 bytes); must match bkp-tape.py on remote hosts'),
    ('default_fslist', str, 'tapefs', 'Backup', 'Dataset list used when none is chosen'),
    ('vol_dir', str, '/root/bkp/tape/vol/', 'Backup', 'Tape index files'),
    ('snar_dir', str, '/root/bkp/tape/snar/', 'Backup', '.snar files'),
    ('ssd_tmp', str, '/mnt/private/ssdtmp/tmp/', 'Backup', "Staging for 'zfs' datasets"),
    ('bkp_dir', str, '/.bkp/', 'Backup', 'Differential restore scripts'),
    ('lock_dir', str, '/run/lock/', 'Backup', 'Drive and changer lock files'),
    ('catalog_db', str, '/var/lib/bkpweb/catalog.db', 'Restore',
     'Catalog of the files in each backup (its own database file)'),
    ('restore_dir', str, '/root/restore/', 'Restore',
     'Where restores to this machine go (a new folder per restore)'),
    ('restore_gap_mb', int, 2048, 'Restore',
     'Read through gaps up to this size instead of seeking past them (MB)'),
    ('offsite_fslist', str, 'offsite', 'Offsite',
     'Dataset list sent to the offsite pool (zfs send -i); the method column is ignored'),
    ('snapshot_fslist', str, 'snapshots', 'Offsite',
     'Dataset list that only gets the daily snapshot (not sent offsite)'),
    ('offsite_device', str, '/dev/disk/by-uuid/588fb71f-417f-417f-863e-461218fb2e6f',
     'Offsite', 'Offsite disk (the LUKS device, appears after the iSCSI login)'),
    ('offsite_key', str, '/root/bkp/bkp.key', 'Offsite', 'LUKS key file'),
    ('offsite_mapper', str, 'bkp', 'Offsite', 'LUKS mapping name (/dev/mapper/NAME)'),
    ('offsite_pool', str, 'bkp', 'Offsite', 'ZFS pool on the offsite disk'),
    ('offsite_target', str, '{pool}/{host}/{dataset}', 'Offsite',
     'Where each dataset is received; {host} is this machine\'s name for local '
     'datasets, else the host name'),
    ('offsite_login', str, '/usr/sbin/iscsiadm -m node --login', 'Offsite',
     'Command run when the offsite disk is missing (blank: none)'),
    ('offsite_logout', str, '/usr/sbin/iscsiadm -m node --logout', 'Offsite',
     'Command run after the pool is exported and the disk closed (blank: none)'),
    ('offsite_extra', str, '/usr/bin/ssh dwarf /root/bkp/bkp-zfs-dwarf.sh', 'Offsite',
     'Command run while the offsite pool is open, after the sends (blank: none)'),
    ('offsite_export_wait', int, 120, 'Offsite',
     'Seconds to keep retrying a busy pool export before forcing it'),
    ('offsite_keep_days', int, 14, 'Offsite',
     'Delete snapshots on the offsite pool older than this (days; 0 = never)'),
    ('snapshot_retention', str, 'tank/dvr=8, rpool=30, tank=30, ssdpool=30', 'Offsite',
     'Delete local snapshots older than DAYS: [host:]dataset-or-pool=DAYS, comma '
     'separated; the most specific match wins'),
    ('snapshot_names', str, r'\d{14}', 'Offsite',
     'Only snapshots whose name matches this regular expression are ever deleted'),
    ('change_script', str, '/root/bkp/changetape.py', 'Backup', 'changetape.py'),
    ('remote_tar', str, '/root/bkp/bkp-tape.py', 'Backup',
     'bkp-tape.py path on remote hosts'),
    ('bkp_script', str, '/root/bkp/bkp.py', 'Web', 'bkp.py, as the web service runs it'),
    ('tapepos_script', str, '/root/bkp/tapepos.py', 'Web',
     'tapepos.py (positions tapes for restores and appends)'),
    ('tapelabel_script', str, '/root/bkp/tapelabel.py', 'Web',
     'tapelabel.py (reads and writes tape labels)'),
    ('restore_script', str, '/root/bkp/restore.py', 'Web',
     'restore.py (restores files, builds catalogs from tape)'),
    ('offsite_script', str, '/root/bkp/offsite.py', 'Web',
     'offsite.py (snapshots and offsite copies)'),
    ('workdir', str, '/root/bkp', 'Web', 'Working directory for backups'),
    ('log_dir', str, '/var/lib/bkpweb/jobs/', 'Web', 'Job logs'),
    ('web_listen', str, '0.0.0.0', 'Web', 'Address to listen on (restart to apply)'),
    ('web_port', int, 8650, 'Web', 'Port (restart to apply)'),
    ('web_tls_cert', str, '', 'Web', 'TLS certificate file; blank for plain HTTP (restart)'),
    ('web_tls_key', str, '', 'Web', 'TLS key file (restart to apply)'),
    ('web_user', str, 'admin', 'Web', 'Login name'),
    ('web_password_hash', str, '', None, 'Set with bkpweb.py set-password'),
]
SETTING_TYPES = {k: t for k, t, *_ in SETTINGS}
SETTING_DEFAULTS = {k: d for k, _, d, *_ in SETTINGS}
DIR_KEYS = {'vol_dir', 'snar_dir', 'ssd_tmp', 'bkp_dir', 'lock_dir', 'log_dir',
            'restore_dir'}
HIDDEN_KEYS = {'web_password_hash'}

DEFAULT_DRIVES = {0: None, 1: '/dev/tape/by-id/scsi-90WT003871-nst'}
DEFAULT_HOSTS = {'local': '', 'dwarf': 'dwarf'}
METHODS = ('tar', 'zfs')
NAME_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,63}')
DATASET_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:/+-]{0,255}')

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS drives (
    number INTEGER PRIMARY KEY, device TEXT);
CREATE TABLE IF NOT EXISTS hosts (
    name TEXT PRIMARY KEY, ssh TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS fslists (
    name TEXT PRIMARY KEY, description TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS fslist_entries (
    fslist TEXT NOT NULL REFERENCES fslists(name)
        ON DELETE CASCADE ON UPDATE CASCADE,
    position INTEGER NOT NULL,
    host TEXT NOT NULL REFERENCES hosts(name) ON UPDATE CASCADE,
    dataset TEXT NOT NULL,
    method TEXT NOT NULL CHECK (method IN ('tar', 'zfs')),
    PRIMARY KEY (fslist, position));
CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, cron TEXT NOT NULL,
    enabled INTEGER NOT NULL, params TEXT NOT NULL,
    last_fired TEXT, last_job TEXT);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, created REAL NOT NULL, source TEXT NOT NULL,
    params TEXT NOT NULL, argv TEXT NOT NULL, drive INTEGER,
    status TEXT NOT NULL, started REAL, ended REAL, exit_code INTEGER,
    pid INTEGER, summary TEXT NOT NULL DEFAULT '',
    dataset TEXT NOT NULL DEFAULT '', tape TEXT NOT NULL DEFAULT '',
    index_file TEXT NOT NULL DEFAULT '', lines INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0, log_file TEXT);
CREATE INDEX IF NOT EXISTS jobs_by_created ON jobs(created);
CREATE INDEX IF NOT EXISTS jobs_by_status ON jobs(status);
CREATE TABLE IF NOT EXISTS tapes (
    barcode TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
    notes TEXT NOT NULL DEFAULT '', protected INTEGER NOT NULL DEFAULT 0,
    protect_until TEXT NOT NULL DEFAULT '', labelled TEXT NOT NULL DEFAULT '',
    label_name TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS tape_requests (
    drive INTEGER PRIMARY KEY, since REAL NOT NULL, pid INTEGER NOT NULL,
    host TEXT, snapshot TEXT, level TEXT, current_tape TEXT,
    reason TEXT NOT NULL, used TEXT NOT NULL DEFAULT '[]',
    answer TEXT, message TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS events (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL, at REAL NOT NULL, line TEXT NOT NULL,
    PRIMARY KEY (job_id, seq));
"""


class DBError(Exception):
    pass


class NoDatabase(DBError):
    pass


# --- Connections ------------------------------------------------------------


def connect(path=None, create=False):
    path = path or DB_PATH
    if not create and not os.path.exists(path):
        raise NoDatabase(f'no database at {path} (create it with: bkpdb.py init)')
    if create:
        os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    try:
        conn = sqlite3.connect(path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA foreign_keys = ON')
        conn.execute('PRAGMA journal_mode = WAL')
        conn.execute('PRAGMA busy_timeout = 30000')
        if create:
            os.chmod(path, 0o600)       # holds the web password hash
        version = conn.execute('PRAGMA user_version').fetchone()[0]
    except sqlite3.DatabaseError as e:
        raise DBError(f'cannot open database {path}: {e}')
    if version == 0 and not create:
        raise DBError(f'{path} is not initialised (run: bkpdb.py init)')
    if version > SCHEMA_VERSION:
        raise DBError(f'{path} is from a newer version (schema {version})')
    return conn


def init(path=None, import_legacy_files=True):
    """Create the database if needed. Returns (conn, created)."""
    path = path or DB_PATH
    created = not os.path.exists(path)
    conn = connect(path, create=True)
    with conn:
        conn.executescript(SCHEMA)
        conn.execute(f'PRAGMA user_version = {SCHEMA_VERSION}')
        for key, _, default, *_ in SETTINGS:
            conn.execute('INSERT OR IGNORE INTO settings VALUES (?, ?)',
                         (key, json.dumps(default)))
        if not conn.execute('SELECT 1 FROM drives').fetchone():
            conn.executemany('INSERT INTO drives VALUES (?, ?)',
                             DEFAULT_DRIVES.items())
        if not conn.execute('SELECT 1 FROM hosts').fetchone():
            conn.executemany('INSERT INTO hosts VALUES (?, ?)',
                             DEFAULT_HOSTS.items())
    if created and import_legacy_files:
        import_legacy(conn)
    return conn, created


# --- Settings ---------------------------------------------------------------


def coerce(key, value):
    """Convert `value` (maybe a string from a form or the CLI) for `key`."""
    if key not in SETTING_TYPES:
        raise DBError(f'unknown setting {key!r}')
    kind = SETTING_TYPES[key]
    if kind is int:
        try:
            value = int(value)
        except (TypeError, ValueError):
            raise DBError(f'{key} must be a whole number')
        if value < 0:
            raise DBError(f'{key} must not be negative')
    else:
        value = '' if value is None else str(value).strip()
        if '\n' in value:
            raise DBError(f'{key} must be one line')
        if key in DIR_KEYS:
            if not value.startswith('/'):
                raise DBError(f'{key} must be an absolute path')
            value = value.rstrip('/') + '/'
    return value


def settings(conn):
    out = dict(SETTING_DEFAULTS)
    for row in conn.execute('SELECT key, value FROM settings'):
        if row['key'] in SETTING_TYPES:
            out[row['key']] = json.loads(row['value'])
    return out


def set_setting(conn, key, value):
    value = coerce(key, value)
    with conn:
        conn.execute('INSERT OR REPLACE INTO settings VALUES (?, ?)',
                     (key, json.dumps(value)))
    return value


# --- Drives and hosts -------------------------------------------------------


def drives(conn):
    return {r['number']: r['device'] or None
            for r in conn.execute('SELECT * FROM drives ORDER BY number')}


def set_drive(conn, number, device):
    try:
        number = int(number)
    except (TypeError, ValueError):
        raise DBError('drive number must be a whole number')
    if not 0 <= number <= 99:
        raise DBError('drive number must be 0-99')
    device = (device or '').strip()
    if device.lower() in ('', 'none'):
        device = None
    elif not device.startswith('/'):
        raise DBError('drive device must be an absolute path')
    with conn:
        conn.execute('INSERT OR REPLACE INTO drives VALUES (?, ?)',
                     (number, device))


def delete_drive(conn, number):
    with conn:
        conn.execute('DELETE FROM drives WHERE number = ?', (int(number),))


def hosts(conn):
    """{name: ssh destination, or None for this machine}"""
    return {r['name']: r['ssh'] or None
            for r in conn.execute('SELECT * FROM hosts ORDER BY name')}


def set_host(conn, name, ssh):
    if not NAME_RE.fullmatch(name or ''):
        raise DBError('host name: letters, digits, _ . - (max 64)')
    ssh = (ssh or '').strip()
    if ssh.lower() == 'local':
        ssh = ''
    if ssh and not re.fullmatch(r'[A-Za-z0-9_.@:-]+', ssh):
        raise DBError('ssh destination: e.g. dwarf or root@dwarf')
    with conn:
        conn.execute('INSERT OR REPLACE INTO hosts VALUES (?, ?)', (name, ssh))


def delete_host(conn, name):
    used = conn.execute('SELECT DISTINCT fslist FROM fslist_entries '
                        'WHERE host = ?', (name,)).fetchall()
    if used:
        raise DBError(f'host {name} is used by dataset list(s): '
                      + ', '.join(r[0] for r in used))
    with conn:
        conn.execute('DELETE FROM hosts WHERE name = ?', (name,))


# --- Dataset lists ----------------------------------------------------------


def fslists(conn):
    """[(name, description, number of entries)]"""
    return [(r['name'], r['description'], r['n']) for r in conn.execute(
        'SELECT f.name, f.description, COUNT(e.position) AS n FROM fslists f '
        'LEFT JOIN fslist_entries e ON e.fslist = f.name '
        'GROUP BY f.name ORDER BY f.name')]


def fslist_exists(conn, name):
    return conn.execute('SELECT 1 FROM fslists WHERE name = ?',
                        (name,)).fetchone() is not None


def fslist(conn, name):
    """[(host, dataset, method)] in order; DBError if there's no such list."""
    if not fslist_exists(conn, name):
        raise DBError(f'no dataset list named {name!r}')
    return [(r['host'], r['dataset'], r['method']) for r in conn.execute(
        'SELECT host, dataset, method FROM fslist_entries WHERE fslist = ? '
        'ORDER BY position', (name,))]


def fslist_description(conn, name):
    r = conn.execute('SELECT description FROM fslists WHERE name = ?',
                     (name,)).fetchone()
    return r['description'] if r else ''


def parse_fslist(text, known_hosts=None):
    """Parse host:dataset:method lines. Returns entries; raises DBError
    listing every bad line."""
    entries, errors = [], []
    for n, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        parts = line.split(':')
        if len(parts) != 3:
            errors.append(f'line {n}: expected host:dataset:method, got {line!r}')
            continue
        host, dataset, method = (p.strip() for p in parts)
        if known_hosts is not None and host not in known_hosts:
            errors.append(f'line {n}: unknown host {host!r}')
        if not DATASET_RE.fullmatch(dataset) or '@' in dataset:
            errors.append(f'line {n}: bad dataset name {dataset!r}')
        if method not in METHODS:
            errors.append(f"line {n}: method must be 'tar' or 'zfs', got {method!r}")
        if (host, dataset) in [(h, d) for h, d, _ in entries]:
            errors.append(f'line {n}: {host}:{dataset} is listed twice')
        entries.append((host, dataset, method))
    if errors:
        raise DBError('\n'.join(errors))
    return entries


def format_fslist(entries):
    return ''.join(f'{h}:{d}:{m}\n' for h, d, m in entries)


def save_fslist(conn, name, entries, description='', old_name=None):
    if not NAME_RE.fullmatch(name or ''):
        raise DBError('list name: letters, digits, _ . - (max 64)')
    known = hosts(conn)
    for host, _, _ in entries:
        if host not in known:
            raise DBError(f'unknown host {host!r}; add it under Hosts first')
    with conn:
        if old_name and old_name != name:
            if fslist_exists(conn, name):
                raise DBError(f'a list named {name!r} already exists')
            conn.execute('UPDATE fslists SET name = ? WHERE name = ?',
                         (name, old_name))
            s = settings(conn)
            if s['default_fslist'] == old_name:
                conn.execute('INSERT OR REPLACE INTO settings VALUES (?, ?)',
                             ('default_fslist', json.dumps(name)))
            _rename_list_in_schedules(conn, old_name, name)
        conn.execute('INSERT INTO fslists VALUES (?, ?) ON CONFLICT(name) '
                     'DO UPDATE SET description = excluded.description',
                     (name, description.strip()[:200]))
        conn.execute('DELETE FROM fslist_entries WHERE fslist = ?', (name,))
        conn.executemany('INSERT INTO fslist_entries VALUES (?, ?, ?, ?, ?)',
                         [(name, i, h, d, m)
                          for i, (h, d, m) in enumerate(entries)])


def _rename_list_in_schedules(conn, old, new):
    for r in conn.execute('SELECT id, params FROM schedules').fetchall():
        p = json.loads(r['params'])
        if p.get('fslist') == old:
            p['fslist'] = new
            conn.execute('UPDATE schedules SET params = ? WHERE id = ?',
                         (json.dumps(p), r['id']))


def delete_fslist(conn, name):
    if settings(conn)['default_fslist'] == name:
        raise DBError(f'{name!r} is the default list; choose another default first')
    users = [r['name'] for r in conn.execute('SELECT name, params FROM schedules')
             if json.loads(r['params']).get('fslist') == name]
    if users:
        raise DBError(f'{name!r} is used by schedule(s): ' + ', '.join(users))
    with conn:
        conn.execute('DELETE FROM fslists WHERE name = ?', (name,))


# --- Tapes: names, notes, protection --------------------------------------
#
# A protected tape is never written from its beginning (appending with
# --eod is still allowed). Protection can end on a date (protect_until,
# YYYY-MM-DD: protected through that day).

BARCODE_RE = re.compile(r'[A-Za-z0-9]{1,32}')


def tapes(conn):
    try:
        return {r['barcode']: dict(r) for r in
                conn.execute('SELECT * FROM tapes ORDER BY barcode')}
    except sqlite3.OperationalError:          # table not created yet
        return {}


def tape(conn, barcode):
    return tapes(conn).get(barcode)


def protection(info, today=None):
    """Why the tape is protected, or None."""
    if not info or not info.get('protected'):
        return None
    until = info.get('protect_until') or ''
    today = today or time.strftime('%Y-%m-%d')
    if until and until < today:
        return None
    name = f" ({info['name']})" if info.get('name') else ''
    return (f"{info['barcode']}{name} is protected"
            + (f' until {until}' if until else ''))


def save_tape(conn, barcode, name=None, notes=None, protected=None,
              protect_until=None):
    if not BARCODE_RE.fullmatch(barcode or ''):
        raise DBError('barcode: letters and digits')
    if protect_until:
        try:
            time.strptime(protect_until, '%Y-%m-%d')
        except ValueError:
            raise DBError('protect until: a date like 2027-06-30')
    for label, value in (('name', name), ('notes', notes)):
        if value is not None and ('\n' in value and label == 'name' or len(value) > 2000):
            raise DBError(f'{label}: too long, or more than one line')
    cur = tape(conn, barcode) or {'name': '', 'notes': '', 'protected': 0,
                                  'protect_until': '', 'labelled': '',
                                  'label_name': ''}
    row = (barcode,
           cur['name'] if name is None else name.strip()[:100],
           cur['notes'] if notes is None else notes.strip(),
           cur['protected'] if protected is None else int(bool(protected)),
           cur['protect_until'] if protect_until is None else protect_until,
           cur['labelled'], cur['label_name'])
    with conn:
        conn.execute('INSERT OR REPLACE INTO tapes VALUES (?, ?, ?, ?, ?, ?, ?)', row)


def set_labelled(conn, barcode, when, label_name):
    save_tape(conn, barcode)                        # make sure the row exists
    with conn:
        conn.execute('UPDATE tapes SET labelled = ?, label_name = ? '
                     'WHERE barcode = ?', (when, label_name, barcode))


# --- Tape requests (a backup that ran out of tapes) -------------------------
#
# changetape.py adds a row and waits; the web interface (or `bkpdb.py tape`)
# sets `answer` to a tape barcode, or 'abort'. changetape.py loads the tape,
# or reports a problem in `message` and keeps waiting, and removes the row
# when it's done.


def ensure_schema(conn):
    """Add tables from newer versions to an older database."""
    with conn:
        conn.executescript(SCHEMA)
        conn.execute(f'PRAGMA user_version = {SCHEMA_VERSION}')


def put_request(conn, drive, pid, host, snapshot, level, current, reason, used):
    with conn:
        conn.execute('INSERT OR REPLACE INTO tape_requests (drive, since, pid, host, '
                     'snapshot, level, current_tape, reason, used) VALUES '
                     '(?, ?, ?, ?, ?, ?, ?, ?, ?)',
                     (drive, time.time(), pid, host, snapshot, level, current,
                      reason, json.dumps(sorted(used))))


def requests(conn):
    """Open tape requests whose process is still alive, by drive. Rows left
    by a process that died are removed."""
    out = {}
    try:
        rows = conn.execute('SELECT * FROM tape_requests').fetchall()
    except sqlite3.OperationalError:          # table not created yet
        return out
    for r in rows:
        try:
            os.kill(r['pid'], 0)
        except ProcessLookupError:
            with conn:
                conn.execute('DELETE FROM tape_requests WHERE drive = ? AND pid = ?',
                             (r['drive'], r['pid']))
            continue
        except PermissionError:
            pass
        d = dict(r)
        d['used'] = json.loads(d['used'])
        out[d['drive']] = d
    return out


def answer_request(conn, drive, answer):
    answer = (answer or '').strip()
    if answer != 'abort' and not re.fullmatch(r'[A-Za-z0-9]{1,32}', answer):
        raise DBError('give a tape barcode, or abort')
    req = requests(conn).get(int(drive))
    if not req:
        raise DBError(f'drive {drive} is not waiting for a tape')
    if answer in req['used']:
        raise DBError(f'{answer} already holds part of this backup')
    with conn:
        conn.execute("UPDATE tape_requests SET answer = ?, message = '' "
                     "WHERE drive = ?", (answer, int(drive)))


def request_problem(conn, drive, message):
    with conn:
        conn.execute('UPDATE tape_requests SET answer = NULL, message = ? '
                     'WHERE drive = ?', (message, drive))


def clear_request(conn, drive, pid):
    with conn:
        conn.execute('DELETE FROM tape_requests WHERE drive = ? AND pid = ?',
                     (drive, pid))


# --- Config as the backup scripts use it ------------------------------------


def config(path=None):
    """Settings plus 'drives' and 'hosts', for bkp.py / changetape.py.
    Raises NoDatabase if there is no database file."""
    conn = connect(path)
    try:
        cfg = settings(conn)
        cfg['drives'] = drives(conn)
        cfg['hosts'] = hosts(conn)
        return cfg
    finally:
        conn.close()


def defaults():
    cfg = dict(SETTING_DEFAULTS)
    cfg['drives'] = dict(DEFAULT_DRIVES)
    cfg['hosts'] = {k: v or None for k, v in DEFAULT_HOSTS.items()}
    return cfg


# --- Export / import --------------------------------------------------------


def export(conn):
    return {
        'format': 'bkpdb-export', 'version': SCHEMA_VERSION,
        'exported': time.strftime('%Y-%m-%d %H:%M:%S'),
        'settings': {k: v for k, v in settings(conn).items()
                     if k not in HIDDEN_KEYS},          # no password hash
        'drives': {str(k): v for k, v in drives(conn).items()},
        'hosts': {k: v or '' for k, v in hosts(conn).items()},
        'fslists': {name: {'description': desc,
                           'entries': [list(e) for e in fslist(conn, name)]}
                    for name, desc, _ in fslists(conn)},
        'tapes': list(tapes(conn).values()),
        'schedules': [dict(r) | {'params': json.loads(r['params']),
                                 'enabled': bool(r['enabled'])}
                      for r in conn.execute('SELECT * FROM schedules')],
    }


def import_export(conn, data):
    if data.get('format') != 'bkpdb-export':
        raise DBError('not a bkpdb export file')
    # Check everything before replacing anything.
    for key, value in data.get('settings', {}).items():
        if key in SETTING_TYPES:
            coerce(key, value)
    for number, device in data.get('drives', {}).items():
        if not str(number).isdigit() or (device and not str(device).startswith('/')):
            raise DBError(f'bad drive {number}: {device}')
    new_hosts = data.get('hosts', {})
    for name in new_hosts:
        if not NAME_RE.fullmatch(name):
            raise DBError(f'bad host name {name!r}')
    for name, lst in data.get('fslists', {}).items():
        if not NAME_RE.fullmatch(name):
            raise DBError(f'bad list name {name!r}')
        try:
            parse_fslist(format_fslist(lst['entries']), set(new_hosts))
        except DBError as e:
            raise DBError(f'list {name}: {e}')
    for s in data.get('schedules', []):
        for k in ('id', 'name', 'cron', 'enabled', 'params'):
            if k not in s:
                raise DBError(f'schedule without {k!r}')
    with conn:
        for key, value in data.get('settings', {}).items():
            if key in SETTING_TYPES:
                conn.execute('INSERT OR REPLACE INTO settings VALUES (?, ?)',
                             (key, json.dumps(coerce(key, value))))
        conn.execute('DELETE FROM fslist_entries')
        conn.execute('DELETE FROM fslists')
        conn.execute('DELETE FROM drives')
        conn.execute('DELETE FROM hosts')
        conn.execute('DELETE FROM schedules')
    for number, device in data.get('drives', {}).items():
        set_drive(conn, number, device)
    for name, ssh in data.get('hosts', {}).items():
        set_host(conn, name, ssh)
    for name, lst in data.get('fslists', {}).items():
        save_fslist(conn, name, [tuple(e) for e in lst['entries']],
                    lst.get('description', ''))
    with conn:
        if 'tapes' in data:
            conn.execute('DELETE FROM tapes')
        for t in data.get('tapes', []):
            conn.execute('INSERT OR REPLACE INTO tapes VALUES (?, ?, ?, ?, ?, ?, ?)',
                         (t['barcode'], t.get('name', ''), t.get('notes', ''),
                          int(t.get('protected', 0)), t.get('protect_until', ''),
                          t.get('labelled', ''), t.get('label_name', '')))
        for s in data.get('schedules', []):
            conn.execute('INSERT INTO schedules VALUES (?, ?, ?, ?, ?, ?, ?)',
                         (s['id'], s['name'], s['cron'], int(s['enabled']),
                          json.dumps(s['params']), s.get('last_fired'),
                          s.get('last_job')))


# --- Importing the old files -----------------------------------------------

LEGACY_WEB_CONFIG = os.environ.get('BKPWEB_CONFIG', '/etc/bkpweb.json')
LEGACY_FSLIST_DIR = '/root/bkp'
LEGACY_STATE_DIR = '/var/lib/bkpweb'


def import_legacy(conn, web_config=None, fslist_dir=None, state_dir=None,
                  report=print):
    """Bring in the pre-database files, if they exist. Leaves them in place."""
    web_config = web_config or LEGACY_WEB_CONFIG
    fslist_dir = fslist_dir or LEGACY_FSLIST_DIR
    state_dir = state_dir or LEGACY_STATE_DIR

    old = {}
    if os.path.exists(web_config):
        with open(web_config) as f:
            old = json.load(f)
        mapping = {'listen': 'web_listen', 'port': 'web_port', 'user': 'web_user',
                   'password_hash': 'web_password_hash', 'tls_cert': 'web_tls_cert',
                   'tls_key': 'web_tls_key', 'bkp_script': 'bkp_script',
                   'workdir': 'workdir', 'vol_dir': 'vol_dir', 'lock_dir': 'lock_dir',
                   'mtx': 'mtx', 'changer': 'tape_changer',
                   'default_drive': 'default_drive'}
        for old_key, key in mapping.items():
            if old.get(old_key) not in (None, ''):
                set_setting(conn, key, old[old_key])
        fslist_dir = old.get('fslist_dir') or fslist_dir
        state_dir = old.get('state_dir') or state_dir
        if old.get('fslist_default'):
            set_setting(conn, 'default_fslist', _list_name(old['fslist_default']))
        for d in old.get('drives', []):
            if int(d) not in drives(conn):
                set_drive(conn, d, None)
        report(f'imported settings from {web_config}')

    path_to_name = {}
    for path in sorted(glob.glob(os.path.join(fslist_dir, '*.txt'))):
        with open(path) as f:
            text = f.read()
        try:
            entries = parse_fslist(text)
        except DBError:
            continue                     # not a dataset list
        if not entries:
            continue
        for host in {h for h, _, _ in entries} - set(hosts(conn)):
            set_host(conn, host, host)   # unknown host: assume ssh name = host
            report(f'  added host {host} (ssh {host}); check it under Hosts')
        name = _list_name(path)
        save_fslist(conn, name, entries, f'imported from {path}')
        path_to_name[path] = name
        report(f'imported dataset list {name!r} from {path} ({len(entries)} datasets)')
    if path_to_name and not fslist_exists(conn, settings(conn)['default_fslist']):
        set_setting(conn, 'default_fslist', sorted(path_to_name.values())[0])

    jobs_dir = os.path.join(state_dir, 'jobs')
    set_setting(conn, 'log_dir', jobs_dir)
    sched_file = os.path.join(state_dir, 'schedules.json')
    if os.path.exists(sched_file):
        with open(sched_file) as f:
            items = json.load(f)
        with conn:
            for s in items:
                p = dict(s['params'])
                p['fslist'] = path_to_name.get(p.get('fslist'),
                                               _list_name(p.get('fslist', '')))
                conn.execute('INSERT OR REPLACE INTO schedules VALUES '
                             '(?, ?, ?, ?, ?, ?, ?)',
                             (s['id'], s['name'], s['cron'], int(s['enabled']),
                              json.dumps(p), s.get('last_fired'), s.get('last_job')))
        report(f'imported {len(items)} schedule(s) from {sched_file}')

    n = 0
    for path in glob.glob(os.path.join(jobs_dir, '*.json')):
        try:
            with open(path) as f:
                j = json.load(f)
        except (OSError, ValueError):
            continue
        status = 'interrupted' if j['status'] in ('running', 'queued') else j['status']
        if j.get('params', {}).get('fslist') in path_to_name:     # file -> list name
            j['params']['fslist'] = path_to_name[j['params']['fslist']]
        with conn:
            conn.execute(
                'INSERT OR IGNORE INTO jobs (id, created, source, params, argv, drive,'
                ' status, started, ended, exit_code, pid, summary, dataset, tape,'
                ' index_file, lines, log_file)'
                ' VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (j['id'], j['created'], j.get('source', ''), json.dumps(j['params']),
                 json.dumps(j['argv']), j.get('drive'), status, j.get('started'),
                 j.get('ended'), j.get('exit_code'), j.get('pid'),
                 j.get('summary') or '', j.get('dataset') or '', j.get('tape') or '',
                 j.get('index_file') or '', j.get('lines') or 0,
                 os.path.join(jobs_dir, j['id'] + '.log')))
            for i, ev in enumerate(j.get('events', [])):
                ev = re.sub(r'^\d\d:\d\d:\d\d ', '', ev)  # old files kept a time
                conn.execute('INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?)',
                             (j['id'], i, j.get('started') or j['created'], ev))
        n += 1
    if n:
        report(f'imported {n} job(s) from {jobs_dir} (logs stay there)')


def _list_name(path):
    name = os.path.basename(path or '')
    name = name[:-4] if name.endswith('.txt') else name
    name = re.sub(r'[^A-Za-z0-9_.-]', '-', name).strip('-.') or 'default'
    return name[:64]


# --- Command line -----------------------------------------------------------


def _show(conn):
    s = settings(conn)
    print(f'Database: {DB_PATH}\n')
    group = None
    for key, _, _, grp, desc in SETTINGS:
        if grp is None:
            continue
        if grp != group:
            print(f'[{grp}]')
            group = grp
        print(f'  {key:22} {s[key]!s:50}  # {desc}')
    print('  web password          ' + ('set' if s['web_password_hash'] else 'NOT SET'))
    print('\n[Drives]')
    for n, dev in drives(conn).items():
        print(f'  {n}: {dev or "(no device set)"}')
    print('\n[Hosts]')
    for name, ssh in hosts(conn).items():
        print(f'  {name}: {"this machine" if not ssh else "ssh " + ssh}')
    print('\n[Dataset lists]')
    for name, desc, count in fslists(conn):
        default = '  (default)' if name == s['default_fslist'] else ''
        print(f'  {name}: {count} dataset(s){default}  {desc}')


def main(argv):
    args = argv[1:]
    if not args or args[0] in ('-h', '--help'):
        print(__doc__.strip())
        return 0 if args else 2
    cmd, rest = args[0], args[1:]
    if cmd == 'init':
        conn, created = init(import_legacy_files='--no-import' not in rest)
        print(('Created ' if created else 'Already exists: ') + DB_PATH)
        return 0
    conn = connect()
    if cmd == 'show':
        _show(conn)
    elif cmd == 'get' and len(rest) == 1:
        if rest[0] in HIDDEN_KEYS:
            raise DBError(f'{rest[0]} is not shown')
        print(settings(conn)[rest[0]] if rest[0] in SETTING_TYPES else
              _fail(f'unknown setting {rest[0]!r}'))
    elif cmd == 'set' and len(rest) == 2:
        if rest[0] in HIDDEN_KEYS:
            raise DBError(f'use bkpweb.py set-password for {rest[0]}')
        print(f'{rest[0]} = {set_setting(conn, *rest)}')
    elif cmd == 'drive' and len(rest) == 2:
        if rest[1] == '--delete':
            delete_drive(conn, rest[0])
        else:
            set_drive(conn, rest[0], rest[1])
        _show_drives(conn)
    elif cmd == 'host' and len(rest) == 2:
        if rest[1] == '--delete':
            delete_host(conn, rest[0])
        else:
            set_host(conn, rest[0], rest[1])
        for name, ssh in hosts(conn).items():
            print(f'{name}: {"this machine" if not ssh else "ssh " + ssh}')
    elif cmd == 'list' and not rest:
        for name, desc, count in fslists(conn):
            print(f'{name}\t{count}\t{desc}')
    elif cmd == 'list' and rest[0] == 'show' and len(rest) == 2:
        sys.stdout.write(format_fslist(fslist(conn, rest[1])))
    elif cmd == 'list' and rest[0] == 'import' and len(rest) == 3:
        with open(rest[2]) as f:
            entries = parse_fslist(f.read(), hosts(conn))
        save_fslist(conn, rest[1], entries, f'imported from {rest[2]}')
        print(f'{rest[1]}: {len(entries)} dataset(s)')
    elif cmd == 'list' and rest[0] == 'delete' and len(rest) == 2:
        delete_fslist(conn, rest[1])
    elif cmd == 'tapes' and not rest:
        for bc, t in tapes(conn).items():
            prot = protection(t) or ''
            label = f"label written {t['labelled'][:10]}" if t['labelled'] else ''
            print(f"{bc}\t{t['name']}\t{'PROTECTED' if prot else ''}"
                  f"{' until ' + t['protect_until'] if prot and t['protect_until'] else ''}"
                  f"\t{label}\t{t['notes']}")
    elif cmd == 'tapes' and len(rest) >= 2 and rest[0] == 'set':
        kw = {}
        for item in rest[2:]:
            key, sep, value = item.partition('=')
            if not sep or key not in ('name', 'notes', 'protect', 'until'):
                raise DBError(f'expected name=, notes=, protect= or until=, got {item!r}')
            if key == 'protect':
                if value not in ('yes', 'no'):
                    raise DBError('protect=yes or protect=no')
                kw['protected'] = value == 'yes'
            elif key == 'until':
                kw['protect_until'] = '' if value in ('', 'none') else value
            else:
                kw[key] = value
        save_tape(conn, rest[1], **kw)
        t = tape(conn, rest[1])
        print(f"{rest[1]}: name={t['name']!r} protected={protection(t) is not None}"
              f"{' until ' + t['protect_until'] if t['protect_until'] else ''}")
    elif cmd == 'requests' and not rest:
        reqs = requests(conn)
        if not reqs:
            print('No backup is waiting for a tape.')
        for d, r in sorted(reqs.items()):
            waited = int(time.time() - r['since']) // 60
            print(f'drive {d}: {r["host"]}:{r["snapshot"]} ({r["level"]}) waiting '
                  f'{waited} min: {r["reason"]}')
            print(f'  tapes already used by this backup: {", ".join(r["used"])}')
            if r['message']:
                print(f'  last answer: {r["message"]}')
    elif cmd == 'tape' and len(rest) == 2:
        answer_request(conn, rest[0], rest[1])
        print(f'drive {rest[0]}: answered {rest[1]}')
    elif cmd == 'export' and len(rest) <= 1:
        text = json.dumps(export(conn), indent=2) + '\n'
        if rest:
            fd = os.open(rest[0], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, 'w') as f:
                f.write(text)
        else:
            sys.stdout.write(text)
    elif cmd == 'import' and len(rest) == 1:
        with open(rest[0]) as f:
            import_export(conn, json.load(f))
        print(f'Imported {rest[0]}')
    else:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    return 0


def _show_drives(conn):
    for n, dev in drives(conn).items():
        print(f'{n}: {dev or "(no device set)"}')


def _fail(msg):
    raise DBError(msg)


if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv))
    except (DBError, OSError, ValueError) as e:
        print(f'bkpdb: {e}', file=sys.stderr)
        sys.exit(1)
