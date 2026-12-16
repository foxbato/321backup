#!/usr/bin/python3
"""offsite: daily ZFS snapshots and the offsite copy (replaces
bkp-zfs-offsite.sh).

  offsite.py run          everything, in this order:
                            1. snapshot every dataset in the offsite and
                               snapshot lists (one timestamp for all)
                            2. open the offsite disk (iSCSI login, LUKS,
                               zpool import -N), send each offsite dataset
                               (zfs send -i), run the extra command, delete
                               old snapshots on the offsite pool, close it
                            3. delete old local snapshots
                          --no-snapshot / --no-send / --no-prune skip a step;
                          --dry-run shows what step 3 and the offsite pool
                          clean-up would delete without deleting
  offsite.py snapshot     step 1 only
  offsite.py send [HOST:DATASET...] [--full]
                          step 2 only (all offsite datasets, or the ones
                          named). --full sends the whole newest snapshot, for
                          a dataset that is not on the offsite pool yet
  offsite.py prune [--dry-run]   step 3 only
  offsite.py status       newest local snapshot and last offsite copy of each
                          dataset (from the database: the pool stays closed)
  offsite.py open | close open the offsite pool to look at it, close it again
  offsite.py import [--bkpfs FILE] [--snpfs FILE] [--also DATASET...]
                          make the 'offsite' and 'snapshots' dataset lists
                          from an older script's bkpfs.txt / snpfs.txt (one
                          dataset per word); --also adds datasets to the
                          snapshot list

Settings (Offsite group on the web Settings page, or bkpdb.py set) hold the
device, key, pool, iSCSI commands and retention; the datasets are the dataset
lists named by offsite_fslist and snapshot_fslist (host:dataset:method, the
method is ignored). Datasets on other hosts are snapshotted and sent over ssh.

Snapshots are only ever deleted when they are older than their retention,
their name matches snapshot_names (by default the 14-digit timestamps this
makes), and none of these keep them:
  * the newest snapshot of a dataset is always kept;
  * the last snapshot sent offsite (the base of the next zfs send -i);
  * the newest snapshot with a full tape backup (the base of differentials);
  * zfs holds (zfs destroy refuses).
"""

import argparse
import fcntl
import json
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bkpdb  # noqa: E402

CFG = {}
MAPPER_DIR = os.environ.get('BKP_MAPPER_DIR', '/dev/mapper')
STATE_SQL = """CREATE TABLE IF NOT EXISTS offsite_state (
    host TEXT NOT NULL, dataset TEXT NOT NULL, snapshot TEXT NOT NULL,
    target TEXT NOT NULL, sent REAL NOT NULL, bytes INTEGER,
    PRIMARY KEY (host, dataset))"""


class OffsiteError(Exception):
    pass


def say(msg):
    print(msg, flush=True)


def configure():
    global CFG
    try:
        CFG = bkpdb.config()
    except bkpdb.DBError as err:
        raise OffsiteError(str(err))


# --- commands ---------------------------------------------------------------


def on_host(host, args):
    remote = CFG['hosts'].get(host)
    if host not in CFG['hosts']:
        raise OffsiteError(f'unknown host {host!r} (add it under Hosts)')
    return ['ssh', remote, shlex.join(args)] if remote else list(args)


def run(args, check=True, input=None):
    """Run a command; return stdout lines. OffsiteError on failure."""
    try:
        r = subprocess.run(args, capture_output=True, text=True, input=input)
    except FileNotFoundError:
        raise OffsiteError(f'command not found: {args[0]}')
    if check and r.returncode != 0:
        raise OffsiteError(f'{shlex.join(args)}: '
                           f'{r.stderr.strip() or "exit status " + str(r.returncode)}')
    return r.stdout.splitlines()


def shell_words(setting):
    cmd = (CFG.get(setting) or '').strip()
    return shlex.split(cmd) if cmd else None


def lock():
    """One offsite run at a time; the web service reads who holds it."""
    os.makedirs(CFG['lock_dir'], exist_ok=True)
    f = open(os.path.join(CFG['lock_dir'], 'bkp-offsite.lock'), 'a+')
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        f.seek(0)
        raise OffsiteError(f'another offsite run is going on ({f.read().strip()})')
    f.seek(0)
    f.truncate()
    f.write(f'pid {os.getpid()}: {shlex.join(sys.argv)}\n')
    f.flush()
    return f


# --- datasets and snapshots -------------------------------------------------


def dataset_list(setting):
    name = CFG[setting]
    conn = bkpdb.connect()
    try:
        if not bkpdb.fslist_exists(conn, name):
            print(f'Note: dataset list {name!r} ({setting}) does not exist', file=sys.stderr)
            return []
        return [(h, d) for h, d, _ in bkpdb.fslist(conn, name)]
    finally:
        conn.close()


def snapshots(host, datasets=None, recursive=False):
    """{dataset: [(snapshot name, creation)] oldest first} on `host`."""
    args = ['zfs', 'list', '-H', '-p', '-t', 'snapshot', '-o', 'name,creation',
            '-s', 'creation']
    if datasets:
        args += (['-r'] if recursive else ['-d', '1']) + list(datasets)
    out = {}
    for line in run(on_host(host, args)):
        name, _, created = line.partition('\t')
        ds, _, snap = name.partition('@')
        out.setdefault(ds, []).append((snap, int(created or 0)))
    return out


def exists(host, dataset):
    r = subprocess.run(on_host(host, ['zfs', 'list', '-H', '-o', 'name', dataset]),
                       capture_output=True, text=True)
    return r.returncode == 0


def take_snapshots(stamp):
    """Step 1. Returns the number that failed."""
    seen, failed = [], 0
    for host, ds in dataset_list('snapshot_fslist') + dataset_list('offsite_fslist'):
        if (host, ds) in seen:
            continue
        seen.append((host, ds))
        try:
            run(on_host(host, ['zfs', 'snapshot', f'{ds}@{stamp}']))
            say(f'Offsite: snapshot {host}:{ds}@{stamp}')
        except OffsiteError as err:
            failed += 1
            say(f'ERROR: snapshot {host}:{ds}@{stamp}: {err}')
    return failed


# --- the offsite disk -------------------------------------------------------


class OffsiteDisk:
    """Opens the disk, LUKS mapping and pool as needed; closes what it
    opened (or everything, with close_all)."""

    def __init__(self, close_all=False):
        self.close_all = close_all
        self.opened = []

    def __enter__(self):
        dev = CFG['offsite_device']
        if not os.path.exists(dev):
            login = shell_words('offsite_login')
            if not login:
                raise OffsiteError(f'offsite disk {dev} not found')
            say(f'Offsite: disk not present, logging in: {shlex.join(login)}')
            run(login, check=False)
            self.opened.append('login')
            for _ in range(30):
                if os.path.exists(dev):
                    break
                time.sleep(1)
            else:
                raise OffsiteError(f'offsite disk {dev} not found after the iSCSI login')
        mapper = os.path.join(MAPPER_DIR, CFG['offsite_mapper'])
        if not os.path.exists(mapper):
            say(f'Offsite: opening {dev} as {mapper}')
            run(['cryptsetup', 'luksOpen', dev, CFG['offsite_mapper'],
                 '--key-file', CFG['offsite_key']])
            self.opened.append('luks')
        pool = CFG['offsite_pool']
        if pool not in run(['zpool', 'list', '-H', '-o', 'name']):
            say(f'Offsite: importing pool {pool} (not mounted)')
            run(['zpool', 'import', '-N', pool])
            self.opened.append('pool')
        else:
            say(f'Offsite: pool {pool} was already imported')
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def close(self):
        pool, mapper = CFG['offsite_pool'], CFG['offsite_mapper']
        if 'pool' in self.opened or self.close_all:
            if not export_pool(pool):
                say(f'ERROR: could not export pool {pool}: leaving the disk open')
                return
        if 'luks' in self.opened or (self.close_all and
                                      os.path.exists(os.path.join(MAPPER_DIR, mapper))):
            try:
                run(['cryptsetup', 'luksClose', mapper])
                say(f'Offsite: closed /dev/mapper/{mapper}')
            except OffsiteError as err:
                say(f'ERROR: {err}')
                return
        logout = shell_words('offsite_logout')
        if logout and ('login' in self.opened or self.close_all):
            r = subprocess.run(logout, capture_output=True, text=True)
            say(f'Offsite: {shlex.join(logout)}'
                + ('' if r.returncode == 0 else f' failed: {r.stderr.strip()}'))
        self.opened = []


def export_pool(pool):
    """zpool export, retrying while busy, then -f. True if exported."""
    if pool not in run(['zpool', 'list', '-H', '-o', 'name'], check=False):
        return True
    deadline = time.monotonic() + CFG['offsite_export_wait']
    while True:
        r = subprocess.run(['zpool', 'export', pool], capture_output=True, text=True)
        if r.returncode == 0:
            say(f'Offsite: exported pool {pool}')
            return True
        if time.monotonic() >= deadline:
            break
        time.sleep(10)
    say(f'Offsite: pool {pool} still busy ({r.stderr.strip()}): forcing the export')
    r = subprocess.run(['zpool', 'export', '-f', pool], capture_output=True, text=True)
    if r.returncode == 0:
        say(f'Offsite: exported pool {pool}')
        return True
    say(f'ERROR: zpool export -f {pool}: {r.stderr.strip()}')
    return False


# --- sending ----------------------------------------------------------------


def target_for(host, dataset):
    name = socket.gethostname().split('.')[0] if not CFG['hosts'].get(host) else host
    return CFG['offsite_target'].format(pool=CFG['offsite_pool'], host=name,
                                        dataset=dataset)


def fmt_bytes(n):
    for unit in ('B', 'kB', 'MB', 'GB', 'TB'):
        if n < 1000 or unit == 'TB':
            return f'{n:.0f} {unit}' if unit == 'B' else f'{n:.1f} {unit}'
        n /= 1000


def pipe(send, recv):
    """send | recv, counting the bytes. Returns the byte count."""
    src = subprocess.Popen(send, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    dst = subprocess.Popen(recv, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
    total, started, shown = 0, time.monotonic(), time.monotonic()
    try:
        while True:
            chunk = src.stdout.read1(1 << 20)
            if not chunk:
                break
            dst.stdin.write(chunk)
            total += len(chunk)
            if time.monotonic() - shown >= 60:
                shown = time.monotonic()
                say(f'  {fmt_bytes(total)} so far '
                    f'({fmt_bytes(total / (shown - started))}/s)')
    except BrokenPipeError:
        pass
    finally:
        try:
            dst.stdin.close()
        except BrokenPipeError:
            pass
    src_err = src.stderr.read().decode(errors='replace').strip()
    dst_err = dst.stderr.read().decode(errors='replace').strip()
    rs, rd = src.wait(), dst.wait()
    if rs or rd:
        raise OffsiteError('; '.join(x for x in (
            f'zfs send: {src_err or "exit " + str(rs)}' if rs else '',
            f'zfs recv: {dst_err or "exit " + str(rd)}' if rd else '') if x))
    return total


def record_sent(host, dataset, snap, target, nbytes):
    conn = bkpdb.connect()
    try:
        with conn:
            conn.execute(STATE_SQL)
            conn.execute('INSERT OR REPLACE INTO offsite_state VALUES (?, ?, ?, ?, ?, ?)',
                         (host, dataset, snap, target, time.time(), nbytes))
    finally:
        conn.close()


def sent_state():
    """{(host, dataset): row}"""
    conn = bkpdb.connect()
    try:
        with conn:
            conn.execute(STATE_SQL)
        return {(r['host'], r['dataset']): dict(r)
                for r in conn.execute('SELECT * FROM offsite_state')}
    finally:
        conn.close()


def send_one(host, ds, full=False):
    """Bring the offsite copy of host:ds up to its newest snapshot.
    Returns 'sent' or 'current'."""
    target = target_for(host, ds)
    local = [s for s, _ in snapshots(host, [ds]).get(ds, [])]
    if not local:
        raise OffsiteError('it has no snapshots')
    latest = local[-1]
    have = ([s for s, _ in snapshots('local', [target]).get(target, [])]
            if exists('local', target) else None)
    if have is None and not full:
        raise OffsiteError(f'{target} is not on the offsite pool; seed it once with '
                           f'offsite.py send {host}:{ds} --full')
    if full:
        if have:
            raise OffsiteError(f'{target} already exists on the offsite pool; '
                               f'--full is only for a first copy')
        parent = target.rsplit('/', 1)[0]
        if '/' in target and not exists('local', parent):
            run(['zfs', 'create', '-p', '-o', 'canmount=off', parent])
        say(f'Offsite: sending {host}:{ds}@{latest} in full to {target}')
        n = pipe(on_host(host, ['zfs', 'send', f'{ds}@{latest}']),
                 ['zfs', 'recv', '-u', target])
        record_sent(host, ds, latest, target, n)
        say(f'Offsite: sent {host}:{ds}@{latest} ({fmt_bytes(n)})')
        return 'sent'
    common = [s for s in have if s in set(local)]
    if not common:
        raise OffsiteError(f'no snapshot of {ds} on {host} matches one on {target} '
                           f'(newest there: {have[-1] if have else "none"}): the '
                           f'incremental chain is broken')
    base = common[-1]
    if have and have[-1] != base:
        say(f'  note: {target} has newer snapshots than {base} that are gone '
            f'on {host}; zfs recv -F removes them')
    if base == latest:
        record_sent(host, ds, latest, target, 0)
        say(f'Offsite: {host}:{ds} is up to date (@{latest})')
        return 'current'
    say(f'Offsite: sending {host}:{ds} @{base} -> @{latest} to {target}')
    n = pipe(on_host(host, ['zfs', 'send', '-i', f'{ds}@{base}', f'{ds}@{latest}']),
             ['zfs', 'recv', '-u', '-F', target])
    record_sent(host, ds, latest, target, n)
    say(f'Offsite: sent {host}:{ds}@{latest} ({fmt_bytes(n)})')
    return 'sent'


def send_all(only=None, full=False):
    """Returns (sent, current, failed)."""
    items = dataset_list('offsite_fslist')
    if only:
        wanted = [tuple(x.split(':', 1)) if ':' in x else ('local', x) for x in only]
        missing = [f'{h}:{d}' for h, d in wanted if (h, d) not in items]
        if missing and not full:
            raise OffsiteError(f'not in the offsite list: {", ".join(missing)}')
        items = wanted
    counts = {'sent': 0, 'current': 0, 'failed': 0}
    for host, ds in items:
        try:
            counts[send_one(host, ds, full)] += 1
        except OffsiteError as err:
            counts['failed'] += 1
            say(f'ERROR: offsite copy of {host}:{ds}: {err}')
    return counts


# --- pruning ----------------------------------------------------------------


def parse_retention(text):
    """[(host, prefix, days)] from 'tank/cctv=8, nas:tank=30'."""
    rules = []
    for part in re.split(r'[,\n]', text or ''):
        part = part.strip()
        if not part:
            continue
        m = re.fullmatch(r'(?:([\w.-]+):)?([^=\s]+)\s*=\s*(\d+)', part)
        if not m:
            raise OffsiteError(f'snapshot_retention: cannot read {part!r} '
                               f'(expected [host:]dataset=days)')
        rules.append((m.group(1) or 'local', m.group(2).strip('/'), int(m.group(3))))
    return rules


def rule_for(rules, host, ds):
    best = None
    for h, prefix, days in rules:
        if h == host and (ds == prefix or ds.startswith(prefix + '/')):
            if best is None or len(prefix) > len(best[0]):
                best = (prefix, days)
    return best


def tape_bases(host):
    """{dataset: newest snapshot with a full tape backup}, from the index files."""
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
                failed = {tuple(line.split(':', 2)[:2]) for line in f}
        except OSError:
            pass
        try:
            with open(os.path.join(d, name), errors='replace') as f:
                lines = f.read().splitlines()
        except OSError:
            continue
        mtime = os.path.getmtime(os.path.join(d, name))
        for line in lines:
            parts = line.split(':', 4)
            if (len(parts) == 5 and parts[0] == host and parts[4].strip() == 'full'
                    and '@' in parts[1] and (parts[0], parts[1]) not in failed):
                ds, snap = parts[1].split('@', 1)
                if ds not in out or out[ds][1] < mtime:
                    out[ds] = (snap, mtime)
    return {ds: v[0] for ds, v in out.items()}


def destroy(host, ds, names, dry_run):
    """zfs destroy ds@a,b,c in batches. Returns how many went."""
    done = 0
    for i in range(0, len(names), 50):
        batch = names[i:i + 50]
        if dry_run:
            for n in batch:
                say(f'  would delete {host}:{ds}@{n}')
            done += len(batch)
            continue
        try:
            run(on_host(host, ['zfs', 'destroy', f'{ds}@{",".join(batch)}']))
            done += len(batch)
            for n in batch:
                say(f'  deleted {host}:{ds}@{n}')
        except OffsiteError:
            for n in batch:      # one at a time: a held one fails alone
                try:
                    run(on_host(host, ['zfs', 'destroy', f'{ds}@{n}']))
                    done += 1
                    say(f'  deleted {host}:{ds}@{n}')
                except OffsiteError as err:
                    say(f'  kept {host}:{ds}@{n}: {err}')
    return done


def prune(host, snaps, days_for, keep, dry_run, what):
    """Delete old snapshots in `snaps` ({ds: [(name, created)]}).
    days_for(ds) -> days or None; keep(ds) -> set of names to keep."""
    pattern = re.compile(CFG['snapshot_names'])
    now, total = time.time(), 0
    for ds, lst in sorted(snaps.items()):
        days = days_for(ds)
        if not days or not lst:
            continue
        protect = keep(ds) | {lst[-1][0]}
        old = [n for n, created in lst
               if now - created > days * 86400 and pattern.fullmatch(n)
               and n not in protect]
        kept = [n for n, created in lst if now - created > days * 86400
                and pattern.fullmatch(n) and n in protect and n != lst[-1][0]]
        if kept:
            say(f'  keeping {host}:{ds}@{", @".join(kept)} (still needed as a base)')
        if old:
            total += destroy(host, ds, old, dry_run)
    say(f'Offsite: {"would delete" if dry_run else "deleted"} {total} old '
        f'snapshot{"s" if total != 1 else ""} {what}')
    return total


def prune_offsite(dry_run):
    days = CFG['offsite_keep_days']
    if not days:
        return 0
    pool = CFG['offsite_pool']
    snaps = snapshots('local', [pool], recursive=True)
    return prune('local', snaps, lambda ds: days, lambda ds: set(), dry_run,
                 f'on the offsite pool (older than {days} days)')


def prune_local(dry_run, offsite_checked):
    """Step 3. offsite_checked: the offsite pool was reachable this run (so
    the bases recorded in the database are current)."""
    rules = parse_retention(CFG['snapshot_retention'])
    sent = sent_state()
    offsite = set(dataset_list('offsite_fslist'))
    total = 0
    for host in dict.fromkeys(h for h, _, _ in rules):
        snaps = {}
        for prefix in dict.fromkeys(p for h, p, _ in rules if h == host):
            try:
                snaps.update(snapshots(host, [prefix], recursive=True))
            except OffsiteError as err:
                say(f'ERROR: listing snapshots of {host}:{prefix}: {err}')
        bases = tape_bases(host)

        def keep(ds, host=host, bases=bases):
            k = set()
            if (host, ds) in sent:
                k.add(sent[(host, ds)]['snapshot'])
            if ds in bases:
                k.add(bases[ds])
            return k

        def days_for(ds, host=host):
            r = rule_for(rules, host, ds)
            if r is None:
                return None
            if (host, ds) in offsite and (host, ds) not in sent:
                say(f'  not pruning {host}:{ds}: no offsite copy recorded yet, so '
                    f'its base snapshot is not known')
                return None
            return r[1]

        total += prune(host, snaps, days_for, keep, dry_run, f'on {host}')
    if not offsite_checked:
        say('  (the offsite pool was not reached this run: the last recorded '
            'offsite snapshots were kept)')
    return total


# --- status -----------------------------------------------------------------


def status():
    sent = sent_state()
    rows = []
    for kind, setting in (('offsite', 'offsite_fslist'), ('snapshot only', 'snapshot_fslist')):
        for host, ds in dataset_list(setting):
            try:
                lst = snapshots(host, [ds]).get(ds, [])
                newest = lst[-1] if lst else None
                count = len(lst)
            except OffsiteError as err:
                newest, count = None, f'error: {err}'
            s = sent.get((host, ds))
            rows.append({'kind': kind, 'host': host, 'dataset': ds, 'count': count,
                         'newest': newest[0] if newest else None,
                         'newest_at': newest[1] if newest else None,
                         'sent': s['snapshot'] if s else None,
                         'sent_at': s['sent'] if s else None,
                         'target': target_for(host, ds) if kind == 'offsite' else None})
    return rows


# --- import of the old script's lists ---------------------------------------


def import_lists(bkpfs, snpfs, extra=None):
    conn = bkpdb.connect()
    try:
        for path, setting, desc in (
                (bkpfs, 'offsite_fslist', 'Sent to the offsite pool daily'),
                (snpfs, 'snapshot_fslist', 'Daily snapshots only')):
            with open(path) as f:
                datasets = f.read().split()
            name = bkpdb.settings(conn)[setting]
            if setting == 'snapshot_fslist':
                datasets += extra or []
            entries = [('local', d, 'zfs') for d in dict.fromkeys(datasets)]
            bkpdb.save_fslist(conn, name, entries, desc)
            say(f'list {name}: {len(entries)} datasets from {path}')
    finally:
        conn.close()


# --- main -------------------------------------------------------------------


def main(argv=None):
    ap = argparse.ArgumentParser(prog='offsite.py', description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('run')
    r.add_argument('--no-snapshot', action='store_true')
    r.add_argument('--no-send', action='store_true')
    r.add_argument('--no-prune', action='store_true')
    r.add_argument('--dry-run', action='store_true')
    sub.add_parser('snapshot')
    s = sub.add_parser('send')
    s.add_argument('datasets', nargs='*', metavar='HOST:DATASET')
    s.add_argument('--full', action='store_true')
    p = sub.add_parser('prune')
    p.add_argument('--dry-run', action='store_true')
    st = sub.add_parser('status')
    st.add_argument('--json', action='store_true')
    sub.add_parser('open')
    sub.add_parser('close')
    i = sub.add_parser('import')
    i.add_argument('--bkpfs', default='/root/bkp/bkpfs.txt')
    i.add_argument('--snpfs', default='/root/bkp/snpfs.txt')
    i.add_argument('--also', nargs='*', metavar='DATASET',
                   help='more datasets for the snapshot list')
    args = ap.parse_args(argv)

    def stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)      # cancelled: still close the disk
    try:
        configure()
        if args.cmd == 'import':
            import_lists(args.bkpfs, args.snpfs, args.also)
            return 0
        if args.cmd == 'status':
            rows = status()
            if args.json:
                print(json.dumps(rows))
            for r in rows if not args.json else []:
                when = (datetime.fromtimestamp(r['sent_at']).strftime('%Y-%m-%d %H:%M')
                        if r['sent_at'] else '')
                print(f"{r['kind']:13} {r['host']}:{r['dataset']}  newest @{r['newest']} "
                      f"({r['count']} snapshots)"
                      + (f"  offsite @{r['sent']} {when}" if r['kind'] == 'offsite' else ''))
            return 0
        held = lock()                                    # noqa: F841
        if args.cmd == 'open':
            OffsiteDisk().__enter__()
            say(f'Offsite: pool {CFG["offsite_pool"]} is open (offsite.py close to close it)')
            return 0
        if args.cmd == 'close':
            OffsiteDisk(close_all=True).close()
            return 0
        failed = 0
        stamp = datetime.now().strftime('%Y%m%d%H%M%S')
        if args.cmd == 'snapshot' or (args.cmd == 'run' and not args.no_snapshot):
            say(f'Offsite: taking snapshots @{stamp}')
            failed += take_snapshots(stamp)
        reached = False
        counts = None
        if args.cmd == 'send' or (args.cmd == 'run' and not args.no_send):
            try:
                with OffsiteDisk():
                    reached = True
                    counts = send_all(getattr(args, 'datasets', None),
                                      getattr(args, 'full', False))
                    failed += counts['failed']
                    extra = shell_words('offsite_extra')
                    if extra and args.cmd == 'run':
                        say(f'Offsite: running {shlex.join(extra)}')
                        rc = subprocess.run(extra).returncode
                        if rc:
                            failed += 1
                            say(f'ERROR: {shlex.join(extra)} exited with status {rc}')
                    if args.cmd == 'run' and not args.no_prune:
                        prune_offsite(args.dry_run)
            except OffsiteError as err:
                failed += 1
                say(f'ERROR: offsite copy: {err}')
        pruned = None
        if args.cmd == 'prune' or (args.cmd == 'run' and not args.no_prune):
            pruned = prune_local(args.dry_run, reached)
        parts = []
        if counts:
            parts.append(f"{counts['sent']} sent, {counts['current']} up to date, "
                         f"{counts['failed']} failed")
        if pruned is not None:
            parts.append(f'{pruned} old snapshot{"s" if pruned != 1 else ""} '
                         f'{"to delete" if args.dry_run else "deleted"}')
        say(f'Offsite: done{": " + "; ".join(parts) if parts else ""}'
            + (f' ({failed} problem{"s" if failed != 1 else ""})' if failed else ''))
        return 1 if failed else 0
    except OffsiteError as err:
        say(f'ERROR: {err}')
        return 1
    except KeyboardInterrupt:
        say('ERROR: stopped')
        return 1


if __name__ == '__main__':
    sys.exit(main())
