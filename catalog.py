#!/usr/bin/python3
"""
catalog: which files are in which backup, and where.

Every backup's tar stream passes through bkp.py on its way to tape. A
TarWalker reads the tar headers as they go past (it never looks at file
contents) and records, for each member, the 512-byte block in the stream
where its headers start. Together with the stream's tape segments (which tape
and tape file each part of the stream is on, and at which block it starts),
that is enough for restore.py to go straight to any file.

The catalog lives in its own SQLite file (catalog_db setting, default
/var/lib/bkpweb/catalog.db):
  catalogs   one row per backup: host, source (dataset@snapshot or path),
             level, index file, format, record size, size, completeness
  segments   where each part of the stream is: start block, tape, tape file
  entries    one row per member: block, size, mtime, type, dir, name

Paths are stored the way tar prints them (and reads them back with -T):
printable characters as they are, a backslash as \\\\, anything else
(control characters, bytes that aren't UTF-8) as \\ooo octal.
"""

import os
import re
import sqlite3
import time

CATALOG_DB = os.environ.get('BKP_CATALOG_DB', '/var/lib/bkpweb/catalog.db')

SCHEMA = """
CREATE TABLE IF NOT EXISTS catalogs (
    id INTEGER PRIMARY KEY, host TEXT NOT NULL, source TEXT NOT NULL,
    level TEXT NOT NULL, index_file TEXT NOT NULL DEFAULT '',
    created REAL NOT NULL, format TEXT NOT NULL DEFAULT 'stream',
    record_bytes INTEGER NOT NULL DEFAULT 0, end_block INTEGER,
    members INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0,
    complete INTEGER NOT NULL DEFAULT 0, note TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS segments (
    cat_id INTEGER NOT NULL REFERENCES catalogs(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL, start_block INTEGER NOT NULL,
    tape TEXT NOT NULL, file INTEGER NOT NULL,
    PRIMARY KEY (cat_id, seq));
CREATE TABLE IF NOT EXISTS entries (
    cat_id INTEGER NOT NULL REFERENCES catalogs(id) ON DELETE CASCADE,
    block INTEGER NOT NULL, size INTEGER NOT NULL, mtime INTEGER,
    type TEXT NOT NULL, dir TEXT NOT NULL, name TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS entries_by_dir ON entries(cat_id, dir);
CREATE INDEX IF NOT EXISTS entries_by_block ON entries(cat_id, block);
CREATE INDEX IF NOT EXISTS entries_by_name ON entries(name COLLATE NOCASE);
"""

TYPES = {b'0': 'f', b'\0': 'f', b'7': 'f', b'S': 'f', b'1': 'h', b'2': 'l',
         b'3': 'c', b'4': 'b', b'5': 'd', b'D': 'd', b'6': 'p', b'M': 'm',
         b'V': 'v'}


# --- Paths --------------------------------------------------------------------


def escape(raw):
    """bytes -> the text tar prints and reads back (with -T)."""
    out = []
    text = raw.decode('utf-8', 'surrogateescape')
    for ch in text:
        o = ord(ch)
        if ch == '\\':
            out.append('\\\\')
        elif 0xDC80 <= o <= 0xDCFF:                 # a byte that isn't UTF-8
            out.append('\\%03o' % (o - 0xDC00))
        elif o < 32 or o == 127:
            out.append('\\%03o' % o)
        else:
            out.append(ch)
    return ''.join(out)


_ESC = re.compile(r'\\(\\|[0-7]{3}|[abfnrtv?])')
_C_ESCAPES = {'a': 7, 'b': 8, 'f': 12, 'n': 10, 'r': 13, 't': 9, 'v': 11, '?': 63}


def unescape_bytes(text):
    """The escaped text (ours, or tar's own listing) -> the original bytes."""
    parts, last = [], 0
    for m in _ESC.finditer(text):
        parts.append(text[last:m.start()].encode())
        g = m.group(1)
        if g == '\\':
            parts.append(b'\\')
        elif g in _C_ESCAPES:
            parts.append(bytes([_C_ESCAPES[g]]))
        else:
            parts.append(bytes([int(g, 8) & 0xFF]))
        last = m.end()
    parts.append(text[last:].encode())
    return b''.join(parts)


def display(text):
    """Escaped path, as a person would read it."""
    return unescape_bytes(text).decode('utf-8', 'replace')


def split_path(path):
    """'./a/b' -> ('./a', 'b'); directories lose their trailing slash."""
    path = path.rstrip('/') or '.'
    d, _, name = path.rpartition('/')
    return d, name


def join_path(d, name):
    return f'{d}/{name}' if d else name


# --- Reading tar headers as a stream goes past --------------------------------


def _number(field):
    """A tar numeric field: octal text, or GNU base-256 binary."""
    if field and field[0] == 0x80:                 # base-256, positive
        return int.from_bytes(field[1:], 'big')
    if field and field[0] == 0xFF:                 # base-256, negative
        return int.from_bytes(field, 'big', signed=True)
    text = field.replace(b'\0', b' ').strip()
    return int(text, 8) if text else 0


def _checksum_ok(hdr):
    try:
        want = _number(hdr[148:156])
    except ValueError:
        return False
    return want == sum(hdr[:148]) + 256 + sum(hdr[156:])


def _pad(n):
    return (n + 511) // 512 * 512


class WalkerError(Exception):
    pass


class TarWalker:
    """Feed it the bytes of a tar stream, in any pieces; it calls
    on_entry(block, size, mtime, type, path_bytes) for each member, where
    block is the 512-byte block at which the member's headers start."""

    def __init__(self, on_entry):
        self.on_entry = on_entry
        self.pos = 0                 # bytes seen
        self.skip = 0                # data bytes still to pass over
        self.buf = bytearray()       # header or extended-header bytes
        self.meta = None             # (kind, size, padded) of an x/g/L/K block
        self.pending = {}            # pax / long-name values for the next member
        self.member_start = None
        self.zeros = 0
        self.done = False            # end-of-archive seen
        self.members = 0

    def feed(self, data):
        mv = memoryview(data)
        i, n = 0, len(mv)
        while i < n and not self.done:
            if self.skip:
                k = min(self.skip, n - i)
                self.skip -= k
                i += k
                self.pos += k
                continue
            want = self.meta[2] if self.meta else 512
            k = min(want - len(self.buf), n - i)
            self.buf += mv[i:i + k]
            i += k
            self.pos += k
            if len(self.buf) == want:
                block = bytes(self.buf)
                self.buf.clear()
                if self.meta:
                    self._meta(block)
                else:
                    self._header(block)

    def _header(self, hdr):
        if hdr == b'\0' * 512:
            self.zeros += 1
            if self.zeros >= 2 and self.member_start is None:
                self.done = True
            return
        self.zeros = 0
        if not _checksum_ok(hdr):
            raise WalkerError(f'not a tar header at byte {self.pos - 512}')
        start = self.pos - 512 if self.member_start is None else self.member_start
        kind = hdr[156:157]
        size = _number(hdr[124:136])
        if kind in (b'x', b'X', b'g', b'L', b'K'):
            if kind != b'g' and self.member_start is None:
                self.member_start = start
            self.meta = (kind, size, _pad(size))
            if size == 0:
                self.meta = None
            return
        name = self.pending.get('path')
        if name is None:
            name = hdr[0:100].split(b'\0', 1)[0]
            if hdr[257:263] == b'ustar\0' and hdr[345]:     # POSIX prefix field
                prefix = hdr[345:500].split(b'\0', 1)[0]
                if prefix:
                    name = prefix + b'/' + name
        real = self.pending.get('size', size)
        try:
            mtime = int(float(self.pending.get('mtime', _number(hdr[136:148]))))
        except ValueError:
            mtime = None
        typ = TYPES.get(kind, '?')
        data = size if kind not in (b'1', b'2', b'3', b'4', b'5', b'6') else 0
        if 'size' in self.pending and kind in (b'0', b'\0', b'7'):
            data = real
        if typ not in ('m', 'v'):
            self.on_entry(start // 512, real if typ in ('f', 'h') else 0,
                          mtime, typ, name)
            self.members += 1
        self.skip = _pad(data)
        self.pending = {}
        self.member_start = None

    def _meta(self, block):
        kind, size, _ = self.meta
        self.meta = None
        data = block[:size]
        if kind in (b'x', b'X'):
            i = 0
            while i < len(data):
                sp = data.find(b' ', i)
                if sp < 0:
                    break
                try:
                    length = int(data[i:sp])
                except ValueError:
                    break
                record = data[sp + 1:i + length - 1]
                key, _, value = record.partition(b'=')
                if key == b'path':
                    self.pending['path'] = value
                elif key == b'size':
                    self.pending['size'] = int(value)
                elif key == b'mtime':
                    self.pending['mtime'] = value.decode()
                i += length
        elif kind == b'L':
            self.pending['path'] = data.rstrip(b'\0')


# --- The catalog database -------------------------------------------------


def connect(path=None):
    path = path or CATALOG_DB
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys = ON')
    conn.execute('PRAGMA journal_mode = WAL')
    conn.execute('PRAGMA busy_timeout = 60000')
    conn.executescript(SCHEMA)
    return conn


class Writer:
    """Builds one backup's catalog as its stream goes by. Problems are
    reported (self.error) but never raised: a catalog must not break a
    backup."""

    BATCH = 5000

    def __init__(self, host, source, level, index_file, record_bytes,
                 fmt='stream', note='', path=None):
        self.error = None
        self.rows = []
        self.bytes = 0
        try:
            self.conn = connect(path)
            with self.conn:
                cur = self.conn.execute(
                    'INSERT INTO catalogs (host, source, level, index_file, created, '
                    'format, record_bytes, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                    (host, source, level, os.path.basename(index_file), time.time(),
                     fmt, record_bytes, note))
            self.id = cur.lastrowid
        except (sqlite3.Error, OSError) as e:
            self.conn, self.id, self.error = None, None, f'catalog: {e}'
        self.walker = TarWalker(self.add)

    def segment(self, seq, start_block, tape, filenum):
        if not self.conn:
            return
        try:
            with self.conn:
                self.conn.execute('INSERT OR REPLACE INTO segments VALUES (?, ?, ?, ?, ?)',
                                  (self.id, seq, start_block, tape, int(filenum)))
        except (sqlite3.Error, ValueError) as e:
            self._fail(e)

    def feed(self, data):
        if self.error or self.walker.done:
            return
        try:
            self.walker.feed(data)
        except WalkerError as e:
            self._fail(e)

    def add(self, block, size, mtime, typ, raw):
        d, name = split_path(escape(raw))
        self.rows.append((self.id, block, size, mtime, typ, d, name))
        self.bytes += size
        if len(self.rows) >= self.BATCH:
            self._flush()

    def _flush(self):
        if not self.conn or not self.rows:
            self.rows = []
            return
        try:
            with self.conn:
                self.conn.executemany('INSERT INTO entries VALUES (?, ?, ?, ?, ?, ?, ?)',
                                      self.rows)
        except sqlite3.Error as e:
            self._fail(e)
        self.rows = []

    def _fail(self, e):
        if not self.error:
            self.error = f'catalog: {e}'

    def finish(self, ok=True):
        """Record the result; returns the catalog id (or None)."""
        self._flush()
        if not self.conn:
            return None
        complete = int(ok and not self.error and self.walker.done)
        try:
            with self.conn:
                self.conn.execute(
                    'UPDATE catalogs SET members = ?, bytes = ?, end_block = ?, '
                    'complete = ?, note = note || ? WHERE id = ?',
                    (self.walker.members, self.bytes, self.walker.pos // 512,
                     complete, f' {self.error}' if self.error else '', self.id))
        except sqlite3.Error as e:
            self._fail(e)
        self.conn.close()
        return self.id


def find_catalog(conn, host, source, level, tape, filenum, index_file=None):
    """The newest catalog whose first segment matches an index line."""
    sql = ('SELECT c.* FROM catalogs c JOIN segments s ON s.cat_id = c.id AND s.seq = 0 '
           'WHERE c.host = ? AND c.source = ? AND c.level = ? AND s.tape = ? AND s.file = ?')
    args = [host, source, level, tape, int(filenum)]
    if index_file:
        sql += ' AND c.index_file = ?'
        args.append(os.path.basename(index_file))
    return conn.execute(sql + ' ORDER BY c.id DESC LIMIT 1', args).fetchone()


def segments(conn, cat_id):
    return conn.execute('SELECT * FROM segments WHERE cat_id = ? ORDER BY seq',
                        (cat_id,)).fetchall()


def _like(text):
    return text.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')


def has_dirs(conn, cat_id):
    """False for backups whose tar stream lists only files (zfs-snapshot
    differentials): their folders are worked out from the file paths."""
    return conn.execute("SELECT 1 FROM entries WHERE cat_id = ? AND type = 'd' LIMIT 1",
                        (cat_id,)).fetchone() is not None


def listdir(conn, cat_id, d, limit=-1, offset=0):
    """Entries in folder d ('.' is the top), folders first. Folders that
    have no entry of their own appear as rows with block None."""
    dirs = ('.', '') if d == '.' else (d,)
    rows = conn.execute(f'SELECT * FROM entries WHERE cat_id = ? AND dir IN '
                        f'({",".join("?" * len(dirs))}) '
                        "ORDER BY type != 'd', name", (cat_id, *dirs)).fetchall()
    if not has_dirs(conn, cat_id):
        prefix = '' if d == '.' else d + '/'
        sql = 'SELECT DISTINCT dir FROM entries WHERE cat_id = ? AND dir != ?'
        args = [cat_id, '']
        if prefix:
            sql += " AND dir LIKE ? ESCAPE '\\'"
            args.append(_like(prefix) + '%')
        subs = sorted({r[0][len(prefix):].split('/', 1)[0]
                       for r in conn.execute(sql, args)} - {'', '.'})
        base = '' if d == '.' else d
        rows = [{'dir': base, 'name': n, 'type': 'd', 'size': 0, 'mtime': None,
                 'block': None} for n in subs] + list(rows)
    return rows[offset:] if limit < 0 else rows[offset:offset + limit]


def script_entry(conn, cat):
    """The restore script stored in a zfs-snapshot differential (the
    renames and deletions since its base snapshot), or None."""
    if cat['level'] in ('full', 'oneshot') or cat['level'].startswith('snar'):
        return None
    dataset = cat['source'].split('@', 1)[0]
    name = (f"{cat['host']}-restore-{dataset}@{cat['level']}".replace('/', '-')
            + '-' + cat['source'].replace('/', '-') + '.sh')
    return conn.execute('SELECT * FROM entries WHERE cat_id = ? AND name = ? '
                        'ORDER BY block DESC LIMIT 1', (cat['id'], escape(name.encode()))).fetchone()


def search(conn, text, limit=500, host=None):
    """Entries whose name (or, with a '/', whose path) contains text."""
    like = '%' + text.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '%'
    if '/' in text:
        where = "(e.dir || '/' || e.name) LIKE ? ESCAPE '\\'"
    else:
        where = "e.name LIKE ? ESCAPE '\\'"
    sql = (f'SELECT e.*, c.host, c.source, c.level, c.created, c.index_file, c.format '
           f'FROM entries e JOIN catalogs c ON c.id = e.cat_id WHERE {where}')
    args = [like]
    if host:
        sql += ' AND c.host = ?'
        args.append(host)
    return conn.execute(sql + ' ORDER BY c.created DESC, e.dir, e.name LIMIT ?',
                        args + [limit]).fetchall()


def canonical(path):
    """A path as typed (real characters) or as listed (escaped) -> the
    catalog's escaped form."""
    return escape(unescape_bytes(path))


def expand(conn, cat_id, paths):
    """Entries for the chosen paths, directories with everything under
    them, in stream order; each with the block where the next member
    starts (its end)."""
    chosen = {}
    cat = conn.execute('SELECT * FROM catalogs WHERE id = ?', (cat_id,)).fetchone()
    script = script_entry(conn, cat) if cat else None
    for p in paths:
        p = canonical(p)
        if p.rstrip('/') in ('.', ''):
            # everything (but not a differential's restore script)
            for r in conn.execute('SELECT * FROM entries WHERE cat_id = ?', (cat_id,)):
                if not (script and r['block'] == script['block']):
                    chosen[r['block']] = r
            continue
        p = p.rstrip('/')
        row = None
        for cand in (p, './' + p.lstrip('/'), p[2:] if p.startswith('./') else None):
            if cand:
                d, name = split_path(cand)
                row = conn.execute('SELECT * FROM entries WHERE cat_id = ? AND dir = ? '
                                   'AND name = ?', (cat_id, d, name)).fetchone()
                if row:
                    break
        if not row:
            # a folder with no entry of its own (zfs-snapshot differentials)
            for cand in (p, p[2:] if p.startswith('./') else None):
                if cand and conn.execute(
                        "SELECT 1 FROM entries WHERE cat_id = ? AND (dir = ? OR "
                        "dir LIKE ? ESCAPE '\\') LIMIT 1",
                        (cat_id, cand, _like(cand) + '/%')).fetchone():
                    row = {'type': 'd', 'block': None}
                    d, name = split_path(cand)
                    break
        if not row:
            raise KeyError(p)
        if row['block'] is not None:
            chosen[row['block']] = row
        if row['type'] == 'd':
            full = join_path(d, name)
            like = full.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '/%'
            for r in conn.execute("SELECT * FROM entries WHERE cat_id = ? AND "
                                  "(dir = ? OR dir LIKE ? ESCAPE '\\')",
                                  (cat_id, full, like)):
                chosen[r['block']] = r
    blocks = sorted(chosen)
    ends = {}
    for b in blocks:
        nxt = conn.execute('SELECT MIN(block) FROM entries WHERE cat_id = ? AND block > ?',
                           (cat_id, b)).fetchone()[0]
        if nxt is None:
            nxt = conn.execute('SELECT end_block FROM catalogs WHERE id = ?',
                               (cat_id,)).fetchone()[0]
        ends[b] = nxt
    return [(chosen[b], ends[b]) for b in blocks]
