# 321backup

Backups for a home ZFS setup: ZFS snapshots to an LTO tape library, daily
snapshots with an encrypted offsite ZFS copy, file-level restores, and a web
interface with schedules. Written for Debian, Python 3.11+, standard library
only.

## What's here

| File | What it does |
|---|---|
| `bkp.py` | Backs up ZFS snapshots to tape: full, zfs-diff differentials, `.snar` (tar listed-incremental) differentials, one-shot backups of a folder or snapshot. Streams across tapes, writes index files and a file catalog. |
| `changetape.py` | Loads and changes tapes with `mtx` (tape lists, waiting for a tape, append at end of data). |
| `tapelabel.py` | Reads and writes the label kept as the first file of a tape. |
| `tapepos.py` | Positions a tape at a backup (file N) or at the end of data. |
| `restore.py` | File-level restores from the catalog: search, browse, extract to this machine or over ssh, rebuild a catalog from tape. |
| `catalog.py` | The file catalog (SQLite): reads tar headers as the stream is written. |
| `offsite.py` | Daily snapshots, the offsite copy (iSCSI, LUKS, `zpool import`, `zfs send -i`) and the clean-up of old snapshots. |
| `bkpdb.py` | The settings database: settings, drives, hosts, dataset lists, schedules, jobs, tapes. |
| `bkpweb.py` | Web interface and scheduler (login required): backups, jobs, restores, offsite runs, schedules, tapes, settings. |
| `bkpweb.service` | systemd unit for `bkpweb.py serve`. |
| `remote/bkp-tape.py` | Goes on each remote host (`/root/bkp/` there): streams that host's datasets to the tape host over ssh. |

## Install (tape host)

```sh
mkdir -p /root/bkp && cp *.py /root/bkp/ && chmod +x /root/bkp/*.py
python3 /root/bkp/bkpdb.py init            # creates /var/lib/bkpweb/bkp.db
python3 /root/bkp/bkpweb.py set-password
cp bkpweb.service /etc/systemd/system/ && systemctl daemon-reload
systemctl enable --now bkpweb               # http://HOST:8650/
```

Then set the drives, hosts, dataset lists and paths on the Settings and Dataset
lists pages (or with `bkpdb.py`). The defaults are placeholders: at least set
`tape_changer` and the drive devices (`/dev/tape/by-id/...`), `ssd_tmp`, and for
the offsite copy `offsite_device`, `offsite_key`, `offsite_pool` and
`snapshot_retention`. For the offsite copy, `offsite.py import`
makes the dataset lists from the old `bkpfs.txt` / `snpfs.txt`.

On each remote host: copy `remote/bkp-tape.py` to `/root/bkp/` and make sure
the tape host can `ssh` to it as root without a password.

Every script has `-h` for its options.
