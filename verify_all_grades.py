#!/usr/bin/env python3
"""Verify daily Brightspace All Grades backups and email a report (Python 3.6+)."""
import argparse
import csv
import datetime as dt
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

# ---------------- Configuration ----------------
REQUIRED_BACKUP_DAYS = 3             # Today and preceding calendar days
MIN_ZIP_SIZE_MIB = 100               # ZIP must be strictly larger
MIN_CSV_DATA_ROWS = 10000            # Excludes header; must be strictly larger
MIN_FREE_DISK_GIB = 10               # Warning below this threshold
MAX_CSV_FIELD_MIB = 10               # Maximum size of a single CSV field
EXPECTED_CSV_FILES = 1               # Exactly one file in archive, a CSV
SENDMAIL_TIMEOUT_SECONDS = 60
COPY_BUFFER_MIB = 1
TEMP_DIRECTORY_NAME = 'tmp'           # Under the executing user's home
# ------------------------------------------------
MIB = 1024 ** 2
GIB = 1024 ** 3
HEADER = 'User Id,Org Defined Id,Username,First Name,Last Name,Is Active,Role Id,Role Name,Course Offering Id,Course Offering Code,Course Offering Name,Course Section Id,Course Section Code,Course Section Name,Grade Item Category Id,Grade Item Category Name,Grade Item Id,Grade Item Name,Grade Item Weight,Grade Item Start Date,Grade Item End Date,Points Numerator,Points Denominator,Grade Value,Grade Last Modified,Grade Comments,Grader User Id,Grader Org Defined Id,Grader Username,Grader First Name,Grader Last Name,Excluded From Final Grade,Grade Object Type'.split(',')
NAME = re.compile(r'^All%20Grades-(\d{2}-\d{2}-\d{4})T(\d{2})-(\d{2})-(\d{2})\.zip$')
csv.field_size_limit(MAX_CSV_FIELD_MIB * MIB)


def send_report(recipient, subject, body):
    sendmail = shutil.which('sendmail') or '/usr/sbin/sendmail'
    if not Path(sendmail).is_file():
        raise RuntimeError('sendmail executable not found')
    message = 'To: {}\nSubject: {}\nContent-Type: text/plain; charset=utf-8\n\n{}\n'.format(recipient, subject, body)
    proc = subprocess.run([sendmail, '-t', '-oi'], input=message,
                          universal_newlines=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, timeout=SENDMAIL_TIMEOUT_SECONDS,
                          check=False)
    if proc.returncode:
        raise RuntimeError('sendmail exited {}: {}'.format(proc.returncode, proc.stderr.strip()))


def verify(root, recipient):
    failures, warnings, details = [], [], []

    def check(ok, text):
        details.append('[{}] {}'.format('PASS' if ok else 'FAIL', text))
        if not ok:
            failures.append(text)

    downloads = root / 'downloads'
    check(downloads.is_dir(), 'downloads directory: {}'.format(downloads))
    try:
        free = shutil.disk_usage(downloads if downloads.is_dir() else root).free
        details.append('Available disk space: {:.2f} GiB'.format(free / GIB))
        if free < MIN_FREE_DISK_GIB * GIB:
            warnings.append('Available disk space is below {} GiB'.format(MIN_FREE_DISK_GIB))
    except OSError as exc:
        check(False, 'Disk space check failed: {}'.format(exc))

    if downloads.is_dir():
        try:
            zips = sorted(p for p in downloads.iterdir() if p.is_file() and p.suffix.lower() == '.zip')
            check(len(zips) >= REQUIRED_BACKUP_DAYS,
                  'ZIP count: {} (minimum {})'.format(len(zips), REQUIRED_BACKUP_DAYS))
            dated = {}
            for p in zips:
                m = NAME.fullmatch(p.name)
                if not m:
                    details.append('[INFO] Ignoring ZIP with unexpected name: {}'.format(p.name))
                    continue
                try:
                    date = dt.datetime.strptime(m.group(1), '%m-%d-%Y').date()
                    dt.time(*(int(m.group(i)) for i in (2, 3, 4)))
                except ValueError:
                    details.append('[INFO] Ignoring ZIP with invalid date/time: {}'.format(p.name))
                    continue
                dated.setdefault(date, []).append(p)

            today = dt.date.today()
            newest = None
            for offset in range(REQUIRED_BACKUP_DAYS):
                day = today - dt.timedelta(days=offset)
                candidates = dated.get(day, [])
                check(bool(candidates), 'Backup for {} exists'.format(day.isoformat()))
                if candidates:
                    latest = max(candidates, key=lambda p: p.name)
                    if offset == 0:
                        newest = latest
                    size = latest.stat().st_size
                    check(size > MIN_ZIP_SIZE_MIB * MIB,
                          '{}: {:.2f} MiB (>{} MiB)'.format(latest.name, size / MIB, MIN_ZIP_SIZE_MIB))

            if newest is not None:
                try:
                    with zipfile.ZipFile(newest) as zf:
                        bad = zf.testzip()
                        check(bad is None, 'ZIP CRC integrity: {}{}'.format(
                            newest.name, ' (bad member: {})'.format(bad) if bad else ''))
                        members = [x for x in zf.infolist() if not x.is_dir()]
                        csv_members = [x for x in members if x.filename.lower().endswith('.csv')]
                        valid_members = len(members) == EXPECTED_CSV_FILES and len(csv_members) == EXPECTED_CSV_FILES
                        check(valid_members, 'Archive contains exactly {} CSV file(s) and no other files'.format(EXPECTED_CSV_FILES))
                    if bad is None and valid_members:
                        temp_base = Path.home() / TEMP_DIRECTORY_NAME
                        temp_base.mkdir(parents=True, exist_ok=True)
                        with tempfile.TemporaryDirectory(prefix='brightspace-verify-', dir=str(temp_base)) as temp:
                            copied = Path(temp) / newest.name
                            shutil.copy2(str(newest), str(copied))
                            with zipfile.ZipFile(str(copied)) as copied_zip:
                                member = csv_members[0]
                                target = Path(temp) / Path(member.filename).name
                                with copied_zip.open(member) as source, target.open('wb') as output:
                                    shutil.copyfileobj(source, output, length=COPY_BUFFER_MIB * MIB)
                            count, malformed = 0, 0
                            with target.open('r', encoding='utf-8-sig', newline='') as stream:
                                reader = csv.reader(stream, strict=True)
                                header = next(reader, None)
                                check(header == HEADER, 'CSV header matches all {} expected columns in order'.format(len(HEADER)))
                                for row in reader:
                                    count += 1
                                    if len(row) != len(HEADER):
                                        malformed += 1
                            check(count > MIN_CSV_DATA_ROWS,
                                  'CSV data rows: {:,} (>{:,})'.format(count, MIN_CSV_DATA_ROWS))
                            check(malformed == 0, 'CSV rows with incorrect field count: {:,}'.format(malformed))
                except (OSError, ValueError, zipfile.BadZipFile, RuntimeError, csv.Error, UnicodeError) as exc:
                    check(False, 'Archive/CSV processing failed: {}'.format(exc))
        except OSError as exc:
            check(False, 'Backup directory inspection failed: {}'.format(exc))

    status = 'FAIL' if failures else ('WARNING' if warnings else 'PASS')
    stamp = dt.date.today().isoformat()
    body = '\n'.join(['Brightspace All Grades Backup Verification', 'Date: {}'.format(stamp),
                      'OVERALL STATUS: {}'.format(status), '', 'CHECKS:'] + details +
                     ['', 'WARNINGS:'] + (warnings or ['None']) +
                     ['', 'FAILURES:'] + (failures or ['None']) +
                     ['', 'Temporary verification files are removed automatically.'])
    subject = '[{}] Brightspace All Grades Backup Verification - {}'.format(status, stamp)
    print(body)
    try:
        send_report(recipient, subject, body)
        print('Report handed to sendmail successfully (delivery not guaranteed).')
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print('ERROR: Could not send report: {}'.format(exc), file=sys.stderr)
        return 2
    return 1 if failures else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, help='Parent directory containing downloads/')
    parser.add_argument('email', help='Recipient email address')
    args = parser.parse_args()
    if not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', args.email):
        parser.error('Invalid recipient email address')
    if not args.directory.is_dir():
        parser.error('Directory does not exist')
    return verify(args.directory.resolve(), args.email)


if __name__ == '__main__':
    sys.exit(main())
