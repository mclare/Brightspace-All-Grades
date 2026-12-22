#!/usr/bin/env python3
"""Verify three daily Brightspace All Grades backups and email a report."""
import argparse
import csv
import datetime as dt
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

HEADER = 'User Id,Org Defined Id,Username,First Name,Last Name,Is Active,Role Id,Role Name,Course Offering Id,Course Offering Code,Course Offering Name,Course Section Id,Course Section Code,Course Section Name,Grade Item Category Id,Grade Item Category Name,Grade Item Id,Grade Item Name,Grade Item Weight,Grade Item Start Date,Grade Item End Date,Points Numerator,Points Denominator,Grade Value,Grade Last Modified,Grade Comments,Grader User Id,Grader Org Defined Id,Grader Username,Grader First Name,Grader Last Name,Excluded From Final Grade,Grade Object Type'.split(',')
NAME = re.compile(r'^All%20Grades-(\d{2}-\d{2}-\d{4})T(\d{2})-(\d{2})-(\d{2})\.zip$')
MIB = 1024 ** 2
GIB = 1024 ** 3

csv.field_size_limit(10 * 1024 * 1024)


def send_report(recipient, subject, body):
    sendmail = shutil.which('sendmail') or '/usr/sbin/sendmail'
    if not Path(sendmail).is_file():
        raise RuntimeError('sendmail executable not found')
    message = f'To: {recipient}\nSubject: {subject}\nContent-Type: text/plain; charset=utf-8\n\n{body}\n'
    proc = subprocess.run([sendmail, '-t', '-oi'], input=message, text=True,
                          capture_output=True, timeout=60, check=False)
    if proc.returncode:
        raise RuntimeError(f'sendmail exited {proc.returncode}: {proc.stderr.strip()}')


def verify(root, recipient):
    failures, warnings, details = [], [], []
    def check(ok, text):
        details.append(f"[{'PASS' if ok else 'FAIL'}] {text}")
        if not ok:
            failures.append(text)

    downloads = root / 'downloads'
    check(downloads.is_dir(), f'downloads directory: {downloads}')
    try:
        free = shutil.disk_usage(downloads if downloads.is_dir() else root).free
        details.append(f'Available disk space: {free / GIB:.2f} GiB')
        if free < 10 * GIB:
            warnings.append('Available disk space is below 10 GiB')
    except OSError as exc:
        failures.append(f'Disk space check failed: {exc}')

    dated = {}
    if downloads.is_dir():
        zips = sorted(p for p in downloads.iterdir() if p.is_file() and p.suffix.lower() == '.zip')
        check(len(zips) >= 3, f'ZIP count: {len(zips)} (minimum 3)')
        for p in zips:
            m = NAME.fullmatch(p.name)
            if not m:
                details.append(f'[INFO] Ignoring ZIP with unexpected name: {p.name}')
                continue
            try:
                date = dt.datetime.strptime(m.group(1), '%m-%d-%Y').date()
                dt.time(*(int(m.group(i)) for i in (2, 3, 4)))
            except ValueError:
                details.append(f'[INFO] Ignoring ZIP with invalid date/time: {p.name}')
                continue
            dated.setdefault(date, []).append(p)

        today = dt.date.today()
        expected = [today - dt.timedelta(days=i) for i in range(3)]
        selected = []
        for day in expected:
            candidates = dated.get(day, [])
            check(bool(candidates), f'Backup for {day.isoformat()} exists')
            if candidates:
                latest = max(candidates, key=lambda p: p.name)
                selected.append(latest)
                size = latest.stat().st_size
                check(size > 100 * MIB, f'{latest.name}: {size / MIB:.2f} MiB (>10 MiB)')
        if selected and selected[0].name.startswith(f'All%20Grades-{today:%m-%d-%Y}'):
            newest = selected[0]
        else:
            newest = None
        if newest:
            try:
                with zipfile.ZipFile(newest) as zf:
                    bad = zf.testzip()
                    check(bad is None, f'ZIP CRC integrity: {newest.name}' + (f' (bad member: {bad})' if bad else ''))
                    members = [x for x in zf.infolist() if not x.is_dir()]
                    csv_members = [x for x in members if x.filename.lower().endswith('.csv')]
                    check(len(members) == 1 and len(csv_members) == 1,
                          'Archive contains exactly one CSV file')
                    if bad is None and len(members) == 1 and len(csv_members) == 1:
                        tmp_base = Path.home() / 'tmp'
                        tmp_base.mkdir(parents=True, exist_ok=True)
                        with tempfile.TemporaryDirectory(prefix='brightspace-verify-', dir=tmp_base) as temp:
                            copied = Path(temp) / newest.name
                            shutil.copy2(newest, copied)
                            with zipfile.ZipFile(copied) as copied_zip:
                                member = csv_members[0]
                                target = Path(temp) / Path(member.filename).name
                                with copied_zip.open(member) as source, target.open('wb') as output:
                                    shutil.copyfileobj(source, output, length=1024 * 1024)
                            count, malformed = 0, 0
                            with target.open('r', encoding='utf-8-sig', newline='') as stream:
                                reader = csv.reader(stream, strict=True)
                                header = next(reader, None)
                                check(header == HEADER, 'CSV header matches all 33 expected columns in order')
                                for row in reader:
                                    count += 1
                                    if len(row) != len(HEADER):
                                        malformed += 1
                            check(count > 10000, f'CSV data rows: {count:,} (>10,000)')
                            check(malformed == 0, f'CSV rows with incorrect field count: {malformed:,}')
            except (OSError, ValueError, zipfile.BadZipFile, RuntimeError, csv.Error, UnicodeError) as exc:
                failures.append(f'Archive/CSV processing failed: {exc}')
                details.append(f'[FAIL] Archive/CSV processing failed: {exc}')
    else:
        failures.append('Cannot inspect backups without downloads directory')

    status = 'FAIL' if failures else ('WARNING' if warnings else 'PASS')
    stamp = dt.date.today().isoformat()
    body = '\n'.join([f'Brightspace All Grades Backup Verification', f'Date: {stamp}',
                      f'OVERALL STATUS: {status}', '', 'CHECKS:', *details, '',
                      'WARNINGS:', *(warnings or ['None']), '',
                      'FAILURES:', *(failures or ['None']), '',
                      'Temporary verification files are removed automatically.'])
    subject = f'[{status}] Brightspace All Grades Backup Verification - {stamp}'
    print(body)
    try:
        send_report(recipient, subject, body)
        print('Report handed to sendmail successfully.')
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f'ERROR: Could not send report: {exc}', file=sys.stderr)
        return 2
    return 1 if failures else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, help='Parent directory containing downloads/')
    parser.add_argument('email', help='Recipient email address')
    args = parser.parse_args()
    if not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', args.email) or '\n' in args.email:
        parser.error('Invalid recipient email address')
    if not args.directory.is_dir():
        parser.error('Directory does not exist')
    return verify(args.directory.resolve(), args.email)


if __name__ == '__main__':
    sys.exit(main())
