"""Recovery script for processing Brightspace All Grades CSV exports.

This script converts the massive All Grades CSV file into course-specific
outputs for academic continuity purposes.
"""

import csv
import os
import re
import shutil
import sys
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

# --- Configuration ---
# Filter Course Offering Code by term/dept (e.g., '2025-FW' or '2025-SP')
# allows for testing and prioritizing recent terms
# Leave empty string r"" to run all terms.
REGEX_SCOPE = r""

SOURCE_CSV = "All Grades.csv" #The actual file will have the date it was generated in the filename
OUTPUT_DIR = Path("recovered_grades")
NUM_SHARDS = 64 # Shards allow for parallel processing and reasonable memory usage
SHARD_DIR = Path("temp_shards") # Temporary directory for sharded data
EMAIL_DOMAIN = "" # Leave blank to omit Email column, or set to domain like "brocku.ca"

# BRIGHTSPACE DATA HUB: ALL GRADES RECOVERY SCRIPT
# ================================================
# Purpose:
#   Converts the "All Grades" Data Hub CSV (one row per grade item) into 2 files per OrgID-Course Offering Code:
#    1. A forensic 'details' log for each course.
#    2. A 'gradebook' CSV formatted for Brightspace Import (one row per student) for each course, with that silly trailing #.

# --- System Adjustments for Brightspace's large values in the comments column ---
max_int = sys.maxsize
while True:
    try:
        csv.field_size_limit(max_int)
        break
    except OverflowError:
        max_int = int(max_int / 10)

# Ensure clean directories
if SHARD_DIR.exists():
    shutil.rmtree(SHARD_DIR)
SHARD_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def sanitize_filename(name):
    """Sanitizes strings to be filesystem-safe."""
    return re.sub(r'[\\/*?:"<>|]', "_", str(name)).strip()


def phase_1_sharding():
    """Streams the massive file ONCE, applies regex filters, and bins data into shards."""
    print(f"--- Phase 1: Filtering and Sharding Mega CSV (Filter: '{REGEX_SCOPE}') ---")

    filter_regex = re.compile(REGEX_SCOPE) if REGEX_SCOPE else None
    matched_rows = 0
    total_rows = 0

    with open(SOURCE_CSV, mode='r', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames

        shard_files = {
            i: open(SHARD_DIR / f"shard_{i}.csv", 'w', newline='', encoding='utf-8')
            for i in range(NUM_SHARDS)
        }
        writers = {
            i: csv.DictWriter(shard_files[i], fieldnames=fieldnames)
            for i in range(NUM_SHARDS)
        }

        for w in writers.values():
            w.writeheader()

        try:
            for row in reader:
                total_rows += 1
                c_id = row['Course Offering Id']
                c_code = row['Course Offering Code']

                if not c_id:
                    continue

                if filter_regex and not filter_regex.search(c_code):
                    continue

                matched_rows += 1
                shard_idx = hash(c_id) % NUM_SHARDS
                writers[shard_idx].writerow(row)

                if total_rows % 1000000 == 0:
                    print(
                        f"  Scanned {total_rows // 1000000}M rows... "
                        f"Kept {matched_rows} rows matching filter."
                    )

        finally:
            for f_handle in shard_files.values():
                f_handle.close()

    print(f"Phase 1 Complete. Retained {matched_rows} out of {total_rows} total rows.")


def phase_2_process_shard(shard_path):
    """Processes an isolated shard file and pivots data precisely matching Brightspace Schema."""
    courses = {}

    with open(shard_path, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            c_id = row['Course Offering Id']
            if c_id not in courses:
                courses[c_id] = []
            courses[c_id].append(row)

    for c_id, rows in courses.items():
        if not rows:
            continue

        code = sanitize_filename(rows[0]['Course Offering Code'])
        base_name = f"{c_id}-{code}"

        # 1. Output Forensic Details Log
        details_path = OUTPUT_DIR / f"{base_name}-grade-details.csv"
        with open(details_path, 'w', newline='', encoding='utf-8') as df_out:
            writer = csv.DictWriter(df_out, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)

        # 2. Extract layout definitions and user values
        student_records = {}
        course_grade_items = {}  # header_name -> {'category': cat, 'denom': float, 'is_text': bool}
        course_categories = set()

        for row in rows:
            org_id = f"#{row['Org Defined Id']}"
            if not row['Org Defined Id'] or not row['Username']:
                continue

            item_name = row['Grade Item Name'].strip()
            category = row['Grade Item Category Name'].strip()
            denom = row['Points Denominator'].strip()
            obj_type = row['Grade Object Type'].strip().lower()

            # Instantiate student row structure
            if org_id not in student_records:
                demographics = {
                    'OrgDefinedId': org_id,
                    'Username': f"#{row['Username']}",
                    'Last Name': row['Last Name'],
                    'First Name': row['First Name']
                }
                if EMAIL_DOMAIN:
                    demographics['Email'] = f"{row['Username']}@{EMAIL_DOMAIN}"
                student_records[org_id] = {
                    'demographics': demographics,
                    'grades': {},
                    'final_calculated': {'Numerator': '', 'Denominator': ''}
                }

            # Intercept Final Grade objects to separate global columns
            if "final calculated grade" in item_name.lower() or "calculated final grade" in item_name.lower():
                if row['Points Numerator'].strip():
                    student_records[org_id]['final_calculated']['Numerator'] = row['Points Numerator'].strip()
                if denom:
                    student_records[org_id]['final_calculated']['Denominator'] = denom
                continue

            # Determine column format (Text Grade vs Points Grade)
            is_text = "text" in obj_type or not denom

            if is_text:
                header = f"{item_name} Text Grade <Text>"
                if header not in course_grade_items:
                    course_grade_items[header] = {'category': '', 'denom': 0.0, 'is_text': True}
                student_records[org_id]['grades'][header] = row['Grade Value'].strip()
            else:
                denom_display = denom[:-3] if denom.endswith('.00') else denom
                if category:
                    header = (
                        f"{item_name} Points Grade "
                        f"<Numeric MaxPoints:{denom_display} Category:{category}>"
                    )
                    course_categories.add(category)
                else:
                    header = f"{item_name} Points Grade <Numeric MaxPoints:{denom_display}>"

                if header not in course_grade_items:
                    try:
                        d_val = float(denom)
                    except ValueError:
                        d_val = 0.0
                    course_grade_items[header] = {'category': category, 'denom': d_val, 'is_text': False}

                student_records[org_id]['grades'][header] = row['Points Numerator'].strip()

        # Sort elements alphabetically for deterministic column orders
        sorted_grade_headers = sorted(list(course_grade_items.keys()))
        sorted_categories = sorted(list(course_categories))

        subtotal_headers = []
        for cat in sorted_categories:
            subtotal_headers.extend([f"{cat} Subtotal Numerator", f"{cat} Subtotal Denominator"])

        # Compile exact column configuration array
        base_headers = ['OrgDefinedId', 'Username', 'Last Name', 'First Name']
        if EMAIL_DOMAIN:
            base_headers.append('Email')
        final_headers = (
            base_headers +
            sorted_grade_headers +
            subtotal_headers +
            ['Calculated Final Grade Numerator', 'Calculated Final Grade Denominator', 'End-of-Line Indicator']
        )

        # 3. Stream the clean pivoted matrix out to CSV
        gradebook_path = OUTPUT_DIR / f"{base_name}-gradebook.csv"
        with open(gradebook_path, 'w', newline='', encoding='utf-8') as gb_out:
            writer = csv.DictWriter(gb_out, fieldnames=final_headers)
            writer.writeheader()

            for org_id, record in student_records.items():
                # Dynamically calculate student subtotals based on category tags
                subtotal_vals = {}
                for cat in sorted_categories:
                    cat_num_sum = 0.0
                    cat_den_sum = 0.0
                    has_cat_data = False

                    for h, meta in course_grade_items.items():
                        if meta['category'] == cat and not meta['is_text']:
                            grade_str = record['grades'].get(h, '').strip()
                            if grade_str:
                                try:
                                    cat_num_sum += float(grade_str)
                                    cat_den_sum += meta['denom']
                                    has_cat_data = True
                                except ValueError:
                                    pass

                    if has_cat_data:
                        subtotal_vals[f"{cat} Subtotal Numerator"] = (
                            int(cat_num_sum) if cat_num_sum.is_integer() else round(cat_num_sum, 2)
                        )
                        subtotal_vals[f"{cat} Subtotal Denominator"] = (
                            int(cat_den_sum) if cat_den_sum.is_integer() else round(cat_den_sum, 2)
                        )
                    else:
                        subtotal_vals[f"{cat} Subtotal Numerator"] = ''
                        subtotal_vals[f"{cat} Subtotal Denominator"] = ''

                # Merge row fragments
                row_data = {**record['demographics']}

                for h in sorted_grade_headers:
                    row_data[h] = record['grades'].get(h, '')

                for sub_h, val in subtotal_vals.items():
                    row_data[sub_h] = val

                row_data['Calculated Final Grade Numerator'] = record['final_calculated']['Numerator']
                row_data['Calculated Final Grade Denominator'] = record['final_calculated']['Denominator']
                row_data['End-of-Line Indicator'] = '#'

                writer.writerow(row_data)


def main():
    """Main function to process All Grades CSV and generate course-specific outputs."""
    start_time = time.time()
    phase_1_sharding()

    print("--- Phase 2: Building Pivoted Gradebooks Concurrently ---")
    shard_files = [f for f in SHARD_DIR.glob("*.csv") if f.stat().st_size > 200]

    if not shard_files:
        print("No data matched your filter criteria. Exiting.")
        shutil.rmtree(SHARD_DIR)
        return

    with ThreadPoolExecutor(max_workers=os.cpu_count()) as executor:
        executor.map(phase_2_process_shard, shard_files)

    shutil.rmtree(SHARD_DIR)
    print(f"\n--- Recovery Successful in {(time.time() - start_time)/60:.2f} minutes! ---")


if __name__ == "__main__":
    main()
