import csv
import os
import re
import shutil
import sys
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

# --- Configuration ---
SOURCE_CSV = "All Grades.csv" #The actual file will have the date it was generated in the filename
OUTPUT_DIR = Path("student_html_snapshots")
NUM_SHARDS = 64 # Shards allow for parallel processing and reasonable memory usage
SHARD_DIR = Path("temp_shards") # Temporary directory for sharded data

# Global Title Configuration
SNAPSHOT_TITLE = "Unofficial Brightspace Academic Snapshot"

# Filter Course Offering Code by term/dept (e.g., '2025-FW', '2025-SP')
# Leave as empty string r"" to run all records.
REGEX_SCOPE = r"" 

# --- System Adjustments for Brightspace Field Limits ---
max_int = sys.maxsize
while True:
    try:
        csv.field_size_limit(max_int)
        break
    except OverflowError:
        max_int = int(max_int / 10)

# Clean and rebuild workspace folders
if SHARD_DIR.exists():
    shutil.rmtree(SHARD_DIR)
SHARD_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def get_file_archive_date(file_path):
    """Retrieves the file modification date from the operating system filesystem."""
    try:
        timestamp = os.path.getmtime(file_path)
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(timestamp))
    except Exception:
        return time.strftime("%Y-%m-%d")


def phase_1_student_sharding():
    """Streams the mega CSV once, filters by scope, and shards rows grouped by Student ID."""
    print(f"--- Phase 1: Sharding Data by Student ID (Filter: '{REGEX_SCOPE}') ---")
    filter_regex = re.compile(REGEX_SCOPE) if REGEX_SCOPE else None
    
    total_rows = 0
    matched_rows = 0
    
    with open(SOURCE_CSV, mode='r', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        
        shard_files = {i: open(SHARD_DIR / f"shard_{i}.csv", 'w', newline='', encoding='utf-8') for i in range(NUM_SHARDS)}
        writers = {i: csv.DictWriter(shard_files[i], fieldnames=fieldnames) for i in range(NUM_SHARDS)}
        
        for w in writers.values():
            w.writeheader()
            
        try:
            for count, row in enumerate(reader):
                total_rows += 1
                stud_id = row['Org Defined Id'].strip()
                c_code = row['Course Offering Code'].strip()
                
                if not stud_id:
                    continue
                if filter_regex and not filter_regex.search(c_code):
                    continue
                
                matched_rows += 1
                
                # Deterministically bucket the student into a shard
                shard_idx = hash(stud_id) % NUM_SHARDS
                writers[shard_idx].writerow(row)
                
                if total_rows % 1000000 == 0:
                    print(f"  Scanned {total_rows // 1000000}M rows... Binned {matched_rows} student entries.")
        finally:
            for f_handle in shard_files.values():
                f_handle.close()
                
    print(f"Phase 1 Complete. Retained {matched_rows} student record segments.")


def generate_html_string(student_demographics, courses_dict, archive_date):
    """Generates an email-safe, clean, styled responsive HTML payload with expanded criteria."""
    first_name = student_demographics['First Name']
    last_name = student_demographics['Last Name']
    username = student_demographics['Username']
    org_id = student_demographics['OrgDefinedId']
    
    dynamic_header_text = f"{SNAPSHOT_TITLE} — {first_name} {last_name} ({org_id})"
    
    html = f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{dynamic_header_text}</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #333333; background-color: #f4f4f6; margin: 0; padding: 20px; }}
        .container {{ max-width: 1200px; min-width: 700px; margin: 0 auto; background: #ffffff; border-radius: 8px; box-shadow: 0 4px 10px rgba(0,0,0,0.05); overflow: hidden; border: 1px solid #e1e1e4; }}
        .header {{ background-color: #CC0000; color: #ffffff; padding: 30px; text-align: center; }}
        .header h1 {{ margin: 0; font-size: 20px; font-weight: 700; letter-spacing: -0.5px; line-height: 1.3; }}
        .header p {{ margin: 8px 0 0 0; opacity: 0.9; font-size: 14px; }}
        .archive-badge {{ display: inline-block; background: rgba(255,255,255,0.2); padding: 4px 12px; border-radius: 20px; font-size: 12px; margin-top: 12px; font-weight: 600; }}
        .meta-section {{ background-color: #fcfcfd; padding: 20px 30px; border-bottom: 1px solid #f0f0f3; font-size: 14px; color: #555555; }}
        .meta-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }}
        .course-card {{ padding: 25px 30px; border-bottom: 1px solid #f0f0f3; }}
        .course-title {{ font-size: 18px; color: #CC0000; font-weight: 700; margin: 0 0 5px 0; }}
        .course-meta {{ font-size: 13px; color: #666666; font-weight: 500; margin-bottom: 15px; text-transform: uppercase; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 14px; }}
        th {{ text-align: left; padding: 10px; background-color: #f8f9fa; color: #444444; font-weight: 600; border-bottom: 2px solid #e9ecef; }}
        td {{ padding: 12px 10px; border-bottom: 1px solid #eeeeee; color: #495057; vertical-align: top; }}
        .item-meta-info {{ font-size: 11px; color: #777777; margin-top: 4px; font-weight: 500; }}
        .comment-box {{ background-color: #f9fafb; border-left: 3px solid #CC0000; padding: 8px 12px; margin-top: 8px; font-size: 12.5px; color: #4b5563; border-radius: 0 4px 4px 0; }}
        .grade-val {{ font-weight: 700; color: #212529; text-align: right; white-space: nowrap; font-size: 15px; }}
        .timestamp-val {{ font-size: 10px; color: #a0aec0; text-align: right; margin-top: 4px; font-weight: 400; }}
        .text-right {{ text-align: right; }}
        .footer {{ background-color: #f8f9fa; padding: 20px 30px; text-align: center; font-size: 12px; color: #777777; border-top: 1px solid #eeeeee; }}
        .footer p {{ margin: 5px 0; }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>{dynamic_header_text}</h1>
            <p>Your academic continuity record retrieved from central archive snapshot</p>
            <div class="archive-badge">Source Archive Date: {archive_date}</div>
        </div>
        
        <div class="meta-section">
            <div class="meta-grid">
                <div><strong>Student Name:</strong> {first_name} {last_name}</div>
                <div><strong>Login ID:</strong> {username}</div>
                <div><strong>Student ID:</strong> {org_id}</div>
                <div><strong>Status:</strong> Administrative Backup Verification</div>
            </div>
        </div>
        
        <div class="content">
        """
        
    for c_code, course_data in courses_dict.items():
        # Display Course Code alongside Section Name natively
        section_display = f" &bull; {course_data['section']}" if course_data['section'] else ""
        
        html += f"""
            <div class="course-card">
                <div class="course-title">{course_data['name']}</div>
                <div class="course-meta">{c_code}{section_display}</div>
                <table>
                    <thead>
                        <tr>
                            <th>Grade Item Details</th>
                            <th class="text-right">Score / Scale</th>
                        </tr>
                    </thead>
                    <tbody>"""
                    
        for item in course_data['items']:
            score_display = item['numerator']
            if item['denominator']:
                score_display = f"{item['numerator']} / {item['denominator']}"
            elif item['raw_val']:
                score_display = item['raw_val']
            
            # Combine Weight and Category Name into a unified sub-label line
            meta_segments = []
            if item['weight']:
                meta_segments.append(f"Weight: {item['weight']}%")
            if item['category']:
                meta_segments.append(f"Category: {item['category']}")
                
            metadata_html = ""
            if meta_segments:
                metadata_html = f'<div class="item-meta-info">{" &bull; ".join(meta_segments)}</div>'
                
            timestamp_html = ""
            if item['mod_date']:
                clean_ts = item['mod_date'].split('T')[0] if 'T' in item['mod_date'] else item['mod_date']
                timestamp_html = f'<div class="timestamp-val">Updated: {clean_ts}</div>'
                
            comment_html = ""
            if item['comments']:
                comment_html = f'<div class="comment-box"><strong>Feedback:</strong> {item["comments"]}</div>'
            
            html += f"""
                        <tr>
                            <td>
                                <div><strong>{item['name']}</strong></div>
                                {metadata_html}
                                {comment_html}
                            </td>
                            <td class="text-right">
                                <div class="grade-val">{score_display}</div>
                                {timestamp_html}
                            </td>
                        </tr>"""
                        
        html += """
                    </tbody>
                </table>
            </div>"""
            
    html += f"""
        </div>
        <div class="footer">
            <p><strong>Unofficial Automated Verification Copy.</strong></p>
            <p>These records are based on snapshot created on {time.strftime("%Y-%m-%d")}.</p>
        </div>
    </div>
</body>
</html>
"""
    return html


def phase_2_generate_html_reports(shard_info):
    """Parses a shard file and builds comprehensive, multi-course HTML portfolios per student."""
    shard_path, archive_date = shard_info
    students = {}
    
    with open(shard_path, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            stud_id = row['Org Defined Id'].strip()
            username = row['Username'].strip()
            
            if not stud_id or not username:
                continue
                
            if stud_id not in students:
                students[stud_id] = {
                    'demographics': {
                        'OrgDefinedId': stud_id,
                        'Username': username,
                        'First Name': row['First Name'].strip(),
                        'Last Name': row['Last Name'].strip(),
                    },
                    'courses': {}
                }
                
            c_code = row['Course Offering Code'].strip()
            if c_code not in students[stud_id]['courses']:
                students[stud_id]['courses'][c_code] = {
                    'name': row['Course Offering Name'].strip(),
                    'section': row['Course Section Name'].strip(),  # Captured natively
                    'items': []
                }
                
            students[stud_id]['courses'][c_code]['items'].append({
                'name': row['Grade Item Name'].strip(),
                'category': row['Grade Item Category Name'].strip(),
                'numerator': row['Points Numerator'].strip(),
                'denominator': row['Points Denominator'].strip(),
                'raw_val': row['Grade Value'].strip(),
                'weight': row['Grade Item Weight'].strip(),       
                'comments': row['Grade Comments'].strip(),         
                'mod_date': row['Grade Last Modified'].strip()      
            })
            
    for stud_id, data in students.items():
        clean_user = "".join(c for c in data['demographics']['Username'] if c.isalnum() or c in ('-', '_'))
        html_filename = OUTPUT_DIR / f"{stud_id}_{clean_user}_snapshot.html"
        
        html_content = generate_html_string(data['demographics'], data['courses'], archive_date)
        
        with open(html_filename, 'w', encoding='utf-8') as html_out:
            html_out.write(html_content)


def main():
    start_time = time.time()
    
    archive_date = get_file_archive_date(SOURCE_CSV)
    print(f"Detected Source CSV Update Timestamp: {archive_date}")
    
    phase_1_student_sharding()
    
    print("--- Phase 2: Compiling Individual Student HTML Snapshots ---")
    shard_files = [f for f in SHARD_DIR.glob("*.csv") if f.stat().st_size > 200]
    
    if not shard_files:
        print("No matching data discovered for this scope filter configuration.")
        shutil.rmtree(SHARD_DIR)
        return

    execution_payloads = [(shard, archive_date) for shard in shard_files]

    with ThreadPoolExecutor(max_workers=os.cpu_count()) as executor:
        executor.map(phase_2_generate_html_reports, execution_payloads)
        
    shutil.rmtree(SHARD_DIR)
    print(f"\n--- HTML Snapshot Engine Complete in {(time.time() - start_time)/60:.2f} minutes! ---")
    print(f"Artifacts successfully exported to: '{OUTPUT_DIR.resolve()}'")


if __name__ == "__main__":
    main()