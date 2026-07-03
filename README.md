# Brock University Brightspace All Grades Backup and Recovery

This repository provides automated backup and recovery tools for Brock University's Learning Management System (LMS), D2L Brightspace. It ensures some academic continuity by maintaining institutional copies of grade data in case of temporary or extended denial of access to the Brightspace instance.

This script does NOT extract submitted artifacts or files from Brightspace - it only extracts grade data.

## Overview

The system consists of two main components:

1. **Daily Export Script** (`main.py`) - Automatically downloads the All Grades report from Brightspace Data Hub and stores it within institutional infrastructure
2. **Recovery Script** (`recover_all_grades.py`) - Processes the exported data to create course-specific CSV files for academic continuity

## Background

The All Grades dataset is a Brightspace Data Hub Advanced Data Set that returns grades for all gradable items for all learners across course offerings. In a disaster scenario, the 2Gig+ All Grades CSV file serves as both:
- A forensic record of student work to base recovery efforts on
- A complete enrollment record

## Daily Export Script

### Purpose
Automatically downloads the All Grades report (covering the last 4 years) from Brightspace and maintains the latest 3 reports within institutional storage.

### Setup
1. Create a Python virtual environment and install dependencies:
   ```bash
   python -m .venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. Configure environment variables in a `.env` file:
   - `bspace_url` - Brightspace instance URL
   - `client_id` - API client ID
   - `client_secret` - API client secret
   - `refresh_token` - OAuth refresh token
   - `scope` - OAuth scope
   - `data_set_id` - Data Hub dataset ID for All Grades

### Obtaining OAuth 2.0 Credentials

The script requires OAuth 2.0 credentials to authenticate with the Brightspace API. You will need:

1. **Client ID and Client Secret**: These are obtained by registering your application with your Brightspace instance. Contact your Brightspace administrator or IT department to register an API client for this backup system.

2. **Refresh Token**: The OAuth 2.0 refresh token is used to obtain access tokens without user interaction. To obtain a refresh token:
   - Follow the official Brightspace documentation: [How to obtain an OAuth 2.0 Refresh Token](https://community.d2l.com/brightspace/kb/articles/1196-how-to-obtain-an-oauth-2-0-refresh-token)
   - The process typically involves:
     - Creating an API client registration in your Brightspace instance
     - Using the client credentials to authorize and obtain an initial refresh token
     - Storing the refresh token securely in your `.env` file

3. **Scope**: The OAuth scope defines what permissions the application has. This should be configured based on the Data Hub API requirements for accessing the All Grades dataset.

4. **Dataset ID**: The Data Hub dataset ID for the All Grades report can be found in your Brightspace Data Hub configuration or obtained from your Brightspace administrator.

5. Place the following files in the same directory:
   - `main.py`
   - `d2l_functions.py`
   - `logger_config.py`

6. Schedule as a cron job for daily execution, something like:
```cron
@daily cd /path/to/working-dir; source .venv/bin/activeate; python main.py
```

### Operation
- Downloads All Grades report via Brightspace API
- Stores reports in the `downloads/` directory
- Maintains only the latest 3 reports, automatically deleting older ones
- Logs all activity to `logs/all-grades-logs.log`

## Recovery Script

### Purpose
Processes the massive All Grades CSV file to create course-specific outputs for instructors and administrators. This enables academic continuity by providing accessible grade data even without Brightspace access. It may also provide an enrollment record.

This tool is designed to support Brock University's disaster recovery and academic continuity planning by:
- Maintaining independent copies of critical grade data
- Enabling rapid response to Brightspace outages
- Creating accessible grade records during service disruptions that can be distributed to instructors
- Supporting data restoration when Brightspace access is restored


### Outputs
For each course offering, the script generates:

1. **Forensic Details Log** (`{OrgID}-{CourseCode}-grade-details.csv`)
   - One row per grade item per student
   - Includes grade values, comments, and grader information
   - Useful for forensic analysis and detailed auditing

2. **Gradebook CSV** (`{OrgID}-{CourseCode}-gradebook.csv`)
   - One row per student with all graded items in columns
   - Formatted for Brightspace import with proper end-of-line indicators (`#`)
   - Ready for instructor review or re-import into restored course offerings

### Setup
1. Ensure Python dependencies are installed (same as daily export script)
2. Place `recover_all_grades.py` in the same directory as the exported All Grades CSV file
3. Configure options at the top of the script:
   - `SOURCE_CSV` - Path to the All Grades CSV file
   - `OUTPUT_DIR` - Directory for recovered files
   - `REGEX_SCOPE` - Filter by term/department (e.g., `r"2025-SP"`)
   - `NUM_SHARDS` - Parallel processing shards (default: 64)

### Operation
- Uses sharding and parallel processing to handle large files efficiently
- Filters by course offering code (term/department) if specified
- Processes data in two phases:
  1. **Phase 1**: Filters and shards the massive CSV file
  2. **Phase 2**: Builds pivoted gradebooks concurrently
- Typical processing time: a few minutes for a 2GB file

### Running the Script
```bash
python recover_all_grades.py
```

The script can be run from any location as long as it has access to the All Grades CSV file.

#### Verification

To verify the script is working correctly there are two primary options:

1. Select an exported gradbook file and import it into Brightspace to verify the data is correct. This will be potentially destructive if done on a live course offering. You can not confirm the import to simply verify formatting.
2. Compare the generated files with a CSV export from Brightspace to ensure the data is correct. This will likely require oppening the files in a spreadsheet application to either verify through visual inspection or using formulas to compare the data. Or you can requences the columns to match, then on the command line run diff command, for example:
```bash
diff --strip-trailing-cr TOUR-2P32-D03-S01-ASY_GradesExport_2025-07-03-13-04.csv 207334-2025-FW-D03-S01-TOUR-2P32-ASY-gradebook.csv 
```
## Requirements

- Python 3.x
- Dependencies listed in `requirements.txt`:
  - `python-dotenv` - Environment variable management
  - `requests` - HTTP library for API calls

## Security Considerations

- API credentials should be stored securely in environment variables
- Access to the downloaded grade data should be restricted to authorized personnel
- Consider encrypting stored reports if they contain highly sensitive data