
import os
import csv
import shutil
import sqlite3

# 1. Verify input files exist in the current folder
if not os.path.exists("smartwatch_raw.csv") or not os.path.exists("cleaned_smartwatch.csv"):
    print("ERROR: Make sure smartwatch_raw.csv and cleaned_smartwatch.csv are in this folder!")
    exit()

# 2. Simulate Encrypted Cloud Storage Buckets (raw/ vs processed/)
os.makedirs("s3_bucket/raw", exist_ok=True)
os.makedirs("s3_bucket/processed", exist_ok=True)

shutil.copy("smartwatch_raw.csv", "s3_bucket/raw/smartwatch_raw.csv")
shutil.copy("cleaned_smartwatch.csv", "s3_bucket/processed/cleaned_smartwatch.csv")
print("Uploaded files to simulated S3 buckets (raw/ and processed/) successfully.")

# 3. Simulate AWS IAM Role-Based Access Control (Doctor vs Analyst)
IAM_POLICY = {
    "Doctor_User": {"raw": "ALLOW", "processed": "ALLOW"},
    "Analyst_User": {"raw": "DENY", "processed": "ALLOW"}
}

def check_s3_access(user, folder):
    decision = IAM_POLICY[user][folder]
    print(f"[IAM AUDIT] User: {user} | Target: s3://cst4067-smartwatch/{folder}/ | Result: {decision}")
    if decision == "DENY":
        raise PermissionError(f"AccessDenied: {user} is explicitly blocked by IAM policy from reading /raw/!")
    return os.listdir(f"s3_bucket/{folder}")

print("\n--- TEST 1: IAM ROLE-BASED ACCESS CONTROL ---")
print("Doctor reading /raw/:", check_s3_access("Doctor_User", "raw"))
print("Analyst reading /processed/:", check_s3_access("Analyst_User", "processed"))

try:
    check_s3_access("Analyst_User", "raw")
except PermissionError as err:
    print("SECURITY PROOF CAPTURED ->", err)

# 4. Load Cleaned Data into SQL Database (SQLite) & Run Privacy Queries
conn = sqlite3.connect("smartwatch_warehouse.db")
cur = conn.cursor()

cur.execute("DROP TABLE IF EXISTS cleaned_health_logs")
cur.execute("""
CREATE TABLE cleaned_health_logs (
    event_id TEXT,
    timestamp TEXT,
    heart_rate INTEGER,
    steps INTEGER,
    patient_token TEXT,
    is_alert INTEGER,
    event_date TEXT
)
""")

with open("s3_bucket/processed/cleaned_smartwatch.csv", "r") as f:
    reader = csv.DictReader(f)
    data = [(r["event_id"], r["timestamp"], int(r["heart_rate"]), int(r["steps"]),
             r["patient_token"], int(r["is_alert"]), r["event_date"]) for r in reader]

cur.executemany("INSERT INTO cleaned_health_logs VALUES (?, ?, ?, ?, ?, ?, ?)", data)
conn.commit()

print("\n--- TEST 2: SQL DAILY ALERT SUMMARY (Expected Total = 15) ---")
total = 0
for row in cur.execute("SELECT event_date, SUM(is_alert) FROM cleaned_health_logs GROUP BY event_date ORDER BY event_date"):
    print(f"Date: {row[0]} | Daily Alerts: {row[1]}")
    total += row[1]
print(f"Total Alerts Across All Dates: {total}")

print("\n--- TEST 3: SQL PRIVACY RULE (GROUP COUNT >= 3) ---")
privacy_sql = """
SELECT event_date, COUNT(DISTINCT patient_token) AS unique_patients, ROUND(AVG(heart_rate), 1) AS avg_hr
FROM cleaned_health_logs
GROUP BY event_date
HAVING COUNT(DISTINCT patient_token) >= 3
ORDER BY event_date
"""
for row in cur.execute(privacy_sql):
    print(f"Date: {row[0]} | Unique Patients: {row[1]} | Avg Heart Rate: {row[2]} bpm")

conn.close()
