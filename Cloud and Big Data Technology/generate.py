import csv
import random
from datetime import datetime, timedelta

rows = []
patients = [
    ("Riya Chaudhary", "P001"),
    ("Gk Reddy", "P002"),
    ("Abhiram Vk", "P003"),
    ("Pooja Subedi", "P004"),
    ("Preeti Adhikari", "P005")
]
base_time = datetime(2026, 12, 20, 8, 0, 0)

# 1. Generate 500 normal readings (heart rate 60-110 bpm)
for i in range(1, 501):
    name, pid = random.choice(patients)
    ts = (base_time + timedelta(minutes=i * 10)).strftime("%Y-%m-%d %H:%M:%S")
    rows.append([f"EVT-{i:04d}", name, pid, ts, random.randint(60, 110), random.randint(10, 400)])

# 2. Inject 15 known alert readings (heart rate 125-165 bpm)
for i in range(501, 516):
    name, pid = random.choice(patients)
    ts = (base_time + timedelta(minutes=i * 10)).strftime("%Y-%m-%d %H:%M:%S")
    rows.append([f"EVT-{i:04d}", name, pid, ts, random.randint(125, 165), random.randint(0, 50)])

# 3. Inject 20 exact duplicate records from the first 20 rows
duplicates = rows[:20]
rows.extend(duplicates)
random.shuffle(rows)

with open("smartwatch_raw.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["event_id", "patient_name", "patient_id", "timestamp", "heart_rate", "steps"])
    writer.writerows(rows)

print(f"Generated {len(rows)} rows | Expected unique: 515 | Expected alerts: 15")