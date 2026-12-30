
import csv
from collections import defaultdict

# MAPPER: Emit (event_date, 1) for every alert row
mapped_pairs = []
with open("cleaned_smartwatch.csv", "r") as f:
    reader = csv.DictReader(f)
    for row in reader:
        if int(row["is_alert"]) == 1:
            mapped_pairs.append((row["event_date"], 1))

# SHUFFLE & SORT: Group alerts by date
grouped_alerts = defaultdict(list)
for date, count in mapped_pairs:
    grouped_alerts[date].append(count)

# REDUCER: Sum daily alert counts
print("\n--- MAPREDUCE DAILY ALERT OUTPUT ---")
total_alerts = 0
for date in sorted(grouped_alerts.keys()):
    daily_sum = sum(grouped_alerts[date])
    total_alerts += daily_sum
    print(f"{date}\t{daily_sum} alerts")

print(f"Total alerts detected: {total_alerts} (Expected: 15)\n")