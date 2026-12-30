# Smartwatch Health Data Pipeline: Cloud & Big Data Technology Project

> **Who is this for?** Anyone, including people who have never written code.
> Every technical idea comes with a **💡 In plain words** explanation. You can skip the code blocks and still follow the whole story.

---

## Table of Contents

1. [The story: what this project does](#1-the-story-what-this-project-does)
2. [Mini dictionary: words you'll see](#2-mini-dictionary-words-youll-see)
3. [The big picture (diagram)](#3-the-big-picture-diagram)
4. [What's in the folder](#4-whats-in-the-folder)
5. [How to run it](#5-how-to-run-it)
6. [Step 1: `generate.py` (making the data)](#6-step-1--generatepy-making-the-data)
7. [Step 2: `spark_clean.py` (cleaning and protecting the data)](#7-step-2--spark_cleanpy-cleaning-and-protecting-the-data)
8. [Step 3: `mapreduce_alert.py` (counting alerts per day)](#8-step-3--mapreduce_alertpy-counting-alerts-per-day)
9. [Step 4: `run_security_and_sql.py` (storage, access control and reports)](#9-step-4--run_security_and_sqlpy-storage-access-control-and-reports)
10. [How the data changes at each stage](#10-how-the-data-changes-at-each-stage)
11. [How we prove it works (the tests)](#11-how-we-prove-it-works-the-tests)
12. [This simulation vs. a real cloud system](#12-this-simulation-vs-a-real-cloud-system)
13. [Limitations and honest notes](#13-limitations-and-honest-notes)

---

## 1. The story: what this project does

Imagine a small clinic. Five patients wear **smartwatches** that measure their **heart rate** and **step count** every few minutes. All of these readings are sent to the clinic's computer system.

The clinic has three problems:

1. **The data is messy.** Sometimes the watch sends the same reading twice, so there are duplicates.
2. **The data is private.** It contains patients' real names and IDs. Not everyone at the clinic should see that.
3. **Doctors need warnings.** If someone's heart is racing dangerously, the system should raise an **alert**.

This project builds a small **data pipeline** to solve all three. A pipeline is a chain of steps, where the output of one step becomes the input of the next. It runs on one laptop but copies how big cloud systems (like Amazon Web Services) work:

| Step | Script | What it does, in one sentence |
|---|---|---|
| 1 | `generate.py` | Creates realistic fake smartwatch readings, including some planted problems. |
| 2 | `spark_clean.py` | Removes duplicates, hides patient identities and marks dangerous heart rates. |
| 3 | `mapreduce_alert.py` | Counts how many alerts happened each day, using the "MapReduce" method. |
| 4 | `run_security_and_sql.py` | Stores files in a fake cloud bucket, controls who may read what, loads data into a database and runs privacy-safe reports. |

> 💡 **In plain words:** Think of a factory line. Raw material (messy data) goes in at one end. Each station does one job (clean it, hide private details, count warnings, lock it in a safe). A useful, safe product comes out at the other end.

---

## 2. Mini dictionary: words you'll see

| Word | What it really means | Everyday comparison |
|---|---|---|
| **Data / dataset** | A collection of recorded facts. | A notebook full of measurements. |
| **CSV file** | A plain text file where each line is a row and commas separate the columns. Opens in Excel. | A spreadsheet saved in its simplest form. |
| **Row / record / event** | One single reading (one patient, one moment). | One line in the notebook. |
| **Column / field** | One type of information (e.g. heart rate). | One column heading in a spreadsheet. |
| **bpm** | Beats per minute, the unit for heart rate. A normal resting heart rate is about 60–100 bpm. | How fast your heart is "ticking". |
| **Python** | The programming language all the scripts are written in. | The language the instructions are written in. |
| **Script** | A file of instructions the computer follows from top to bottom. | A recipe. |
| **Big Data** | Data too large or fast for one normal computer, so special tools are used. | So much paperwork you need a whole team, not one clerk. |
| **Apache Spark (PySpark)** | A popular Big Data tool that splits work across many processors or computers. PySpark is its Python version. | A team of clerks sharing a huge pile of paperwork. |
| **MapReduce** | A classic method for processing huge data: *Map* (tag each item), *Shuffle* (group the tags), *Reduce* (add up each group). | Counting votes: every booth tallies its own votes, the tallies are sorted by candidate, then each candidate's tallies are added up. |
| **Deduplication** | Removing repeated copies of the same record. | Throwing away photocopies so only the original remains. |
| **Hashing / SHA-256** | A math function that turns any text into a fixed, scrambled code. The same input always gives the same code, but you can't reverse it. | A fingerprint. It identifies someone, but you can't rebuild the person from it. |
| **Pseudonymization** | Replacing real identities with codes, so records can still be linked without revealing who the person is. | Calling patients "Patient #7F3A" instead of by their name. |
| **Cloud / AWS** | Renting computers and storage from a company (like Amazon Web Services) over the internet. | Renting a storage unit instead of building a shed. |
| **S3 bucket** | Amazon's online file storage. A "bucket" is a top-level folder. | A labelled storage box in a warehouse. |
| **IAM (Identity and Access Management)** | Amazon's system that decides *who* is allowed to do *what*. | Key cards: a doctor's card opens more doors than a visitor's. |
| **Role-Based Access Control (RBAC)** | Permissions are given by job role (Doctor, Analyst), not person by person. | "All nurses can enter Ward B" instead of listing each nurse by name. |
| **Database / SQL / SQLite** | A database stores data in organized tables. SQL is the language for asking it questions. SQLite is a small database that lives in a single file. | A super-organized filing cabinet, and the language you use to ask the librarian for files. |
| **Data warehouse** | A database designed for reports and analysis. | The archive room where reports are produced. |
| **k-anonymity (group-size rule)** | Only show summaries of groups large enough (here: at least 3 people) that no single person can be singled out. | Reporting "the average salary of this team of 10", never "of this team of 1". |

---

## 3. The big picture (diagram)

This diagram shows the whole application from start to finish.

```mermaid
flowchart TD
    A["Step 1: generate.py<br/>Create fake smartwatch readings"] --> B[("smartwatch_raw.csv<br/>535 rows<br/>real names + IDs<br/>20 duplicates")]

    B --> C["Step 2: spark_clean.py<br/>Apache Spark"]
    C --> C1["Remove duplicates"]
    C1 --> C2["Hide identity<br/>SHA-256 token"]
    C2 --> C3["Flag alerts<br/>heart rate above 120"]
    C3 --> D[("cleaned_smartwatch.csv<br/>515 rows<br/>no names, 15 alerts")]

    D --> E["Step 3: mapreduce_alert.py<br/>Map, Shuffle, Reduce"]
    E --> E1["Report: alerts per day"]

    B --> F["Step 4: run_security_and_sql.py"]
    D --> F
    F --> G1[("s3_bucket/raw/<br/>sensitive copy")]
    F --> G2[("s3_bucket/processed/<br/>safe copy")]
    G1 --> H{"IAM access check"}
    G2 --> H
    H -->|"Doctor: allowed raw + processed"| I1["Doctor reads files"]
    H -->|"Analyst: processed only"| I2["Analyst reads safe files"]
    H -->|"Analyst tries raw"| I3["ACCESS DENIED"]
    G2 --> J[("smartwatch_warehouse.db<br/>SQLite database")]
    J --> K1["Report: daily alert summary"]
    J --> K2["Report: privacy-safe averages<br/>only groups of 3+ patients"]
```

> 💡 **In plain words:** Step 1 makes the "raw ingredients". Step 2 cleans them and hides who they belong to. Step 3 counts the warnings. Step 4 puts everything in locked storage, checks who is allowed in, and produces reports from a database.

---

## 4. What's in the folder

```
cloud-and-big-data/
├── README.md                          ← this document
└── Cloud and Big Data Technology/
    ├── generate.py                    ← Step 1: makes the fake data
    ├── spark_clean.py                 ← Step 2: cleans + anonymizes with Spark
    ├── mapreduce_alert.py             ← Step 3: counts alerts per day
    ├── run_security_and_sql.py        ← Step 4: storage, access control, SQL reports
    │
    ├── smartwatch_raw.csv             ← OUTPUT of Step 1 (535 rows, contains names)
    ├── cleaned_smartwatch.csv         ← OUTPUT of Step 2 (515 rows, no names)
    ├── smartwatch_warehouse.db        ← OUTPUT of Step 4 (the SQLite database)
    └── s3_bucket/                     ← OUTPUT of Step 4 (the pretend cloud storage)
        ├── raw/smartwatch_raw.csv           (copy of the sensitive file)
        └── processed/cleaned_smartwatch.csv (copy of the safe file)
```

There are two kinds of files:
- **`.py` files** are the *instructions* (code).
- **`.csv`, `.db` and the `s3_bucket` folder** are the *results* the code produced. They are included so you can look at the outputs without running anything.

---

## 5. How to run it

### What you need installed

| Tool | Why |
|---|---|
| **Python 3** | Runs all the scripts. |
| **Java (JDK 8, 11 or 17)** | Spark is built on Java, so it needs Java to run. |
| **PySpark** and **pandas** | Install with `pip install pyspark pandas`. |

Everything else (`csv`, `random`, `sqlite3`, `shutil`, `os`, `collections`, `datetime`) comes built into Python.

### Run order

Open a terminal **inside** the `Cloud and Big Data Technology` folder (the scripts look for their files in the current folder) and run:

```bash
python generate.py               # Step 1 → creates smartwatch_raw.csv
python spark_clean.py            # Step 2 → creates cleaned_smartwatch.csv
python mapreduce_alert.py        # Step 3 → prints alerts per day
python run_security_and_sql.py   # Step 4 → creates s3_bucket/ and smartwatch_warehouse.db, prints reports
```

```mermaid
flowchart LR
    S1["1. generate.py"] --> S2["2. spark_clean.py"] --> S3["3. mapreduce_alert.py"]
    S2 --> S4["4. run_security_and_sql.py"]
```

> 💡 **In plain words:** The order matters because each step needs the file the previous step made, just as you can't ice a cake before baking it. Steps 3 and 4 both only need Step 2's output, so either can go first.

---

## 6. Step 1: `generate.py` (making the data)

### What it does, in plain words
Real patient data is private and hard to get, so this script **invents** realistic smartwatch readings. It also **deliberately plants problems** (dangerous heart rates and duplicate rows) so the later steps can show that they catch them.

### The code, piece by piece

```python
import csv
import random
from datetime import datetime, timedelta
```
| Line | Meaning |
|---|---|
| `import csv` | Loads Python's built-in tool for reading and writing CSV (spreadsheet-style) files. |
| `import random` | Loads the tool for generating random numbers. |
| `from datetime import datetime, timedelta` | Loads tools for working with dates/times (`datetime`) and adding time gaps such as "+10 minutes" (`timedelta`). |

```python
rows = []
patients = [
    ("Riya Chaudhary", "P001"),
    ("Gk Reddy", "P002"),
    ("Abhiram Vk", "P003"),
    ("Pooja Subedi", "P004"),
    ("Preeti Adhikari", "P005")
]
base_time = datetime(2026, 12, 20, 8, 0, 0)
```
| Line | Meaning |
|---|---|
| `rows = []` | Creates an empty list. All the readings will be collected here before being saved. |
| `patients = [...]` | A list of 5 patients. Each has a **name** and a **patient ID** (P001–P005). These are the "private" details that later get hidden. |
| `base_time = datetime(2026, 12, 20, 8, 0, 0)` | The starting clock time: **20 December 2026, 08:00:00**. Every reading is timed relative to this. |

```python
# 1. Generate 500 normal readings (heart rate 60-110 bpm)
for i in range(1, 501):
    name, pid = random.choice(patients)
    ts = (base_time + timedelta(minutes=i * 10)).strftime("%Y-%m-%d %H:%M:%S")
    rows.append([f"EVT-{i:04d}", name, pid, ts, random.randint(60, 110), random.randint(10, 400)])
```
| Line | Meaning |
|---|---|
| `for i in range(1, 501):` | Repeat the indented lines **500 times**, with `i` counting 1, 2, 3 … 500. |
| `name, pid = random.choice(patients)` | Pick one of the 5 patients at random for this reading. |
| `ts = (base_time + timedelta(minutes=i * 10))...` | The time of the reading is the start time plus `i × 10` minutes, so reading 1 is at 08:10, reading 2 at 08:20, and so on. `.strftime("%Y-%m-%d %H:%M:%S")` writes it as text like `2026-12-20 08:10:00`. |
| `f"EVT-{i:04d}"` | Builds a unique **event ID** such as `EVT-0001`. The `:04d` pads the number to 4 digits. |
| `random.randint(60, 110)` | A **normal heart rate** between 60 and 110 bpm. |
| `random.randint(10, 400)` | A **step count** between 10 and 400 (the person is moving around normally). |
| `rows.append([...])` | Adds this reading (6 values) to the list. |

```python
# 2. Inject 15 known alert readings (heart rate 125-165 bpm)
for i in range(501, 516):
    name, pid = random.choice(patients)
    ts = (base_time + timedelta(minutes=i * 10)).strftime("%Y-%m-%d %H:%M:%S")
    rows.append([f"EVT-{i:04d}", name, pid, ts, random.randint(125, 165), random.randint(0, 50)])
```
| Line | Meaning |
|---|---|
| `for i in range(501, 516):` | Repeat **15 times** (i = 501 … 515). |
| `random.randint(125, 165)` | A **dangerously high heart rate**, 125–165 bpm. Always above the 120 bpm alert limit. |
| `random.randint(0, 50)` | **Very few steps** (0–50). The person is sitting still. |

> 💡 **Why low steps?** A fast heart rate while *running* is normal. A fast heart rate while *sitting still* is the worrying case. Pairing high heart rate with low movement makes the planted alerts medically realistic.

Because these readings come after reading 500 (which is 5,000 minutes, about 3½ days, after the start), all 15 alerts land on the evening of **23 December 2026** (19:30–21:50).

```python
# 3. Inject 20 exact duplicate records from the first 20 rows
duplicates = rows[:20]
rows.extend(duplicates)
random.shuffle(rows)
```
| Line | Meaning |
|---|---|
| `duplicates = rows[:20]` | Takes a copy of the **first 20 readings**. |
| `rows.extend(duplicates)` | Adds them to the list again, so now 20 readings appear **twice**. This copies a real-world glitch where a watch re-sends data. |
| `random.shuffle(rows)` | Mixes all rows into random order, so the duplicates and alerts are scattered, like real messy data. |

```python
with open("smartwatch_raw.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["event_id", "patient_name", "patient_id", "timestamp", "heart_rate", "steps"])
    writer.writerows(rows)

print(f"Generated {len(rows)} rows | Expected unique: 515 | Expected alerts: 15")
```
| Line | Meaning |
|---|---|
| `with open("smartwatch_raw.csv", "w", newline="") as f:` | Creates (or overwrites) the file `smartwatch_raw.csv` for writing. `newline=""` stops blank lines appearing between rows on Windows. |
| `writer = csv.writer(f)` | Creates a helper that writes rows in proper CSV format. |
| `writer.writerow([...])` | Writes the **header row** (the column names). |
| `writer.writerows(rows)` | Writes all 535 readings. |
| `print(...)` | Shows a summary on screen: `Generated 535 rows | Expected unique: 515 | Expected alerts: 15`. |

### Why I did it this way
- **Fake data with known answers.** I *planted* exactly 20 duplicates and 15 alerts, so I know the correct answers ahead of time. If later steps report "20 removed" and "15 alerts", the pipeline is proven correct. It's like a teacher writing an exam with an answer key.
- **No real patient data.** Using invented data avoids any privacy or legal risk.
- **Shuffling** makes the test fair: the cleaning step can't "cheat" by relying on the problems being in order.

### Result
`smartwatch_raw.csv`: **535 rows** = 500 normal + 15 alerts + 20 duplicates.

> ℹ️ No random "seed" is set, so each run gives different heart rates and patient picks. The **counts** (535 / 515 / 20 / 15) are always the same.

---

## 7. Step 2: `spark_clean.py` (cleaning and protecting the data)

### What it does, in plain words
This step uses **Apache Spark**, a Big Data tool, to:
1. Load the raw file.
2. **Remove the 20 duplicates.**
3. **Hide patient identities**: delete the names and replace patient IDs with scrambled codes.
4. **Mark every dangerous reading** (heart rate above 120) as an alert.
5. Save the clean, safe result.

```mermaid
flowchart LR
    A[("Raw CSV<br/>535 rows")] --> B["Load into Spark"]
    B --> C["Drop duplicates<br/>by event_id"]
    C --> D["patient_id → SHA-256 token<br/>delete name + ID"]
    D --> E["is_alert = 1 if HR above 120<br/>event_date = first 10 chars"]
    E --> F[("Cleaned CSV<br/>515 rows")]
```

### The code, piece by piece

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import sha2, col, when, substring
```
| Line | Meaning |
|---|---|
| `from pyspark.sql import SparkSession` | Loads the "front door" to Spark. You need a session to do anything. |
| `from pyspark.sql.functions import sha2, col, when, substring` | Loads four tools: `sha2` (hashing/scrambling), `col` (refer to a column by name), `when` (if/else rule), `substring` (cut out part of a text). |

```python
# Start local Spark session
spark = (
    SparkSession.builder.appName("SmartwatchSecurityPipeline")
    .master("local[*]")
    .getOrCreate()
)
```
| Line | Meaning |
|---|---|
| `SparkSession.builder` | Starts setting up Spark. |
| `.appName("SmartwatchSecurityPipeline")` | Gives this job a name (shown in Spark's logs and monitoring screens). |
| `.master("local[*]")` | Runs Spark **on this laptop**, using **all CPU cores** (`*`). On a real cloud cluster this would point to many machines. |
| `.getOrCreate()` | Starts Spark (or reuses one that is already running). |

> 💡 **In plain words:** Spark is like hiring a team of workers. `local[*]` means "use every worker available on this computer". In the cloud you'd hire workers across dozens of computers, with the same code.

```python
# 1. Load raw data
df_raw = spark.read.csv("smartwatch_raw.csv", header=True, inferSchema=True)
raw_count = df_raw.count()
```
| Line | Meaning |
|---|---|
| `spark.read.csv(...)` | Reads the raw file into a **DataFrame** (Spark's name for a table). |
| `header=True` | The first line holds column names, not data. |
| `inferSchema=True` | Spark guesses each column's type. `heart_rate` becomes a **number**, not text, so we can later check "> 120". |
| `raw_count = df_raw.count()` | Counts the rows (**535**) and remembers it for the report. |

```python
# 2. Deduplicate by event_id (drops the 20 injected duplicates)
df_dedup = df_raw.dropDuplicates(["event_id"])
clean_count = df_dedup.count()
```
| Line | Meaning |
|---|---|
| `dropDuplicates(["event_id"])` | Keeps only **one row per event ID**. Any repeat of `EVT-0007` (for example) is thrown away. |
| `clean_count = df_dedup.count()` | Counts what's left (**515**). |

> **Why use `event_id` to spot duplicates?** Each reading has a unique event ID, its "serial number". If two rows share the same serial number, they are the same reading, sent twice.

```python
# 3. Pseudonymize patient_id with SHA-256 and remove real patient_name
df_anon = df_dedup.withColumn("patient_token", sha2(col("patient_id"), 256)).drop(
    "patient_name", "patient_id"
)
```
| Part | Meaning |
|---|---|
| `withColumn("patient_token", ...)` | Adds a **new column** called `patient_token`. |
| `sha2(col("patient_id"), 256)` | Fills it with the **SHA-256 hash** of the patient ID. E.g. `P001` → `df1e40051eff4bcf9b4ebc93083bfcad7f5195746b3e657de6b72bf3cb8897c3`. |
| `.drop("patient_name", "patient_id")` | **Deletes** the real name and real ID columns completely. |

> 💡 **In plain words:** A hash is a fingerprint. Every reading from Riya gets the *same* fingerprint, so you can still say "these 100 readings belong to the same person". But nobody looking at the fingerprint can tell it's Riya.
>
> **Why not just delete the ID?** Then you couldn't tell which readings belong to the same patient, and things like "how many different patients had readings today" would be impossible. Hashing keeps that link but hides who the person is. This is called **pseudonymization**, and privacy laws like GDPR and HIPAA recommend it for health data.

```python
# 4. Single Alert Rule: heart_rate > 120 bpm
df_final = df_anon.withColumn(
    "is_alert", when(col("heart_rate") > 120, 1).otherwise(0)
).withColumn("event_date", substring(col("timestamp"), 1, 10))
```
| Part | Meaning |
|---|---|
| `withColumn("is_alert", ...)` | Adds a column called `is_alert`. |
| `when(col("heart_rate") > 120, 1).otherwise(0)` | **If** heart rate is above 120 → `1` (alert). **Otherwise** → `0` (normal). |
| `withColumn("event_date", substring(col("timestamp"), 1, 10))` | Adds `event_date` by cutting the **first 10 characters** of the timestamp, e.g. `2026-12-20 08:10:00` → `2026-12-20`. This lets us group readings by day later. |

> **Why 120 bpm?** Normal resting heart rates are about 60–100 bpm. 120 sits clearly above normal (and above all the planted normal readings, which stop at 110) but below all planted alerts (which start at 125). This gives a clean, clear line between the two groups. One simple rule is easy to explain and test.
>
> **Why store alerts as 1 and 0?** Because then *counting* alerts is just *adding up* the column. Steps 3 and 4 use exactly that trick.

```python
print("\n--- SPARK DEDUPLICATION TEST ---")
print(
    f"Raw count: {raw_count} | Clean count: {clean_count} | Duplicates removed: {raw_count - clean_count}"
)
```
Prints the proof that deduplication worked:
```
--- SPARK DEDUPLICATION TEST ---
Raw count: 535 | Clean count: 515 | Duplicates removed: 20
```

```python
# 5. Save cleaned file cleanly on Windows
df_final.toPandas().to_csv("cleaned_smartwatch.csv", index=False)
print("Saved cleaned_smartwatch.csv successfully!\n")

spark.stop()
```
| Line | Meaning |
|---|---|
| `df_final.toPandas()` | Converts the Spark table into a **pandas** table (a simpler, single-computer table tool). |
| `.to_csv("cleaned_smartwatch.csv", index=False)` | Saves it as one CSV file. `index=False` stops pandas adding an extra row-number column. |
| `print(...)` | Confirms the save. |
| `spark.stop()` | Shuts Spark down and frees the computer's memory and CPU. |

> **Why go through pandas instead of Spark's own save?** On **Windows**, Spark's built-in save needs extra Hadoop helper programs (`winutils.exe`) and often fails without them. It also writes a *folder* of many "part" files instead of one tidy CSV. Our data is small (515 rows), so converting to pandas and saving one file is simpler and works on any computer. With truly huge data you would use Spark's own save instead.

### Result
`cleaned_smartwatch.csv`: **515 rows**, columns:
`event_id, timestamp, heart_rate, steps, patient_token, is_alert, event_date`. No names, no real IDs, **15 alerts**.

---

## 8. Step 3: `mapreduce_alert.py` (counting alerts per day)

### What it does, in plain words
It counts **how many alerts happened on each day**. It does this with the famous **MapReduce** method (the idea behind Hadoop and early Google), written in plain Python so every stage is visible.

```mermaid
flowchart LR
    A[("cleaned_smartwatch.csv")] --> M["MAP<br/>for each alert row<br/>emit (date, 1)"]
    M --> S["SHUFFLE & SORT<br/>group by date<br/>2026-12-23 → [1,1,1,...]"]
    S --> R["REDUCE<br/>sum each group<br/>2026-12-23 → 15"]
    R --> O["Output<br/>alerts per day + total"]
```

> 💡 **Vote-counting comparison:**
> - **Map:** every time you see an alert, write a sticky note: "23 Dec: 1".
> - **Shuffle:** sort the sticky notes into piles, one pile per date.
> - **Reduce:** count each pile.
>
> On a real cluster, thousands of computers do the Map part at the same time on different chunks of data. That's why the method scales to enormous datasets.

### The code, piece by piece

```python
import csv
from collections import defaultdict
```
| Line | Meaning |
|---|---|
| `import csv` | Tool to read the CSV file. |
| `from collections import defaultdict` | A special dictionary (a lookup table) that **automatically creates an empty list** the first time you use a new key, so we don't have to check "does this date exist yet?". |

```python
# MAPPER: Emit (event_date, 1) for every alert row
mapped_pairs = []
with open("cleaned_smartwatch.csv", "r") as f:
    reader = csv.DictReader(f)
    for row in reader:
        if int(row["is_alert"]) == 1:
            mapped_pairs.append((row["event_date"], 1))
```
| Line | Meaning |
|---|---|
| `mapped_pairs = []` | An empty list to hold the "sticky notes". |
| `open("cleaned_smartwatch.csv", "r")` | Opens the cleaned file for reading. |
| `csv.DictReader(f)` | Reads each row as a set of *column name → value* pairs, so we can write `row["is_alert"]`. |
| `for row in reader:` | Go through every row one by one. |
| `if int(row["is_alert"]) == 1:` | CSV values are text, so `int(...)` turns `"1"` into the number `1`. We keep only alert rows. |
| `mapped_pairs.append((row["event_date"], 1))` | **Map:** write the note `(date, 1)`. |

```python
# SHUFFLE & SORT: Group alerts by date
grouped_alerts = defaultdict(list)
for date, count in mapped_pairs:
    grouped_alerts[date].append(count)
```
| Line | Meaning |
|---|---|
| `grouped_alerts = defaultdict(list)` | A table where each date points to a list of 1s. |
| `for date, count in mapped_pairs:` | Go through every note. |
| `grouped_alerts[date].append(count)` | **Shuffle:** put each `1` in its date's pile. |

```python
# REDUCER: Sum daily alert counts
print("\n--- MAPREDUCE DAILY ALERT OUTPUT ---")
total_alerts = 0
for date in sorted(grouped_alerts.keys()):
    daily_sum = sum(grouped_alerts[date])
    total_alerts += daily_sum
    print(f"{date}\t{daily_sum} alerts")

print(f"Total alerts detected: {total_alerts} (Expected: 15)\n")
```
| Line | Meaning |
|---|---|
| `total_alerts = 0` | Running grand total. |
| `for date in sorted(grouped_alerts.keys()):` | Go through each date, in order. |
| `daily_sum = sum(grouped_alerts[date])` | **Reduce:** add up the pile (e.g. fifteen 1s = 15). |
| `total_alerts += daily_sum` | Add to the grand total. |
| `print(f"{date}\t{daily_sum} alerts")` | Show the day's count (`\t` is a tab space). |
| Final `print` | Shows the grand total next to the expected answer (15), so anyone can check it at a glance. |

**Output:**
```
--- MAPREDUCE DAILY ALERT OUTPUT ---
2026-12-23	15 alerts
Total alerts detected: 15 (Expected: 15)
```
(Only days *with* alerts appear. All 15 planted alerts fall on 23 December. With the committed CSV the date prints as `12/23/2026`, see [section 13](#13-limitations-and-honest-notes).)

### Why I did it this way
- **Writing MapReduce by hand** shows clearly how the method works, without having to install a full Hadoop cluster.
- **Printing "Expected: 15"** turns the script into a self-check: if the number ever differs, something upstream is broken.
- It's an **independent second count**. Step 4 counts the same alerts again using SQL. Two different methods agreeing on 15 is strong evidence the result is right.

---

## 9. Step 4: `run_security_and_sql.py` (storage, access control and reports)

### What it does, in plain words
This step pretends to be the **cloud side** of the system:
1. Puts the files into a pretend **Amazon S3 storage bucket**, with the sensitive raw data kept separate from the safe processed data.
2. Pretends to be **Amazon IAM**, so a Doctor can read everything and an Analyst can only read the safe data. It also proves that the Analyst gets blocked.
3. Loads the clean data into a **SQL database** (a data warehouse).
4. Runs two reports: **alerts per day** and **privacy-safe daily averages**.

### Part A: Check the input files exist

```python
import os
import csv
import shutil
import sqlite3

# 1. Verify input files exist in the current folder
if not os.path.exists("smartwatch_raw.csv") or not os.path.exists("cleaned_smartwatch.csv"):
    print("ERROR: Make sure smartwatch_raw.csv and cleaned_smartwatch.csv are in this folder!")
    exit()
```
| Line | Meaning |
|---|---|
| `import os` | Tools for files and folders (check if a file exists, make folders, list folders). |
| `import csv` | Read CSV files. |
| `import shutil` | Copy files. |
| `import sqlite3` | Built-in SQLite database. |
| `if not os.path.exists(...) or not ...:` | If **either** input file is missing… |
| `print("ERROR: ...")` / `exit()` | …show a friendly message and **stop**, instead of crashing later with a confusing error. |

> 💡 This is a **safety check**, like a pilot's pre-flight checklist: confirm everything is present before taking off.

### Part B: Simulated encrypted S3 storage

```python
# 2. Simulate Encrypted Cloud Storage Buckets (raw/ vs processed/)
os.makedirs("s3_bucket/raw", exist_ok=True)
os.makedirs("s3_bucket/processed", exist_ok=True)

shutil.copy("smartwatch_raw.csv", "s3_bucket/raw/smartwatch_raw.csv")
shutil.copy("cleaned_smartwatch.csv", "s3_bucket/processed/cleaned_smartwatch.csv")
print("Uploaded files to simulated S3 buckets (raw/ and processed/) successfully.")
```
| Line | Meaning |
|---|---|
| `os.makedirs("s3_bucket/raw", exist_ok=True)` | Creates the folder `s3_bucket/raw`. `exist_ok=True` means "don't complain if it already exists", so the script can be run again safely. |
| `os.makedirs("s3_bucket/processed", ...)` | Same for the `processed` folder. |
| `shutil.copy(raw → s3_bucket/raw/)` | "Uploads" the **sensitive** file (with names) to the `raw` area. |
| `shutil.copy(cleaned → s3_bucket/processed/)` | "Uploads" the **safe** file to the `processed` area. |
| `print(...)` | Confirms the upload. |

> **Why two separate areas?** This is a standard cloud pattern, the **raw zone** vs. the **processed zone**. Sensitive original data is kept apart from cleaned data, so you can lock the raw zone tightly and open the processed zone to more people. Think of a hospital: original patient files are in a locked records room, and anonymized statistics are on the staff noticeboard.

### Part C: Simulated IAM access control

```python
# 3. Simulate AWS IAM Role-Based Access Control (Doctor vs Analyst)
IAM_POLICY = {
    "Doctor_User": {"raw": "ALLOW", "processed": "ALLOW"},
    "Analyst_User": {"raw": "DENY", "processed": "ALLOW"}
}
```
This is the **permission table** (the "policy"):

| Role | `raw/` (has names) | `processed/` (anonymous) | Why |
|---|---|---|---|
| **Doctor_User** | ✅ ALLOW | ✅ ALLOW | Doctors treat patients, so they need to know who is who. |
| **Analyst_User** | ❌ DENY | ✅ ALLOW | Analysts study trends and never need real identities. |

> This follows the **principle of least privilege**: give each person only the access their job needs, nothing more.

```python
def check_s3_access(user, folder):
    decision = IAM_POLICY[user][folder]
    print(f"[IAM AUDIT] User: {user} | Target: s3://cst4067-smartwatch/{folder}/ | Result: {decision}")
    if decision == "DENY":
        raise PermissionError(f"AccessDenied: {user} is explicitly blocked by IAM policy from reading /raw/!")
    return os.listdir(f"s3_bucket/{folder}")
```
| Line | Meaning |
|---|---|
| `def check_s3_access(user, folder):` | Defines a reusable "security guard" function. You give it a user and a folder. |
| `decision = IAM_POLICY[user][folder]` | Looks up the answer in the permission table (`"ALLOW"` or `"DENY"`). |
| `print(f"[IAM AUDIT] ...")` | Writes an **audit log line**: who tried, what they tried to open, and the result. Real AWS keeps logs like this (in a service called CloudTrail) so every access attempt can be traced later. `cst4067-smartwatch` is the pretend bucket name. |
| `if decision == "DENY": raise PermissionError(...)` | If denied, **raise an error**: the program refuses and stops that action, the same way AWS returns "AccessDenied". |
| `return os.listdir(f"s3_bucket/{folder}")` | If allowed, show the files in that folder (the user "gets in"). |

```mermaid
flowchart TD
    A["User asks to read a folder"] --> B["Look up IAM_POLICY[user][folder]"]
    B --> C["Write audit log line"]
    C --> D{"ALLOW or DENY?"}
    D -->|ALLOW| E["Return list of files"]
    D -->|DENY| F["Raise PermissionError<br/>AccessDenied"]
```

```python
print("\n--- TEST 1: IAM ROLE-BASED ACCESS CONTROL ---")
print("Doctor reading /raw/:", check_s3_access("Doctor_User", "raw"))
print("Analyst reading /processed/:", check_s3_access("Analyst_User", "processed"))

try:
    check_s3_access("Analyst_User", "raw")
except PermissionError as err:
    print("SECURITY PROOF CAPTURED ->", err)
```
| Line | Meaning |
|---|---|
| Doctor reads `raw` | Allowed. Shows `['smartwatch_raw.csv']`. |
| Analyst reads `processed` | Allowed. Shows `['cleaned_smartwatch.csv']`. |
| `try: ... Analyst reads raw` | **Deliberately attempts a forbidden action**… |
| `except PermissionError as err:` | …**catches** the refusal so the program doesn't crash… |
| `print("SECURITY PROOF CAPTURED ->", err)` | …and prints it as **proof** that the block works. |

```mermaid
sequenceDiagram
    participant D as Doctor
    participant A as Analyst
    participant IAM as IAM Guard
    participant S3 as S3 Bucket
    D->>IAM: read raw/
    IAM->>S3: ALLOW
    S3-->>D: smartwatch_raw.csv
    A->>IAM: read processed/
    IAM->>S3: ALLOW
    S3-->>A: cleaned_smartwatch.csv
    A->>IAM: read raw/
    IAM-->>A: DENY - AccessDenied error
```

> 💡 **Why test the "bad" case on purpose?** Showing that allowed people get in only proves half the system. A security system is only trustworthy if you also prove that **unauthorized people are kept out**. This test does exactly that.

### Part D: Load the clean data into a SQL database

```python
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
```
| Line | Meaning |
|---|---|
| `sqlite3.connect("smartwatch_warehouse.db")` | Opens the database file, creating it if it doesn't exist. |
| `cur = conn.cursor()` | A "cursor" is the pen you use to send commands to the database. |
| `DROP TABLE IF EXISTS cleaned_health_logs` | Deletes the old table if there is one, so re-running the script doesn't **double** the data. |
| `CREATE TABLE cleaned_health_logs (...)` | Creates an empty table with 7 columns. `TEXT` = words, `INTEGER` = whole numbers. Using number types means the database can do maths (sums, averages) on them. |

Notice: **the table has no name or patient ID columns.** The warehouse only ever holds anonymized data.

```mermaid
erDiagram
    CLEANED_HEALTH_LOGS {
        TEXT event_id "unique reading ID, e.g. EVT-0001"
        TEXT timestamp "when the reading was taken"
        INTEGER heart_rate "beats per minute"
        INTEGER steps "steps counted"
        TEXT patient_token "SHA-256 code, not the real ID"
        INTEGER is_alert "1 = alert, 0 = normal"
        TEXT event_date "the day, for grouping"
    }
```

```python
with open("s3_bucket/processed/cleaned_smartwatch.csv", "r") as f:
    reader = csv.DictReader(f)
    data = [(r["event_id"], r["timestamp"], int(r["heart_rate"]), int(r["steps"]),
             r["patient_token"], int(r["is_alert"]), r["event_date"]) for r in reader]

cur.executemany("INSERT INTO cleaned_health_logs VALUES (?, ?, ?, ?, ?, ?, ?)", data)
conn.commit()
```
| Line | Meaning |
|---|---|
| `open("s3_bucket/processed/cleaned_smartwatch.csv")` | Reads from the **processed bucket**, not the raw one. The warehouse is fed only from the safe zone. |
| `data = [ ... for r in reader]` | Builds a list of 515 rows, turning number columns from text into real numbers with `int(...)`. |
| `executemany("INSERT ... VALUES (?, ?, ...)", data)` | Inserts all rows in one go. The `?` marks are **placeholders**: the database fills them in safely. This protects against "SQL injection", a common attack where malicious text is sneaked in as a command. |
| `conn.commit()` | **Saves** the changes permanently, like pressing "Save". |

### Part E: SQL reports

**Report 1: Daily alert summary**
```python
print("\n--- TEST 2: SQL DAILY ALERT SUMMARY (Expected Total = 15) ---")
total = 0
for row in cur.execute("SELECT event_date, SUM(is_alert) FROM cleaned_health_logs GROUP BY event_date ORDER BY event_date"):
    print(f"Date: {row[0]} | Daily Alerts: {row[1]}")
    total += row[1]
print(f"Total Alerts Across All Dates: {total}")
```
| SQL part | Plain meaning |
|---|---|
| `SELECT event_date, SUM(is_alert)` | "Show me the date and the total of the alert column…" |
| `FROM cleaned_health_logs` | "…from this table…" |
| `GROUP BY event_date` | "…with one total per day…" |
| `ORDER BY event_date` | "…sorted by date." |

The Python loop prints each day and adds up a grand total. Because alerts are stored as 1/0, **adding up the column = counting the alerts**.

**Report 2: Privacy rule (only groups of 3 or more patients)**
```python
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
```
| SQL part | Plain meaning |
|---|---|
| `COUNT(DISTINCT patient_token) AS unique_patients` | How many **different** patients had readings that day. This works only because we kept the hashed token instead of deleting the ID. |
| `ROUND(AVG(heart_rate), 1) AS avg_hr` | The average heart rate that day, rounded to 1 decimal place. |
| `GROUP BY event_date` | One result line per day. |
| `HAVING COUNT(DISTINCT patient_token) >= 3` | **Only show days with at least 3 different patients.** Smaller groups are hidden. |
| `conn.close()` | Closes the database connection cleanly. |

> 💡 **Why the "3 or more" rule?** If a report said "on Tuesday, 1 patient had an average heart rate of 150", anyone who knew who was in the clinic that day could work out *who* it was, even without a name. By only reporting groups of 3+, each individual is "hidden in the crowd". This idea is called **k-anonymity** (here k = 3). `WHERE` filters individual rows. `HAVING` filters whole *groups* after they're formed, which is exactly what's needed here.

---

## 10. How the data changes at each stage

### One reading's journey

**Raw** (`smartwatch_raw.csv`): contains the real identity:
| event_id | patient_name | patient_id | timestamp | heart_rate | steps |
|---|---|---|---|---|---|
| EVT-0001 | *(a real name)* | P001 | 2026-12-20 08:10:00 | 72 | 117 |

**Cleaned** (`cleaned_smartwatch.csv` and the database): identity hidden, extra columns added:
| event_id | timestamp | heart_rate | steps | patient_token | is_alert | event_date |
|---|---|---|---|---|---|---|
| EVT-0001 | 2026-12-20 08:10:00 | 72 | 117 | df1e4005…97c3 | 0 | 2026-12-20 |

What changed:
- ❌ `patient_name`: **deleted**
- ❌ `patient_id`: **deleted**, replaced by ➕ `patient_token` (scrambled code)
- ➕ `is_alert`: 0 because 72 ≤ 120
- ➕ `event_date`: just the day part of the timestamp

### Row counts through the pipeline

```mermaid
flowchart LR
    A["Generated<br/>500 normal + 15 alerts"] -->|"+20 duplicates"| B["Raw CSV<br/>535 rows"]
    B -->|"−20 duplicates"| C["Cleaned CSV<br/>515 rows"]
    C --> D["Database<br/>515 rows"]
    C --> E["Alerts<br/>15 rows"]
```

### What the committed result files contain

| Day | Readings | Unique patients | Avg heart rate | Alerts |
|---|---|---|---|---|
| 20 Dec 2026 | 95 | 5 | 86.5 bpm | 0 |
| 21 Dec 2026 | 144 | 5 | 88.1 bpm | 0 |
| 22 Dec 2026 | 144 | 5 | 84.8 bpm | 0 |
| 23 Dec 2026 | 132 | 5 | 93.5 bpm | **15** |
| **Total** | **515** | 5 | | **15** |

(23 December has a higher average because the 15 high-heart-rate alerts all happened that evening.)

---

## 11. How we prove it works (the tests)

Every script prints its own evidence. Because Step 1 planted known problems, we know what the right answers are:

| # | Test | Where | Expected result | Proves |
|---|---|---|---|---|
| 1 | Deduplication | `spark_clean.py` | `Raw count: 535 \| Clean count: 515 \| Duplicates removed: 20` | All planted duplicates removed, nothing else lost. |
| 2 | Alert count (MapReduce) | `mapreduce_alert.py` | `Total alerts detected: 15 (Expected: 15)` | The alert rule catches every planted alert, with no false alarms. |
| 3 | Access control | `run_security_and_sql.py`, TEST 1 | Doctor ✅ raw, Analyst ✅ processed, Analyst ❌ raw → `SECURITY PROOF CAPTURED -> AccessDenied…` | Sensitive data is protected by role. |
| 4 | Alert count (SQL) | `run_security_and_sql.py`, TEST 2 | `Total Alerts Across All Dates: 15` | A second, independent method agrees with MapReduce. |
| 5 | Privacy rule | `run_security_and_sql.py`, TEST 3 | Only days with ≥ 3 unique patients are shown (all 4 days, 5 patients each) | Reports never expose small, identifiable groups. |

Sample full output of Step 4 (from a fresh run, so dates appear as `2026-12-20`; with the committed Excel-saved files they show as `12/20/2026`, see [section 13](#13-limitations-and-honest-notes)):
```
Uploaded files to simulated S3 buckets (raw/ and processed/) successfully.

--- TEST 1: IAM ROLE-BASED ACCESS CONTROL ---
[IAM AUDIT] User: Doctor_User | Target: s3://cst4067-smartwatch/raw/ | Result: ALLOW
Doctor reading /raw/: ['smartwatch_raw.csv']
[IAM AUDIT] User: Analyst_User | Target: s3://cst4067-smartwatch/processed/ | Result: ALLOW
Analyst reading /processed/: ['cleaned_smartwatch.csv']
[IAM AUDIT] User: Analyst_User | Target: s3://cst4067-smartwatch/raw/ | Result: DENY
SECURITY PROOF CAPTURED -> AccessDenied: Analyst_User is explicitly blocked by IAM policy from reading /raw/!

--- TEST 2: SQL DAILY ALERT SUMMARY (Expected Total = 15) ---
Date: 2026-12-20 | Daily Alerts: 0
Date: 2026-12-21 | Daily Alerts: 0
Date: 2026-12-22 | Daily Alerts: 0
Date: 2026-12-23 | Daily Alerts: 15
Total Alerts Across All Dates: 15

--- TEST 3: SQL PRIVACY RULE (GROUP COUNT >= 3) ---
Date: 2026-12-20 | Unique Patients: 5 | Avg Heart Rate: 86.5 bpm
Date: 2026-12-21 | Unique Patients: 5 | Avg Heart Rate: 88.1 bpm
Date: 2026-12-22 | Unique Patients: 5 | Avg Heart Rate: 84.8 bpm
Date: 2026-12-23 | Unique Patients: 5 | Avg Heart Rate: 93.5 bpm
```
(Averages change slightly on each fresh run because the data is random. The counts don't.)

---

## 12. This simulation vs. a real cloud system

The project runs on one computer, but each piece stands in for a real cloud service:

| In this project | Real-world equivalent | What the real one adds |
|---|---|---|
| `generate.py` writing a CSV | Smartwatches streaming data (e.g. via AWS IoT / Kinesis) | Live, continuous data from thousands of devices |
| Spark in `local[*]` mode | Spark on a cluster (AWS EMR, Databricks) | Same code, spread over many machines |
| Plain-Python MapReduce | Hadoop MapReduce | Runs across thousands of computers |
| `s3_bucket/raw` and `s3_bucket/processed` folders | Amazon S3 buckets with encryption (SSE-KMS) | Real encryption, backups, worldwide availability |
| `IAM_POLICY` dictionary | AWS IAM policies and roles | Enforced by Amazon for every request |
| `[IAM AUDIT]` print lines | AWS CloudTrail audit logs | Tamper-proof, permanent access history |
| SQLite `smartwatch_warehouse.db` | Amazon Redshift / Athena / Snowflake | Handles billions of rows, many users at once |

> 💡 **In plain words:** This is a working scale model, like an architect's model of a building. Every room is in the right place and the doors work. A real cloud system just builds each part much bigger and stronger.

---

## 13. Limitations and honest notes

- **The data is fake.** It was generated to test the pipeline, not collected from real people.
- **The hashing has no "salt".** There are only 5 short patient IDs (P001–P005), so someone could hash every possible ID and match the codes. A real system would add a secret "salt" (extra secret text) before hashing, or use a keyed hash (HMAC), so this kind of guessing doesn't work.
- **The security is simulated.** The "S3 buckets" are ordinary folders and the "IAM" is a Python lookup table. They show the *design* correctly, but they don't actually encrypt or enforce anything at the operating-system level.
- **One simple alert rule.** Real medical alerts would think about age, activity, medical history and trends over time, not just "> 120 bpm".
- **Date format in the committed CSV.** Spark writes dates like `2026-12-20 08:10:00`. The committed `cleaned_smartwatch.csv` (and so the database) shows them as `12/20/2026 8:10`, which suggests the file was opened and re-saved in Excel. This doesn't change any counts or results. Re-running `spark_clean.py` restores the original format.
- **Run the scripts from inside the project folder.** They look for files by name in the current folder.
- **`toPandas()` loads all data into one computer's memory.** That's fine for 515 rows. For millions of rows you'd use Spark's own distributed save instead.

---

### One-paragraph summary

This project invents smartwatch heart-rate data for five patients, with known mistakes and emergencies planted in it. It then uses **Apache Spark** to remove duplicate readings, replace patient identities with irreversible codes and flag every heart rate above 120 bpm. It counts those alerts per day with a hand-built **MapReduce**. Finally, it copies a **cloud setup**: sensitive and safe data in separate storage areas, role-based access where doctors can see identities but analysts cannot, and an SQL database whose reports only ever show groups of three or more patients. Every step prints proof that it got the expected answer: 20 duplicates removed, 15 alerts found twice by two different methods, unauthorized access blocked, and privacy preserved.
