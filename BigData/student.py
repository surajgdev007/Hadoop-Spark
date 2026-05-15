"""
etl_enrollments.py
Extract raw CSV, transform/clean, load into PostgreSQL (table: enrollments_cleaned).
Includes 'enrollment_status' bonus column:
  - fees_paid >= 4000 -> "Premium"
  - else -> "Standard"
"""

import csv
import datetime
import psycopg2
from psycopg2 import sql

# ----- Configuration (UPDATE these) -----
CSV_PATH = "student.csv"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "student_db",
    "user": "postgres",
    "password": "suraj222555"
}
# -----------------------------------------

TODAY = datetime.date.today()  # used when enrollment_date missing

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS enrollments_cleaned (
    student_id INT PRIMARY KEY,
    student_name TEXT NOT NULL,
    course_name TEXT NOT NULL,
    enrollment_date DATE NOT NULL,
    fees_paid INT NOT NULL,
    enrollment_status TEXT NOT NULL
);
"""

INSERT_SQL = """
INSERT INTO enrollments_cleaned
(student_id, student_name, course_name, enrollment_date, fees_paid, enrollment_status)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (student_id) DO UPDATE
  SET student_name = EXCLUDED.student_name,
      course_name = EXCLUDED.course_name,
      enrollment_date = EXCLUDED.enrollment_date,
      fees_paid = EXCLUDED.fees_paid,
      enrollment_status = EXCLUDED.enrollment_status;
"""

def clean_row(row):
    """
    Input row: dict from csv.DictReader
    Returns: tuple (student_id:int, student_name:str, course_name:str,
                    enrollment_date:date, fees_paid:int, enrollment_status:str)
    Rules:
      - missing student_name -> "Unknown"
      - missing enrollment_date -> TODAY
      - missing fees_paid -> 0
      - normalize dates to YYYY-MM-DD (date object)
      - fees_paid -> int
      - enrollment_status: fees_paid >= 4000 -> "Premium" else "Standard"
    """
    # student_id
    student_id = int(row.get("student_id"))

    # student_name
    student_name = row.get("student_name", "").strip()
    if not student_name:
        student_name = "Unknown"

    # course_name
    course_name = row.get("course_name", "").strip()

    # enrollment_date
    raw_date = (row.get("enrollment_date") or "").strip()
    if raw_date:
        try:
            # Accept YYYY-MM-DD; could be extended to parse other formats
            enrollment_date = datetime.datetime.strptime(raw_date, "%Y-%m-%d").date()
        except ValueError:
            # fallback: use TODAY if parsing fails
            enrollment_date = TODAY
    else:
        enrollment_date = TODAY

    # fees_paid
    raw_fees = (row.get("fees_paid") or "").strip()
    if raw_fees == "":
        fees_paid = 0
    else:
        try:
            fees_paid = int(float(raw_fees))
        except Exception:
            fees_paid = 0

    # enrollment_status (bonus)
    enrollment_status = "Premium" if fees_paid >= 4000 else "Standard"

    return (student_id, student_name, course_name, enrollment_date, fees_paid, enrollment_status)

def run_etl():
    # 1) Read and transform
    cleaned = []
    with open(CSV_PATH, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            cleaned_row = clean_row(row)
            cleaned.append(cleaned_row)

    # 2) Load to Postgres
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLE_SQL)
                for rec in cleaned:
                    cur.execute(INSERT_SQL, rec)
        print(f"ETL completed. {len(cleaned)} rows processed and upserted.")
    finally:
        conn.close()

if __name__ == "__main__":
    run_etl()
