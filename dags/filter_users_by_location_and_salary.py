from airflow.sdk import dag, task
from datetime import datetime

SALARY_MIN = 120000  # 👈 Only include users with salary > 120000

@dag
def filter_users_by_location_dag():
    @task
    def filter_users():
        import csv

        input_path = "/opt/airflow/data/demo.csv"
        output_path = "/opt/airflow/data/users_above_120k.csv"

        with open(input_path, mode="r") as infile, open(output_path, mode="w", newline="") as outfile:
            reader = csv.DictReader(infile)
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()

            for row in reader:
                try:
                    salary = float(row["SALARY_RANGE_FROM"])
                    if salary > SALARY_MIN:
                        writer.writerow(row)
                except (ValueError, KeyError):
                    continue  # skip bad rows

    filter_users()

filter_users_by_location_dag()
