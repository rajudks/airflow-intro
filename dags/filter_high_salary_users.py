from airflow.sdk import dag, task
from datetime import datetime

@dag
def filter_users_dag():
    @task
    def filter_users():
        import csv

        input_path = "/opt/airflow/data/data.csv"
        output_path = "/opt/airflow/data/high_salary_users.csv"

        with open(input_path, "r") as infile, open(output_path, "w", newline="") as outfile:
            reader = csv.DictReader(infile)
            writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
            writer.writeheader()
            for row in reader:
                try:
                    if float(row["salary"]) > 3000:
                        writer.writerow(row)
                except (ValueError, KeyError):
                    continue

    filter_users()

filter_users_dag()
