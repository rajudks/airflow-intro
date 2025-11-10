import json
import time
import requests
from datetime import datetime
from airflow.models import DAG
from airflow.operators.python import PythonOperator

def get(url: str) -> None:
    endpoint = url.split('/')[-1]
    now = datetime.now()
    # Replace invalid characters for file names
    now = now.strftime("%Y-%m-%d_%H-%M-%S")
    res = requests.get(url)
    res = json.loads(res.text)

    # Save the response to a file
    with open(f"/opt/airflow/data/{endpoint}_{now}.json", "w") as f:
        json.dump(res, f)
    time.sleep(2)

# Define the DAG
with DAG(
    dag_id='parallel_dag',
    schedule='@daily',
    start_date=datetime(2023, 10, 1),
    catchup=False
) as dag:
    
    # Define tasks
    task_get_users = PythonOperator(
        task_id='get_users',
        python_callable=get,
        op_kwargs={'url': 'https://gorest.co.in/public/v2/users'}
    )

    task_get_posts = PythonOperator(
        task_id='get_posts',
        python_callable=get,
        op_kwargs={'url': 'https://gorest.co.in/public/v2/posts'}
    )

    task_get_comments = PythonOperator(
        task_id='get_comments',
        python_callable=get,
        op_kwargs={'url': 'https://gorest.co.in/public/v2/comments'}
    )

    task_get_todos = PythonOperator(
        task_id='get_todos',
        python_callable=get,
        op_kwargs={'url': 'https://gorest.co.in/public/v2/todos'}
    )

    # Set tasks to run in parallel
    [task_get_users, task_get_posts, task_get_comments, task_get_todos]

     # Set tasks to run sequentially
    # task_get_users >> task_get_posts >> task_get_comments >> task_get_todos