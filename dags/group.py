from airflow.sdk import dag, task
from airflow.utils.task_group import TaskGroup

@dag
def group():
    
    @task
    def a():
        print("Task A")

    with TaskGroup("task_group") as task_group:
        @task
        def b():
            print("Task B")

        with TaskGroup("task_group") as nested_task:
            @task
            def c():
                print("Task C")
            
                c()
            b() >> nested_task

    a() >> task_group

group()