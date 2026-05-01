from airflow.sdk import dag,task
from pendulum import datetime

@dag(
    dag_id = 'scheduling_present_dag',
    start_date = datetime(year=2026, month=2, day=5,tz="Asia/Kolkata"),
    schedule = "@daily",
    is_paused_upon_creation = False,
)

def scheduling_present_dag():

    @task.python
    def first_task():
        print("Doing my first task!")
    @task.python
    def second_task():
        print("Doing my second task!")
    @task.python
    def third_task():
        print("Doing my third task!")
    #defining the task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    first >> second >> third
# instantiating the dag
scheduling_present_dag()