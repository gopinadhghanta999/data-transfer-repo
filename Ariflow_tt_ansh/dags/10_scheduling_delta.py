from airflow.sdk import dag,task
from airflow.timetables.trigger import DeltaTriggerTimetable
from pendulum import datetime ,duration

@dag(
    dag_id = 'scheduling_delta_dag',
    start_date = datetime(year=2026, month=2, day=4,tz="Asia/Kolkata"),
    schedule = DeltaTriggerTimetable(duration(days=3)),
    end_date = datetime(year=2026, month=2, day=20,tz="Asia/Kolkata"),
    is_paused_upon_creation = False,
    catchup = True,
)

def scheduling_delta_dag():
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


scheduling_delta_dag()