from airflow.sdk import dag,task
from airflow.timetables.trigger import CronTriggerTimetable
from pendulum import datetime

@dag(
    dag_id = 'scheduling_cron_dag',
    start_date = datetime(year=2026, month=2, day=4,tz="Asia/Kolkata"),
    schedule = CronTriggerTimetable("20 13 * * MON-FRI",timezone="Asia/Kolkata"),
    end_date = datetime(year=2026, month=2, day=20,tz="Asia/Kolkata"),
    is_paused_upon_creation = False,
    catchup = True,
)

def scheduling_cron_dag():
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


scheduling_cron_dag()