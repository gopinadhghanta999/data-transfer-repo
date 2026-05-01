from airflow.sdk import dag,task
from airflow.operators.bash import BashOperator

@dag(
    dag_id = 'operators_dag',
)

def operators_dag():

    @task.python
    def first_task():
        print("Doing my first task!")
    @task.python
    def second_task():
        print("Doing my second task!")
    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org"
    
    bash_task_oldschool = BashOperator(
        task_id='bash_task_oldschool',
        bash_command='echo https://airflow.apache.org',
        )
    #defining the task dependencies
    first = first_task()
    second = second_task()
    bash_modern = bash_task_modern()
    bash_oldschool = bash_task_oldschool
    first >> second >> bash_modern >> bash_oldschool
# bash dag
operators_dag()