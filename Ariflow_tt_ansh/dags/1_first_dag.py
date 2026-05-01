from airflow.sdk import dag,task

@dag(
    dag_id = 'first_dag',
)

def first_dag():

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
first_dag()