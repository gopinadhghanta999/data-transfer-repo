from airflow.sdk import dag,task

@dag(
    dag_id = 'versioned_dag',
)

def versioned_dag():

    @task.python
    def initial_one():
        print("Doing my first task!")
    @task.python
    def second_task():
        print("Doing my second task!")
    @task.python
    def third_task():
        print("Doing my third task!")
    @task.python
    def versioned_task():
        print("This is a new versioned task!")
    
    #defining the task dependencies
    first = initial_one()
    second = second_task()
    third = third_task()
    version = versioned_task()
    first >> second >> third >> version
# instantiating the dag
versioned_dag()