from airflow.sdk import dag,task

@dag(
    dag_id = 'xcom_data_auto',
)

def xcom_data_auto():

    @task.python
    def first_task():
        print("Extracting Data....By Doing my first task!")
        fectch_data = {'data': [1,2,3,4,5]}
        return fectch_data


    @task.python
    def second_task(data : dict):
        print("transforming the data Doing my second task!")
        fetched_data = data['data']
        tranformed_data = fetched_data * 2
        tranformed_data_dict = {'transf_data': tranformed_data}
        return tranformed_data_dict
    

    @task.python
    def third_task(data : dict):
        print("Doing my third task!")
        load_data = data
        return load_data
    

    #defining the task dependencies

    first = first_task()
    second = second_task(first)
    third = third_task(second)
    
# instantiating the dag
xcom_data_auto()