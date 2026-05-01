from airflow.sdk import dag,task

@dag(
    dag_id = 'xcom_data_kwargs',
)

def xcom_data_kwargs():

    @task.python
    def first_task(**kwargs):

        # extracting 'ti' from the kwargs to push the data to xcoms manually
        ti = kwargs['ti']
        print("Extracting Data....By Doing my first task!")
        fectch_data = {'data': [1,2,3,4,5]}
        ti.xcom_push(key='return_result', value=fectch_data)



    @task.python
    def second_task(**kwargs):
        ti = kwargs['ti']
        #pulling the data from xcoms using the 'ti' object
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']
        print("transforming the data Doing my second task!")
        
        tranformed_data = fetched_data * 2
        tranformed_data_dict = {'transf_data': tranformed_data}
        ti.xcom_push(key='second_result', value=tranformed_data_dict)
    

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids='second_task', key='second_result')
        print("Doing my third task!")
        return load_data
    

    #defining the task dependencies

    first = first_task()
    second = second_task()
    third = third_task()
    
    first >> second >> third
# instantiating the dag
xcom_data_kwargs()