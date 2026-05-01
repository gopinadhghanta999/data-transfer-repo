from airflow.sdk import dag,task

@dag(
    dag_id = 'branching_dag',
)

def branching_dag():

    @task.python
    def extract_task(**kwargs):
        print("Doing my first task!")
        ti = kwargs['ti']
        extracted_data_api = {'api_extracted_data': [1,2,3,4,5],
                            'db_extracted_data': [6,7,8,9,10],
                            's3_extracted_data': [11,12,13,14,15],
                            'weekendflag': False}
    
        ti.xcom_push(key='extracted_data', value=extracted_data_api)
    
    @task.python
    def transform_task_api(**kwargs):
        print("Doing my second task!")
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task', key='extracted_data')['api_extracted_data']
        
        transformed_data_api = [i * 2 for i in extracted_data]
        ti.xcom_push(key='transformed_api_data', value=transformed_data_api)
    
    @task.python
    def transform_task_db(**kwargs):
        print("Doing my third task!")
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task', key='extracted_data')['db_extracted_data']
        
        transformed_data_db = [i + 10 for i in extracted_data]
        ti.xcom_push(key='transformed_db_data', value=transformed_data_db)
    @task.python
    def transform_task_s3(**kwargs):
        print("Doing my fourth task!")
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(task_ids='extract_task', key='extracted_data')['s3_extracted_data']
        
        transformed_data_s3 = [i - 5 for i in extracted_data]
        ti.xcom_push(key='transformed_s3_data', value=transformed_data_s3)
    
    # creating branch based on the 'weekendflag' value in the xcoms
    @task.branch
    def decider_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_task', key='extracted_data')['weekendflag']
        if weekend_flag:
            return 'no_load_task'
        else:
            return 'load_task'


    @task.python
    def load_task(**kwargs):
        print("Doing my fifth task! Loading Data...")
        ti = kwargs['ti']
        api_data = ti.xcom_pull(task_ids='transform_task_api', key='transformed_api_data')
        db_data = ti.xcom_pull(task_ids='transform_task_db', key='transformed_db_data')
        s3_data = ti.xcom_pull(task_ids='transform_task_s3', key='transformed_s3_data')
        
        print(f"Loaded Data: API Data: {api_data}, DB Data: {db_data}, S3 Data: {s3_data}")

    @task.bash
    def no_load_task():
        print("It's weekend! No data loading today.")
        return "echo 'No Load Executed'"
    

    #defining the task dependencies
    extract = extract_task()
    transform_api = transform_task_api()
    transform_db = transform_task_db()
    transform_s3 = transform_task_s3()
    decider = decider_task()
    no_load = no_load_task()
    load_task = load_task()

    
    extract >> [transform_api, transform_db, transform_s3] >> decider >> [load_task, no_load]

# instantiating the dag
branching_dag()