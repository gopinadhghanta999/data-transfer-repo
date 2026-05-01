from airflow.sdk import dag,task

@dag(
    dag_id = 'parallel_dag',
)

def parallel_dag():

    @task.python
    def extract_task(**kwargs):
        print("Doing my first task!")
        ti = kwargs['ti']
        extracted_data_api = {'api_extracted_data': [1,2,3,4,5],
                            'db_extracted_data': [6,7,8,9,10],
                            's3_extracted_data': [11,12,13,14,15]}
    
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
    
    @task.python
    def load_task(**kwargs):
        print("Doing my fifth task! Loading Data...")
        ti = kwargs['ti']
        api_data = ti.xcom_pull(task_ids='transform_task_api', key='transformed_api_data')
        db_data = ti.xcom_pull(task_ids='transform_task_db', key='transformed_db_data')
        s3_data = ti.xcom_pull(task_ids='transform_task_s3', key='transformed_s3_data')
        
        print(f"Loaded Data: API Data: {api_data}, DB Data: {db_data}, S3 Data: {s3_data}")

    #defining the task dependencies
    first = extract_task()
    second = transform_task_api()
    third = transform_task_db()
    fourth = transform_task_s3()
    fifth = load_task()

    
    first >> [second, third, fourth] >> fifth
# instantiating the dag
parallel_dag()