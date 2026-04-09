import os
import pandas as pd
from datetime import datetime
import unicodedata

from airflow import Dataset
from airflow.decorators import dag, task, task_group
from airflow.sensors.filesystem import FileSensor
from airflow.operators.bash import BashOperator
from airflow.providers.mongo.hooks.mongo import MongoHook

# Define paths and the Dataset for Data-Aware Scheduling
RAW_FILE = '/opt/airflow/data/tiktok_google_play_reviews_backup.csv'
PROCESSED_FILE = '/opt/airflow/data/processed_data.csv'
processed_dataset = Dataset(f"file://{PROCESSED_FILE}")



#DAG 1: Data Processing
@dag(
    dag_id='1_process_reviews_data',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['processing']
)
def process_reviews_data():
    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath=RAW_FILE,
        poke_interval=10,
        timeout=600
    )

    #Empty Flow: Bash script
    file_empty_log = BashOperator(
        task_id='file_empty_log',
        bash_command='echo "The file is empty or missing. Skipping processing tasks."'
    )



    #Non-Empty Flow: TaskGroup
    @task_group(group_id='data_processing')
    def processing_group():

        @task
        def replace_nulls():
            df = pd.read_csv(RAW_FILE)
            df.fillna('-', inplace=True)
            df.to_csv('/opt/airflow/data/temp_1.csv', index=False)



        @task
        def sort_data():
            df = pd.read_csv('/opt/airflow/data/temp_1.csv')
            if 'at' in df.columns:
                df['at'] = pd.to_datetime(df['at'], errors='coerce')
                df.sort_values(by='at', inplace=True)
            df.to_csv('/opt/airflow/data/temp_2.csv', index=False)



        @task(outlets=[processed_dataset])
        def clean_content():
            df = pd.read_csv('/opt/airflow/data/temp_2.csv')

            if 'content' in df.columns:
                df['content'] = df['content'].fillna('-').astype(str)

                def remove_emojis(text):
                    return "".join(ch for ch in text if unicodedata.category(ch)[0] in ['L', 'N', 'P', 'Z'])

                df['content'] = df['content'].apply(remove_emojis)

            df = df.fillna('-')
            df.to_csv(PROCESSED_FILE, index=False, na_rep='-')

            # Clean up
            if os.path.exists('/opt/airflow/data/temp_1.csv'): os.remove('/opt/airflow/data/temp_1.csv')
            if os.path.exists('/opt/airflow/data/temp_2.csv'): os.remove('/opt/airflow/data/temp_2.csv')


        # Task level dependencies
        replace_nulls() >> sort_data() >> clean_content()


    # Branching
    @task.branch(task_id='check_file_empty')
    def check_file_empty():
        if not os.path.exists(RAW_FILE) or os.path.getsize(RAW_FILE) == 0:
            return 'file_empty_log'

        # Additional check in case it only contains headers
        try:
            df = pd.read_csv(RAW_FILE)
            if df.empty:
                return 'file_empty_log'
        except pd.errors.EmptyDataError:
            return 'file_empty_log'

        return 'data_processing.replace_nulls'

    # Dependency mapping handle
    branch_task = check_file_empty()
    proc_group = processing_group()

    # DAG level dependencies
    wait_for_file >> branch_task >> [file_empty_log, proc_group]



# Call DAG 1
process_reviews_data()



# DAG 2: Load to MongoDB
@dag(
    dag_id='2_load_to_mongodb',
    start_date=datetime(2024, 1, 1),
    schedule=[processed_dataset],
    catchup=False,
    tags=['database']
)
def load_to_mongodb():
    @task
    def load_data_to_mongo():
        hook = MongoHook(mongo_conn_id='mongo_default')
        client = hook.get_conn()
        collection = client.tiktok_analysis.reviews

        # Drop existing collection if DAG reruns
        collection.drop()

        # process 10000 rows at a time
        chunk_size = 10000
        total_inserted = 0

        for chunk in pd.read_csv(PROCESSED_FILE, keep_default_na=False, chunksize=chunk_size):

            # Convert just this small chunk to a dictionary
            records = chunk.to_dict(orient='records')

            if records:
                # Insert the chunk into MongoDB
                collection.insert_many(records)
                total_inserted += len(records)
                print(f"Inserted {len(records)} rows... Total so far: {total_inserted}")

        print(f"✅ Success! Loaded a total of {total_inserted} records into MongoDB in chunks.")

    load_data_to_mongo()


# Call DAG 2
load_to_mongodb()