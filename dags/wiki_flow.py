from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

import os
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pipelines.wiki_scrapping import get_wiki_page, transform_data, upload_to_db
# -----------------
# Username: admin
# Password: auto genrated check logs of the container webserver_1   UYpABt7vggsDfSNB 
# You can now log in at: http://localhost:8080
# -----------------

default_args={
    'owner': 'Rishabh_Kumar',
    'start_date': datetime.now() - timedelta(days=1)}
    
with DAG(
    dag_id='scrapper_wiki',
    default_args=default_args,
    schedule='@daily', 
    catchup=False
    ) as dag:

    #extact
    extract_data_from_wiki = PythonOperator(
        task_id='extract_data_from_wiki',
        python_callable=get_wiki_page,
        op_kwargs={
                    'url': 'https://en.wikipedia.org/wiki/List_of_association_football_stadiums_by_capacity'
                    # 'db_connection_string': 'postgresql://postgres:123%40Qwer@localhost:5432/trialanderror',
                    # 'db_connection_strineg': 'sqlite:///football_stadiums.db'},
                    })

    #preprocess and transform
    transform_data_wiki = PythonOperator(
        task_id='transform_data_wiki',
        python_callable=transform_data,
        )
        
    #load to db
    write_data_to_db = PythonOperator(
        task_id='write_data_to_db',
        python_callable= upload_to_db,
    )

    extract_data_from_wiki >> transform_data_wiki >> write_data_to_db
# ----------------------------------
# pipelines/wiki_scrapping.py
# ----------------------------------

