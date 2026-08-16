from airflow.decorators import dag, task
from datetime import datetime

@dag(
    start_date=datetime(2024,1,1),
    schedule="@daily",
    catchup=False
)
def real_data_pipeline():

    @task
    def extract():
        data = [1, 2, 3, 4]
        print("Extracted:", data)
        return data

    @task
    def transform(data):
        result = [i * 10 for i in data]
        print("Transformed:", result)
        return result

    @task
    def load(data):
        print("Final Output:", data)

    load(transform(extract()))

dag = real_data_pipeline()