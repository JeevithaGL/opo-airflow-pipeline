from airflow.decorators import dag, task
from datetime import datetime
import pandas as pd

@dag(
    start_date=datetime(2024,1,1),
    schedule="@daily",
    catchup=False
)
def csv_pipeline():

    @task
    def extract():
        df = pd.read_csv("/opt/airflow/dags/data/input.csv")
        print(df)
        return df.to_dict()

    @task
    def transform(data):
        df = pd.DataFrame(data)
        df["amount"] = df["amount"] * 2
        print(df)
        return df.to_dict()

    @task
    def load(data):
        df = pd.DataFrame(data)
        df.to_csv("/opt/airflow/dags/data/output.csv", index=False)
        print("Saved output!")

    load(transform(extract()))

dag = csv_pipeline()