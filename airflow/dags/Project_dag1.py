from airflow import DAG
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import task
from airflow.providers.smtp.operators.smtp import EmailOperator
from datetime import datetime, timedelta, time
from airflow.providers.standard.sensors.time import TimeSensor
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import Variable
import subprocess
import pendulum


# =====================================================
# DAG DEFINITION
# =====================================================

dag = DAG(
    dag_id="opo_pipeline",

    start_date=datetime(2026, 8, 8),

    schedule="@daily",

    catchup=False,

    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
    },
)


# =====================================================
# TASK 1 - WAIT FOR BACKORDER FILE
# =====================================================

wait_for_file = FileSensor(

    task_id="wait_for_file",

    # This path is INSIDE the Docker container
    filepath="back_orders/*.csv",

    # Check every 1 hour
    poke_interval=120,

    # Maximum time this sensor can wait
    timeout=60 * 60,

    # Your filesystem connection
    fs_conn_id="fs_default",

    # IMPORTANT:
    # Worker is released while waiting
    mode="reschedule",

    dag=dag,
)


# =====================================================
# TASK 1 - RUN YOUR EXISTING PYTHON SCRIPT
# =====================================================

@task(dag=dag)
def task_1():

    print("Starting Task 1...")

    subprocess.run(
        [
            "python",
            "/opt/airflow/data/opo_codes/opo_part1.py"
        ],
        check=True
    )

    print("Task 1 executed successfully.")


# =====================================================
# TASK 2 - RUN YOUR EXISTING PYTHON SCRIPT
# =====================================================

@task.sensor(
    poke_interval=60,
    timeout=60 * 60 * 24,
    mode="reschedule"
)
def wait_until_18():
    now = pendulum.now("Asia/Kolkata")

    print(f"Current IST time: {now}")

    return now.time() >= time(18, 0)

@task(
    dag=dag,
    retries=3,
    retry_delay=timedelta(minutes=10),
)
def task_2():

    print("Starting Task 2...")

    subprocess.run(
        [
            "python",
            "/opt/airflow/data/opo_codes/opo_part2.py"
        ],
        check=True
    )

    print("Task 2 Python script completed successfully.")


# =====================================================
# EMAIL AFTER TASK 2
# =====================================================

send_task2_email = EmailOperator(

    task_id="send_task2_email",

    to="jeevinarayan10@gmail.com",
    from_email="airflow@localhost",
    subject="Task 2 Completed - Please Check Results",

    html_content="""
    <h3>Task 2 Completed Successfully</h3>

    <p>
        Task 2 has completed successfully.
    </p>

    <p>
        Please check the generated results.
    </p>

    <p>
        If the results are correct:
        <b>set task2_done = true</b>
    </p>

    <p>
        If the results are not correct:
        <b>set task2_done = false</b>
    </p>

    <p>
        Task 3 will run only when the required conditions are satisfied.
    </p>
    """,
    conn_id="smtp_default",
    dag=dag,
)

wait_for_task2_done = PythonSensor(
    task_id="wait_for_task2_done",
    python_callable=lambda: Variable.get(
        "task2_done",
        default="false"
    ).lower() == "true",
    poke_interval=60,
    timeout=60 * 60 * 24,
    mode="reschedule",
    dag=dag,
)
@task(dag=dag)
def task_3():

    print("Starting Task 3...")

    subprocess.run(
        [
            "python",
            "/opt/airflow/data/opo_codes/opo_part3.py"
        ],
        check=True
    )

    print("Task 3 completed successfully.")

    # Reset variable after successful Task 3
    Variable.set("task2_done", "false")

    print("task2_done reset to false.")
# =====================================================
# CREATE TASK INSTANCES
# =====================================================
t3 = task_3()
t1 = task_1()

t2 = task_2()
wait_time = wait_until_18()

# TASK 1
wait_for_file >> t1


# TASK 2 - INDEPENDENT OF TASK 1
wait_time >> t2
t2 >> send_task2_email


# TASK 3
t1 >> wait_for_task2_done
send_task2_email >> wait_for_task2_done

wait_for_task2_done >> t3