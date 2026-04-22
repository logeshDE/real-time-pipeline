from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "loki",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="user_activity_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 4, 21),
    schedule="*/10 * * * *",
    catchup=False,
    tags=["kafka", "spark", "minio"],
) as dag:

    check_minio = BashOperator(
        task_id="check_minio",
        bash_command="""
        curl -f http://localhost:9000/minio/health/live
        """
    )

    create_bucket_if_needed = BashOperator(
        task_id="create_bucket_if_needed",
        bash_command="""
        mc alias set local http://localhost:9000 minioadmin minioadmin &&
        mc mb local/user-activity || true
        """
    )

    run_producer = BashOperator(
        task_id="run_producer",
        bash_command="""
        cd /home/loki/real-time-pipeline/kafka &&
        python producer.py
        """
    )

    run_spark_job = BashOperator(
        task_id="run_spark_job",
        bash_command="""
        rm -rf /tmp/spark-checkpoint &&
        cd /home/loki/real-time-pipeline/spark &&
        spark-submit \
          --master local[*] \
          --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4 \
          --conf spark.hadoop.fs.s3a.endpoint=http://localhost:9000 \
          --conf spark.hadoop.fs.s3a.access.key=minioadmin \
          --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
          --conf spark.hadoop.fs.s3a.path.style.access=true \
          --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
          --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
          spark_stream.py
        """
    )

    verify_output = BashOperator(
        task_id="verify_output",
        bash_command="""
        mc alias set local http://localhost:9000 minioadmin minioadmin &&
        mc ls local/user-activity/output/popular_pages/ || true
        """
    )

    check_minio >> create_bucket_if_needed >> run_producer >> run_spark_job >> verify_output
