from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime

# Constants
LATITUDE = 40.7128
LONGITUDE = -74.0060

POSTGRES_CONN_ID = "postgres_default"
API_CONN_ID = "openmeteo_map_api"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 7, 16),
}
with DAG(
    dag_id="etl_weather_dag",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # -------------------- Extract --------------------
    @task()
    def extract_weather_data():

        http_hook = HttpHook(
            http_conn_id=API_CONN_ID,
            method="GET"
        )

        endpoint = (
            f"/v1/forecast?"
            f"latitude={LATITUDE}"
            f"&longitude={LONGITUDE}"
            f"&current_weather=true"
        )

        response = http_hook.run(endpoint)

        return response.json()

    # -------------------- Transform --------------------
    @task()
    def transform_weather_data(weather_data):

        current_weather = weather_data.get("current_weather", {})

        transformed_data = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather.get("temperature"),
            "windspeed": current_weather.get("windspeed"),
            "winddirection": current_weather.get("winddirection"),
            "weathercode": current_weather.get("weathercode"),
        }

        return transformed_data

    # -------------------- Load --------------------
    @task()
    def load_weather_data(transformed_data):

        postgres_hook = PostgresHook(
            postgres_conn_id="weather_postgres"
        )

        conn = postgres_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode INT
            );
        """)

        cursor.execute("""
            INSERT INTO weather_data (
                latitude,
                longitude,
                temperature,
                windspeed,
                winddirection,
                weathercode
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data["latitude"],
            transformed_data["longitude"],
            transformed_data["temperature"],
            transformed_data["windspeed"],
            transformed_data["winddirection"],
            transformed_data["weathercode"]
        ))

        conn.commit()
        cursor.close()
        conn.close()

    # DAG Workflow
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)