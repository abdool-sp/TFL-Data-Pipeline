# TfL Transport Pipeline

[![tests](https://github.com/abdool-sp/TFL-Data-Pipeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/abdool-sp/TFL-Data-Pipeline/actions/workflows/tests.yml)


A data pipeline that collects live arrivals, disruptions and timetables from the Transport for London API, and measures how much longer passengers wait than the timetable implies.

![Dashboard](docs/next_arrivals.png)

## How it works

```mermaid
flowchart LR
    API[TfL API] -->|stops and timetables, daily| Airflow
    API -->|arrivals and disruptions, every 30s| Kafka
    Airflow --> MinIO[(MinIO)]
    Airflow --> Snowflake[(Snowflake)]
    Kafka --> MinIO
    Kafka --> Snowflake
    Snowflake --> Streamlit[Streamlit dashboard]
```

- **Airflow** loads stops and timetables once a day and skips anything that hasn't changed.
- **Kafka** streams live arrivals and disruptions. The consumer updates existing predictions instead of adding duplicates.
- **MinIO** keeps the raw and cleaned JSON.
- **Snowflake** stores the tables and the views behind the dashboard.
- **Streamlit** shows next arrivals, disruptions, busiest stops and service performance.

It currently covers six stops: live arrivals for every line that serves them, and timetables for the Victoria line and bus route 24.

## Measuring service performance

The live feed doesn't say which timetabled trip a train or bus is running, so the pipeline compares the gaps between services instead of individual delays.

The main measure is **excess wait**: the average passenger wait minus the wait the timetable implies. It picks up bunching, where services arrive in pairs and the average gap still looks normal.

Hours when the pipeline wasn't running and bank holidays are left out.

## Tests

```
python -m pytest
```

The tests don't need Kafka, Snowflake or the TfL API, and run on every push with GitHub Actions.

## Setup

You need Python 3.12, Docker Desktop, a Snowflake account and a free [TfL API key](https://api-portal.tfl.gov.uk/).

**1. Install the packages**

```
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

**2. Set up Snowflake**

Create a warehouse, then run `snowflake/create_tables.sql` and `snowflake/create_views.sql`. Create a key pair:

```
openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out tfl_key.p8
openssl rsa -in tfl_key.p8 -pubout -out tfl_key.pub
```

Keep the key outside the project folder and add the public key to your user, without its header and footer lines:

```sql
ALTER USER <your_user> SET RSA_PUBLIC_KEY = '<public key>';
```

**3. Create a `.env` file**

```
AIRFLOW_UID=50000
APP_KEY=<tfl api key>
BASE_URL=https://api.tfl.gov.uk
BUCKET_NAME=tfl
S3_ENDPOINT_URL=http://localhost:9000
AWS_ACCESS_KEY_ID=<minio user>
AWS_SECRET_ACCESS_KEY=<minio password>
SNOWFLAKE_USER=<user>
SNOWFLAKE_ACCOUNT=<account identifier>
SNOWFLAKE_WAREHOUSE=<warehouse>
SNOWFLAKE_DATABASE=TFL_OPEN_DATA
SNOWFLAKE_SCHEMA=tfl_data
SNOWFLAKE_ROLE=<role>
SNOWFLAKE_PRIVATE_KEY_PATH=<full path to tfl_key.p8>
```

**4. Start MinIO, Kafka and Airflow**

```
docker run -d --name minio -p 9000:9000 -p 9001:9001 -e MINIO_ROOT_USER=<minio user> -e MINIO_ROOT_PASSWORD=<minio password> minio/minio server /data --console-address ":9001"
docker compose up -d
```

Create a bucket called `tfl` at http://localhost:9001.

**5. Load the timetables**

Open Airflow at http://localhost:8081 (login `airflow` / `airflow`) and add two connections:

| Connection ID | Type | Settings |
|---|---|---|
| `minio_conn` | Amazon Web Services | MinIO user and password, extra: `{"endpoint_url": "http://host.docker.internal:9000"}` |
| `snowflake_conn` | Snowflake | Same details as `.env`, private key path: `/opt/airflow/keys/snowflake_key.p8` |

Then turn on `TFL_DATA_DAG_V2`.

**6. Start the live stream and dashboard**

Run each command in its own terminal, from the project folder:

```
python kafka/producer.py
python kafka/consumer.py
streamlit run snowflake/dashboard.py
```

The consumer and an open dashboard keep the Snowflake warehouse running, so stop them when you're done.
