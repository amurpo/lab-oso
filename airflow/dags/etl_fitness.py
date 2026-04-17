"""
DAG: etl_fitness
Pipeline: PostgreSQL → ClickHouse
Tablas: workouts, exercises, sets, fact_workout_detail (desnormalizada)
Schedule: diario
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2
import clickhouse_connect
import logging

logger = logging.getLogger(__name__)

PG_CONFIG = {
    "dbname": "app_db",
    "user": "admin",
    "password": "admin",
    "host": "postgres",
    "port": 5432,
}

CH_CONFIG = {
    "host": "clickhouse",
    "port": 8123,
    "username": "admin",
    "password": "admin123",
}


# ──────────────────────────────────────────────
# HELPERS
# ──────────────────────────────────────────────

def _pg():
    return psycopg2.connect(**PG_CONFIG)

def _ch():
    return clickhouse_connect.get_client(**CH_CONFIG)


# ──────────────────────────────────────────────
# WORKOUTS
# ──────────────────────────────────────────────

def extract_workouts(**context):
    conn = _pg()
    cur = conn.cursor()
    cur.execute("SELECT id, user_id, duration, calories, started_at, created_at FROM workouts ORDER BY id")
    rows = cur.fetchall()
    cur.close(); conn.close()
    logger.info(f"workouts extraídos: {len(rows)}")
    context['ti'].xcom_push(key='workouts', value=rows)


def load_workouts(**context):
    rows = context['ti'].xcom_pull(key='workouts')
    if not rows:
        return

    cleaned = []
    for id, user_id, duration, calories, started_at, created_at in rows:
        if duration is not None and duration < 0:
            duration = None
        try:
            cal = float(calories) if calories else None
        except (ValueError, TypeError):
            cal = None
        cleaned.append((id, user_id or 0, duration, cal,
                         started_at or created_at, created_at))

    ch = _ch()
    ch.command("""
        CREATE TABLE IF NOT EXISTS workouts_clean (
            id         UInt32,
            user_id    UInt32,
            duration   Nullable(Int32),
            calories   Nullable(Float32),
            started_at DateTime,
            created_at DateTime
        ) ENGINE = MergeTree()
        ORDER BY (id, created_at)
        PARTITION BY toYYYYMM(created_at)
    """)
    ch.command("TRUNCATE TABLE workouts_clean")
    ch.insert("workouts_clean", cleaned,
              column_names=["id", "user_id", "duration", "calories", "started_at", "created_at"])
    logger.info(f"workouts cargados en ClickHouse: {len(cleaned)}")


# ──────────────────────────────────────────────
# EXERCISES
# ──────────────────────────────────────────────

def extract_exercises(**context):
    conn = _pg()
    cur = conn.cursor()
    cur.execute("SELECT id, name, muscle_group, difficulty, created_at FROM exercises ORDER BY id")
    rows = cur.fetchall()
    cur.close(); conn.close()
    logger.info(f"exercises extraídos: {len(rows)}")
    context['ti'].xcom_push(key='exercises', value=rows)


def load_exercises(**context):
    rows = context['ti'].xcom_pull(key='exercises')
    if not rows:
        return

    ch = _ch()
    ch.command("""
        CREATE TABLE IF NOT EXISTS exercises_clean (
            id           UInt32,
            name         String,
            muscle_group String,
            difficulty   String,
            created_at   DateTime
        ) ENGINE = MergeTree()
        ORDER BY id
    """)
    ch.command("TRUNCATE TABLE exercises_clean")
    cleaned = [(id, name or '', mg or '', diff or '', created_at)
               for id, name, mg, diff, created_at in rows]
    ch.insert("exercises_clean", cleaned,
              column_names=["id", "name", "muscle_group", "difficulty", "created_at"])
    logger.info(f"exercises cargados en ClickHouse: {len(cleaned)}")


# ──────────────────────────────────────────────
# SETS
# ──────────────────────────────────────────────

def extract_sets(**context):
    conn = _pg()
    cur = conn.cursor()
    cur.execute("SELECT id, workout_exercise_id, reps, weight, rest_seconds, created_at FROM sets ORDER BY id")
    rows = cur.fetchall()
    cur.close(); conn.close()
    logger.info(f"sets extraídos: {len(rows)}")
    context['ti'].xcom_push(key='sets', value=rows)


def load_sets(**context):
    rows = context['ti'].xcom_pull(key='sets')
    if not rows:
        return

    ch = _ch()
    ch.command("""
        CREATE TABLE IF NOT EXISTS sets_clean (
            id                   UInt32,
            workout_exercise_id  UInt32,
            reps                 Nullable(Int32),
            weight               Nullable(Float32),
            rest_seconds         Nullable(Int32),
            created_at           DateTime
        ) ENGINE = MergeTree()
        ORDER BY (id, created_at)
        PARTITION BY toYYYYMM(created_at)
    """)
    ch.command("TRUNCATE TABLE sets_clean")
    cleaned = [(id, we_id or 0, reps, float(weight) if weight else None, rest, created_at)
               for id, we_id, reps, weight, rest, created_at in rows]
    ch.insert("sets_clean", cleaned,
              column_names=["id", "workout_exercise_id", "reps", "weight", "rest_seconds", "created_at"])
    logger.info(f"sets cargados en ClickHouse: {len(cleaned)}")


# ──────────────────────────────────────────────
# FACT TABLE (desnormalizada para analytics)
# ──────────────────────────────────────────────

def build_fact_table(**context):
    """
    Une todas las tablas en una fact table plana:
    usuario → workout → ejercicio → set
    Ideal para dashboards en Metabase.
    """
    conn = _pg()
    cur = conn.cursor()
    cur.execute("""
        SELECT
            s.id                        AS set_id,
            u.id                        AS user_id,
            u.name                      AS user_name,
            u.age                       AS user_age,
            u.gender                    AS user_gender,
            u.country                   AS user_country,
            w.id                        AS workout_id,
            w.duration                  AS workout_duration,
            CASE WHEN w.calories ~ '^[0-9.]+$'
                 THEN w.calories::float ELSE NULL END AS workout_calories,
            w.started_at                AS workout_date,
            e.name                      AS exercise_name,
            e.muscle_group,
            e.difficulty,
            we.position                 AS exercise_position,
            s.reps,
            s.weight,
            s.rest_seconds,
            s.created_at
        FROM sets s
        JOIN workout_exercises we ON we.id = s.workout_exercise_id
        JOIN workouts w           ON w.id  = we.workout_id
        JOIN users u              ON u.id  = w.user_id
        JOIN exercises e          ON e.id  = we.exercise_id
        ORDER BY s.id
    """)
    rows = cur.fetchall()
    cur.close(); conn.close()
    logger.info(f"fact_workout_detail filas: {len(rows)}")
    context['ti'].xcom_push(key='fact', value=rows)


def load_fact_table(**context):
    rows = context['ti'].xcom_pull(key='fact')
    if not rows:
        return

    ch = _ch()
    ch.command("""
        CREATE TABLE IF NOT EXISTS fact_workout_detail (
            set_id            UInt32,
            user_id           UInt32,
            user_name         String,
            user_age          Nullable(Int32),
            user_gender       String,
            user_country      String,
            workout_id        UInt32,
            workout_duration  Nullable(Int32),
            workout_calories  Nullable(Float32),
            workout_date      Nullable(DateTime),
            exercise_name     String,
            muscle_group      String,
            difficulty        String,
            exercise_position Nullable(Int32),
            reps              Nullable(Int32),
            weight            Nullable(Float32),
            rest_seconds      Nullable(Int32),
            created_at        DateTime
        ) ENGINE = MergeTree()
        ORDER BY (user_id, workout_id, set_id)
        PARTITION BY toYYYYMM(created_at)
    """)
    ch.command("TRUNCATE TABLE fact_workout_detail")
    ch.insert("fact_workout_detail", rows, column_names=[
        "set_id", "user_id", "user_name", "user_age", "user_gender", "user_country",
        "workout_id", "workout_duration", "workout_calories", "workout_date",
        "exercise_name", "muscle_group", "difficulty", "exercise_position",
        "reps", "weight", "rest_seconds", "created_at",
    ])
    logger.info(f"fact_workout_detail cargada: {len(rows)} filas")


# ──────────────────────────────────────────────
# VALIDACIÓN FINAL
# ──────────────────────────────────────────────

def validate(**context):
    ch = _ch()
    tables = ["workouts_clean", "exercises_clean", "sets_clean", "fact_workout_detail"]
    for t in tables:
        count = ch.query(f"SELECT COUNT(*) FROM {t}").result_set[0][0]
        logger.info(f"  {t}: {count} filas")
        assert count > 0, f"Tabla vacía: {t}"


# ──────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────

default_args = {
    "owner": "amurpo",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="etl_fitness",
    default_args=default_args,
    start_date=datetime(2026, 4, 15),
    schedule_interval="@daily",
    catchup=False,
    tags=["fitness", "etl", "production"],
    description="ETL: PostgreSQL → ClickHouse (workouts, exercises, sets, fact table)",
) as dag:

    # Workouts
    t_ext_w  = PythonOperator(task_id="extract_workouts",  python_callable=extract_workouts,  provide_context=True)
    t_load_w = PythonOperator(task_id="load_workouts",     python_callable=load_workouts,     provide_context=True)

    # Exercises
    t_ext_e  = PythonOperator(task_id="extract_exercises", python_callable=extract_exercises, provide_context=True)
    t_load_e = PythonOperator(task_id="load_exercises",    python_callable=load_exercises,    provide_context=True)

    # Sets
    t_ext_s  = PythonOperator(task_id="extract_sets",      python_callable=extract_sets,      provide_context=True)
    t_load_s = PythonOperator(task_id="load_sets",         python_callable=load_sets,         provide_context=True)

    # Fact table (depende de que todo esté cargado)
    t_build_fact = PythonOperator(task_id="build_fact_table", python_callable=build_fact_table, provide_context=True)
    t_load_fact  = PythonOperator(task_id="load_fact_table",  python_callable=load_fact_table,  provide_context=True)

    # Validación
    t_validate = PythonOperator(task_id="validate", python_callable=validate, provide_context=True)

    # Pipeline
    t_ext_w  >> t_load_w
    t_ext_e  >> t_load_e
    t_ext_s  >> t_load_s

    [t_load_w, t_load_e, t_load_s] >> t_build_fact >> t_load_fact >> t_validate
