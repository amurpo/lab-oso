"""
DAG: seed_data
Propósito: Poblar PostgreSQL con datos de muestra para el lab.
Uso: Disparar manualmente desde Airflow UI cuando quieras resetear los datos.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2
import logging

logger = logging.getLogger(__name__)

PG_CONFIG = {
    "dbname": "app_db",
    "user": "admin",
    "password": "admin",
    "host": "postgres",
    "port": 5432,
}


def truncate_tables(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("TRUNCATE sets, workout_exercises, workouts, exercises, users, events_log RESTART IDENTITY CASCADE")
    conn.commit()
    cur.close()
    conn.close()
    logger.info("Tablas truncadas")


def seed_users(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO users (email, name, age, gender, country, created_at)
        SELECT
            'user' || i || '@lab.com',
            (ARRAY['Ana','Carlos','Luis','Maria','Sofia','Diego','Valentina','Andres','Camila','Jorge'])[1 + (i % 10)],
            18 + (random() * 42)::int,
            (ARRAY['M','F','M','F','M'])[1 + (i % 5)],
            (ARRAY['Mexico','Colombia','Argentina','Chile','Peru','Venezuela','Ecuador','Bolivia'])[1 + (i % 8)],
            NOW() - (random() * interval '365 days')
        FROM generate_series(1, 100) AS s(i)
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("100 usuarios insertados")


def seed_exercises(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO exercises (name, muscle_group, difficulty) VALUES
            ('Sentadilla',         'Piernas',  'intermedio'),
            ('Press de banca',     'Pecho',    'intermedio'),
            ('Peso muerto',        'Espalda',  'avanzado'),
            ('Dominadas',          'Espalda',  'avanzado'),
            ('Press militar',      'Hombros',  'intermedio'),
            ('Curl de biceps',     'Biceps',   'principiante'),
            ('Extensión tríceps',  'Triceps',  'principiante'),
            ('Hip thrust',         'Gluteos',  'intermedio'),
            ('Zancada',            'Piernas',  'principiante'),
            ('Remo con barra',     'Espalda',  'intermedio'),
            ('Fondos en paralelas','Triceps',  'intermedio'),
            ('Elevación lateral',  'Hombros',  'principiante'),
            ('Plancha',            'Core',     'principiante'),
            ('Burpee',             'Full body','avanzado'),
            ('Kettlebell swing',   'Full body','intermedio')
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("15 ejercicios insertados")


def seed_workouts(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO workouts (user_id, duration, calories, started_at, created_at)
        SELECT
            (random() * 99 + 1)::int,
            (random() * 90 + 20)::int,
            ((random() * 600 + 100)::int)::text,
            NOW() - (random() * interval '365 days'),
            NOW() - (random() * interval '365 days')
        FROM generate_series(1, 500)
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("500 workouts insertados")


def seed_workout_exercises(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO workout_exercises (workout_id, exercise_id, position, created_at)
        SELECT
            (random() * 499 + 1)::int,
            (random() * 14  + 1)::int,
            (row_number() OVER ())::int % 6 + 1,
            NOW() - (random() * interval '365 days')
        FROM generate_series(1, 1000)
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("1000 workout_exercises insertados")


def seed_sets(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO sets (workout_exercise_id, reps, weight, rest_seconds, created_at)
        SELECT
            (random() * 999 + 1)::int,
            (random() * 15 + 3)::int,
            (random() * 120 + 20)::numeric(6,2),
            (random() * 90 + 30)::int,
            NOW() - (random() * interval '365 days')
        FROM generate_series(1, 3000)
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("3000 sets insertados")


def seed_events(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO events_log (user_id, event_type, payload, source, created_at)
        SELECT
            (random() * 99 + 1)::int,
            (ARRAY['workout_started','workout_finished','exercise_added','set_logged','goal_reached','app_opened'])[1 + (i % 6)],
            jsonb_build_object(
                'session_id', gen_random_uuid(),
                'value',      (random() * 100)::int,
                'platform',   (ARRAY['ios','android','web'])[1 + (i % 3)]
            ),
            (ARRAY['mobile','web','api'])[1 + (i % 3)],
            NOW() - (random() * interval '180 days')
        FROM generate_series(1, 2000) AS s(i)
    """)
    conn.commit()
    cur.close()
    conn.close()
    logger.info("2000 eventos insertados")


def verify(**context):
    conn = psycopg2.connect(**PG_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        SELECT
            (SELECT COUNT(*) FROM users)             AS users,
            (SELECT COUNT(*) FROM exercises)         AS exercises,
            (SELECT COUNT(*) FROM workouts)          AS workouts,
            (SELECT COUNT(*) FROM workout_exercises) AS workout_exercises,
            (SELECT COUNT(*) FROM sets)              AS sets,
            (SELECT COUNT(*) FROM events_log)        AS events
    """)
    row = cur.fetchone()
    cur.close()
    conn.close()
    labels = ["users", "exercises", "workouts", "workout_exercises", "sets", "events"]
    for label, count in zip(labels, row):
        logger.info(f"  {label}: {count}")
    assert row[0] > 0, "No se insertaron usuarios"
    assert row[2] > 0, "No se insertaron workouts"


default_args = {
    "owner": "lab",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "email_on_failure": False,
}

with DAG(
    dag_id="seed_data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,  # solo manual
    catchup=False,
    tags=["lab", "seed"],
    description="Pobla PostgreSQL con datos de muestra (trigger manual)",
) as dag:

    t_truncate  = PythonOperator(task_id="truncate_tables",      python_callable=truncate_tables,      provide_context=True)
    t_users     = PythonOperator(task_id="seed_users",           python_callable=seed_users,           provide_context=True)
    t_exercises = PythonOperator(task_id="seed_exercises",       python_callable=seed_exercises,       provide_context=True)
    t_workouts  = PythonOperator(task_id="seed_workouts",        python_callable=seed_workouts,        provide_context=True)
    t_we        = PythonOperator(task_id="seed_workout_exercises",python_callable=seed_workout_exercises,provide_context=True)
    t_sets      = PythonOperator(task_id="seed_sets",            python_callable=seed_sets,            provide_context=True)
    t_events    = PythonOperator(task_id="seed_events",          python_callable=seed_events,          provide_context=True)
    t_verify    = PythonOperator(task_id="verify",               python_callable=verify,               provide_context=True)

    t_truncate >> [t_users, t_exercises] >> t_workouts >> t_we >> t_sets >> t_events >> t_verify
