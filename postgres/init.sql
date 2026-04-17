-- ============================================================
-- SCHEMA
-- ============================================================

CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    name TEXT,
    age INT,
    gender TEXT,
    country TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE exercises (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    muscle_group TEXT,
    difficulty TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE workouts (
    id SERIAL PRIMARY KEY,
    user_id INT REFERENCES users(id),
    duration INT,
    calories TEXT,
    started_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE workout_exercises (
    id SERIAL PRIMARY KEY,
    workout_id INT REFERENCES workouts(id),
    exercise_id INT REFERENCES exercises(id),
    position INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE sets (
    id SERIAL PRIMARY KEY,
    workout_exercise_id INT REFERENCES workout_exercises(id),
    reps INT,
    weight NUMERIC(6,2),
    rest_seconds INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE events_log (
    id BIGSERIAL PRIMARY KEY,
    user_id INT,
    event_type TEXT,
    payload JSONB,
    source TEXT,
    created_at TIMESTAMP
);

CREATE INDEX idx_users_created_at ON users(created_at);
CREATE INDEX idx_workouts_user_id ON workouts(user_id);
CREATE INDEX idx_events_created_at ON events_log(created_at);


-- ============================================================
-- SEED DATA
-- ============================================================

-- Usuarios (100)
INSERT INTO users (email, name, age, gender, country, created_at)
SELECT
    'user' || i || '@lab.com',
    (ARRAY['Ana','Carlos','Luis','Maria','Sofia','Diego','Valentina','Andres','Camila','Jorge'])[1 + (i % 10)],
    18 + (random() * 42)::int,
    (ARRAY['M','F','M','F','M'])[1 + (i % 5)],
    (ARRAY['Mexico','Colombia','Argentina','Chile','Peru','Venezuela','Ecuador','Bolivia'])[1 + (i % 8)],
    NOW() - (random() * interval '365 days')
FROM generate_series(1, 100) AS s(i);


-- Ejercicios (15)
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
    ('Kettlebell swing',   'Full body','intermedio');


-- Workouts (500, distribuidos en el último año)
INSERT INTO workouts (user_id, duration, calories, started_at, created_at)
SELECT
    (random() * 99 + 1)::int,
    (random() * 90 + 20)::int,
    ((random() * 600 + 100)::int)::text,
    NOW() - (random() * interval '365 days'),
    NOW() - (random() * interval '365 days')
FROM generate_series(1, 500);


-- workout_exercises (1000, referenciando workouts y exercises existentes)
INSERT INTO workout_exercises (workout_id, exercise_id, position, created_at)
SELECT
    (random() * 499 + 1)::int,
    (random() * 14  + 1)::int,
    (row_number() OVER ())::int % 6 + 1,
    NOW() - (random() * interval '365 days')
FROM generate_series(1, 1000);


-- Sets (3000, ~3 sets por workout_exercise)
INSERT INTO sets (workout_exercise_id, reps, weight, rest_seconds, created_at)
SELECT
    (random() * 999 + 1)::int,
    (random() * 15 + 3)::int,
    (random() * 120 + 20)::numeric(6,2),
    (random() * 90 + 30)::int,
    NOW() - (random() * interval '365 days')
FROM generate_series(1, 3000);


-- Events log (2000 eventos variados)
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
FROM generate_series(1, 2000) AS s(i);
