#!/usr/bin/env python3
"""
setup_metabase.py
Configura Metabase desde cero: usuario admin, conexión a PostgreSQL,
colección Fitness Lab, preguntas y dashboard.

Uso: python3 setup_metabase.py
"""

import urllib.request
import json
import os
import sys
import time

BASE = os.environ.get("METABASE_URL", "http://localhost:3000")


def call(method, path, payload=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Metabase-Session"] = token
    data = json.dumps(payload).encode() if payload else None
    req = urllib.request.Request(f"{BASE}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req) as r:
            body = r.read().decode()
            return json.loads(body) if body.strip() else {}
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            return {"_http_error": e.code, "_body": body}


# ── 1. Login o setup inicial ──────────────────────────────────

props = call("GET", "/api/session/properties")
setup_token = props.get("setup-token")

if setup_token:
    print("Ejecutando setup inicial de Metabase...")
    call("POST", "/api/setup", {
        "token": setup_token,
        "user": {
            "first_name": "Admin",
            "last_name": "Lab",
            "email": "admin@lab.com",
            "password": "admin1234",
            "site_name": "Fitness Lab",
        },
        "prefs": {"site_name": "Fitness Lab", "allow_tracking": False},
    })
    print("  Setup completado.")
else:
    print("Metabase ya estaba configurado, iniciando sesión...")

sess = call("POST", "/api/session", {"username": "admin@lab.com", "password": "admin1234"})
token = sess.get("id")
if not token:
    sys.exit("Error: no se pudo obtener sesión. Verifica usuario y contraseña.")
print(f"  Sesión obtenida.")


# ── 2. Conexión a PostgreSQL ──────────────────────────────────

print("\nConfigurando conexión a PostgreSQL...")
dbs = call("GET", "/api/database", token=token).get("data", [])
pg_db = next((d for d in dbs if d["name"] == "Fitness PostgreSQL"), None)

if not pg_db:
    pg_db = call("POST", "/api/database", {
        "name": "Fitness PostgreSQL",
        "engine": "postgres",
        "details": {
            "host": "postgres",
            "port": 5432,
            "dbname": "app_db",
            "user": "admin",
            "password": "admin",
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "public",
        },
    }, token=token)
    print(f"  Base de datos creada (id={pg_db['id']}).")
else:
    print(f"  Ya existe (id={pg_db['id']}).")

db_id = pg_db["id"]

print("  Esperando sync de tablas...", end="", flush=True)
for _ in range(30):
    meta = call("GET", f"/api/database/{db_id}/metadata", token=token)
    tables = {t["name"]: t["id"] for t in meta.get("tables", [])}
    if all(t in tables for t in ["users", "workouts", "exercises", "sets"]):
        break
    print(".", end="", flush=True)
    time.sleep(3)
print(" listo.")


# ── 3. Colección ──────────────────────────────────────────────

print("\nConfigurando colección...")
colls = call("GET", "/api/collection", token=token)
coll = next((c for c in colls if c["name"] == "Fitness Lab"), None)

if not coll:
    coll = call("POST", "/api/collection", {"name": "Fitness Lab", "color": "#509EE3"}, token=token)
    print(f"  Colección creada (id={coll['id']}).")
else:
    print(f"  Ya existe (id={coll['id']}).")

coll_id = coll["id"]


# ── 4. Preguntas ──────────────────────────────────────────────

QUESTIONS = [
    (
        "Workouts por mes",
        "line",
        """SELECT DATE_TRUNC('month', started_at)::date AS mes, COUNT(*) AS total
           FROM workouts WHERE started_at IS NOT NULL
           GROUP BY 1 ORDER BY 1""",
    ),
    (
        "Sets por grupo muscular",
        "bar",
        """SELECT e.muscle_group, COUNT(s.id) AS total_sets
           FROM sets s
           JOIN workout_exercises we ON we.id = s.workout_exercise_id
           JOIN exercises e ON e.id = we.exercise_id
           GROUP BY 1 ORDER BY 2 DESC""",
    ),
    (
        "Top 10 ejercicios más usados",
        "table",
        """SELECT e.name, e.muscle_group, COUNT(we.id) AS veces_usado
           FROM workout_exercises we
           JOIN exercises e ON e.id = we.exercise_id
           GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10""",
    ),
    (
        "Top 10 usuarios más activos",
        "table",
        """SELECT u.name, u.country, COUNT(w.id) AS workouts,
                  ROUND(AVG(w.duration)::numeric, 1) AS duracion_promedio
           FROM workouts w
           JOIN users u ON u.id = w.user_id
           GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10""",
    ),
    (
        "Peso promedio por ejercicio",
        "table",
        """SELECT e.name, e.muscle_group,
                  ROUND(AVG(s.weight)::numeric, 1) AS peso_prom_kg,
                  ROUND(AVG(s.reps)::numeric, 1)   AS reps_prom
           FROM sets s
           JOIN workout_exercises we ON we.id = s.workout_exercise_id
           JOIN exercises e ON e.id = we.exercise_id
           GROUP BY 1, 2 ORDER BY 3 DESC""",
    ),
    (
        "Workouts por país",
        "bar",
        """SELECT u.country, COUNT(w.id) AS total_workouts
           FROM workouts w
           JOIN users u ON u.id = w.user_id
           GROUP BY 1 ORDER BY 2 DESC""",
    ),
]

print("\nCreando preguntas...")
existing = call("GET", f"/api/collection/{coll_id}/items?models=card", token=token).get("data", [])
existing_names = {c["name"]: c["id"] for c in existing}

card_ids = []
for name, display, sql in QUESTIONS:
    if name in existing_names:
        cid = existing_names[name]
        print(f"  (ya existe) {name} (id={cid})")
    else:
        card = call("POST", "/api/card", {
            "name": name,
            "display": display,
            "collection_id": coll_id,
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": sql},
            },
            "visualization_settings": {},
        }, token=token)
        cid = card["id"]
        print(f"  Creada: {name} (id={cid})")
    card_ids.append(cid)


# ── 5. Dashboard ──────────────────────────────────────────────

print("\nConfigurando dashboard...")
all_dash = call("GET", f"/api/collection/{coll_id}/items?models=dashboard", token=token).get("data", [])
dash = next((d for d in all_dash if d["name"] == "Fitness Overview"), None)

if not dash:
    dash = call("POST", "/api/dashboard", {"name": "Fitness Overview", "collection_id": coll_id}, token=token)
    print(f"  Dashboard creado (id={dash['id']}).")
else:
    print(f"  Ya existe (id={dash['id']}).")

dash_id = dash["id"]

# índice de card_ids → col, row, size_x, size_y
layout = [
    (0,  0,  0, 12, 6),   # Workouts por mes       (ancho completo)
    (1,  0,  6,  6, 6),   # Sets por grupo muscular
    (5,  6,  6,  6, 6),   # Workouts por país
    (2,  0, 12, 12, 6),   # Top ejercicios
    (3,  0, 18,  6, 6),   # Top usuarios
    (4,  6, 18,  6, 6),   # Peso promedio
]

dashcards = [
    {
        "id": -(i + 1),
        "card_id": card_ids[ci],
        "col": col, "row": row,
        "size_x": sx, "size_y": sy,
        "parameter_mappings": [],
        "visualization_settings": {},
    }
    for i, (ci, col, row, sx, sy) in enumerate(layout)
]

call("PUT", f"/api/dashboard/{dash_id}", {"dashcards": dashcards}, token=token)
print(f"  {len(dashcards)} visualizaciones colocadas en el dashboard.")


# ── Resumen ───────────────────────────────────────────────────

print()
print("=" * 50)
print("  Metabase listo")
print("  URL:       http://localhost:3000")
print("  Usuario:   admin@lab.com")
print("  Password:  admin1234")
print("  Dashboard: Fitness Lab → Fitness Overview")
print("=" * 50)
