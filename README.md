# Lab de Datos — Fitness Analytics

Stack local para practicar análisis de datos: ingesta, transformación, almacenamiento analítico y visualización.

## Servicios

| Servicio     | URL                    | Usuario          | Contraseña  |
|--------------|------------------------|------------------|-------------|
| Airflow      | http://localhost:8080  | admin            | admin       |
| Metabase     | http://localhost:3000  | admin@lab.com    | admin1234   |
| MinIO        | http://localhost:9001  | admin            | admin123    |
| PostgreSQL   | localhost:5432         | admin            | admin       |
| ClickHouse   | localhost:8123         | admin            | admin123    |

## Levantar el lab

```bash
docker compose up -d
```

La primera vez tarda ~3 minutos mientras:
1. PostgreSQL carga el seed (100 usuarios, 500 workouts, 3000 sets)
2. Airflow inicializa la base y crea el usuario admin
3. Metabase se configura con la conexión a PostgreSQL y el dashboard
4. El DAG `etl_fitness` se dispara automáticamente (PostgreSQL → ClickHouse)

## Resetear desde cero

```bash
docker compose down -v && docker compose up -d
```

## Estructura

```
├── docker-compose.yml       # Stack completo con healthchecks y dependencias
├── setup_metabase.py        # Configura Metabase via API (colección, preguntas, dashboard)
├── postgres/
│   └── init.sql             # Schema + seed de datos de muestra
└── airflow/
    └── dags/
        ├── etl_fitness.py   # ETL diario: PostgreSQL → ClickHouse (4 tablas)
        └── seed_data.py     # DAG manual para re-sembrar datos sin resetear volúmenes
```

## DAGs disponibles

- **etl_fitness** — corre diariamente, carga `workouts`, `exercises`, `sets` y una fact table desnormalizada en ClickHouse.
- **seed_data** — solo manual, trunca y re-inserta todos los datos de muestra en PostgreSQL.

## Requisitos

- Docker + Docker Compose v2
- Python 3.x (solo para correr `setup_metabase.py` manualmente si es necesario)
