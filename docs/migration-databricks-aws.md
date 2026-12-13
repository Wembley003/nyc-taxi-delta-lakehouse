# Migración a Databricks / AWS

Este proyecto corre en local con PySpark + Delta Lake y un layout de
lakehouse que es el mismo que en la nube. Nada del código de
transformación cambia al migrar: cambia dónde viven los datos y quién
orquesta. Esta nota es el mapa de esa migración, paso por paso.

## Qué ya es igual en local y en la nube

| Pieza local | Equivalente Databricks / AWS |
|---|---|
| `lakehouse/bronze_trips` (Delta) | Tabla Delta en `s3://nyc-taxi-lakehouse-bronze/` (Unity Catalog `bronze.trips`) |
| `lakehouse/silver_trips` (Delta, MERGE) | Tabla Delta en `s3://nyc-taxi-lakehouse-silver/` (`silver.trips`) |
| `lakehouse/gold_*` (Delta) | Tablas Delta en `s3://nyc-taxi-lakehouse-gold/` (`gold.*`) |
| `TAXI_LAKEHOUSE_DIR` | `s3://...` como raíz; solo cambia la variable de entorno |
| `dags/nyc_taxi_lakehouse.py` | Mismo DAG, importado en Airflow (MWAA) o en Databricks Workflows |
| `terraform/` | `terraform apply` crea los buckets, la base Glue y el rol de ejecución |

## Paso 1. Infraestructura (Terraform)

```bash
cd terraform
terraform init
terraform apply   # crea 3 buckets S3, la base Glue y el rol IAM spark-jobs
```

Los outputs (`bronze_bucket`, `silver_bucket`, `gold_bucket`,
`glue_database`, `spark_jobs_role_arn`) son los valores que usa el paso 2.

## Paso 2. Datos: del disco local a S3

Subir los dos parquet mensuales y el lookup al bucket bronze, con la
misma estructura de carpetas que `data/raw/`:

```bash
aws s3 cp data/raw/yellow_tripdata_2024-01.parquet s3://nyc-taxi-lakehouse-bronze/raw/
aws s3 cp data/raw/yellow_tripdata_2024-02.parquet s3://nyc-taxi-lakehouse-bronze/raw/
aws s3 cp data/raw/taxi_zone_lookup.csv        s3://nyc-taxi-lakehouse-bronze/raw/
```

## Paso 3. Spark en Databricks: lo que cambia (y lo que no)

- **No cambia:** `src/taxi_lakehouse/transforms.py`,
  `pipeline_stages.py`, `streaming.py` ni el DAG. Las funciones reciben
  DataFrames y devuelven DataFrames; el motor es el mismo.
- **Desaparece:** `src/taxi_lakehouse/spark.py`. En Databricks el
  clúster ya trae Delta Lake y `spark` existe como variable global; el
  `build_spark()` local se sustituye por `spark` directamente.
- **Cambia una línea:** `lakehouse_dir()` pasa a devolver
  `s3://nyc-taxi-lakehouse-silver` (o la raíz `dbfs:/...` según el
  workspace). Las rutas de las tablas se construyen igual.
- **Auto Loader en vez de lectura por lotes:** el `bronze_load` de
  `pipeline_stages.py` lee `spark.read.parquet(ruta)`. En Databricks se
  sustituye por Auto Loader para ingesta incremental continua:

```python
bronze = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", "s3://nyc-taxi-lakehouse-bronze/_schemas/")
    .load("s3://nyc-taxi-lakehouse-bronze/raw/")
)
```

- **Streaming real con Kafka:** `streaming.py` ya aísla el cambio:
  la única línea que cambia es la fuente del `readStream`:

```python
# local (demo):  .format("json") sobre data/stream_in/
# producción:   .format("kafka")
#                  .option("kafka.bootstrap.servers", "<broker>:9092")
#                  .option("subscribe", "yellow-trips")
```

  En AWS el tópico vive en MSK (Managed Streaming for Apache Kafka);
  el resto del query (parseo, Delta sink, checkpoint) es idéntico.
- **Orquestación:** el DAG de `dags/` se importa tal cual en
  Airflow (MWAA) o se reescribe como Databricks Workflow con las
  mismas 4 tareas en el mismo orden (bronze → silver → gold → quality).
- **Catálogo:** las tablas se registran en Unity Catalog
  (`bronze.trips`, `silver.trips`, `gold.*`) en vez de rutas sueltas;
  el MERGE de silver y el `OPTIMIZE`/`VACUUM` de Delta funcionan igual.

## Paso 4. Qué no está en este repo (y por qué)

- **Sin cuenta AWS real:** no hay `terraform apply` ejecutado ni
  buckets creados; la IaC está validada (`terraform validate` en
  verde) pero no aplicada. Aplicarla cuesta dinero real y necesita
  credenciales de la organización.
- **Sin clúster Databricks:** el pipeline corre en modo local
  (`local[2]`); en Databricks correría en un clúster con los mismos
  jobs y los mismos tiempos por orden de magnitud (los 5.8 M de viajes
  de dos meses son minutos en un clúster pequeño).
- **Sin Kafka real:** el streaming se demuestra con archivos JSON
  como fuente; el productor `scripts/produce_stream_events.py` simula
  el tópico. El cambio a Kafka es una línea (ver arriba).
