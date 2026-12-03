# Análisis de riesgo crediticio en AWS y Power BI

Proyecto de analítica de datos que implementa un pipeline ETL serverless en AWS para procesar solicitudes de préstamo e identificar los segmentos con mayor tasa observada de incumplimiento.

**Stack:** Amazon S3 · AWS IAM · AWS Glue · Python/PySpark · Apache Parquet · Amazon Athena (SQL) · Power BI.

## Arquitectura

```mermaid
flowchart TD
    A[Dataset CSV - Kaggle] --> B[S3 - Raw]
    B --> C[Glue Crawler / Data Catalog]
    C --> D[Glue ETL - PySpark]
    D --> E[S3 - Curated / Parquet]
    E --> F[Glue Crawler / Data Catalog]
    F --> G[Amazon Athena - SQL]
    E --> H[Datos procesados]
    H --> I[Power BI]
    J[AWS IAM - permisos] -.-> D
```

Athena se utilizó para validar y analizar los datos; Power BI para visualizar el dataset procesado.

## Dataset

[Credit Risk Dataset - Kaggle (laotse)](https://www.kaggle.com/datasets/laotse/credit-risk-dataset). Datos que simulan información de un buró de crédito, publicados bajo CC0 (dominio público).

| Dataset | Filas | Columnas |
|---|---:|---:|
| [Original](data/raw/credit_risk_dataset.csv) | 32,581 | 12 |
| [Procesado](data/curated/credit_risk_curated.csv) | 32,409 | 20 |

## Proceso ETL

1. Carga del CSV original a S3 y catalogación con Glue Crawler.
2. Estandarización de tipos y normalización de texto con PySpark.
3. Eliminación de 165 duplicados exactos y 7 registros con edades o antigüedades laborales anómalas.
4. Identificación de faltantes sin imputación mediante `int_rate_missing` y `emp_length_missing`.
5. Creación de identificador y etiqueta de estado, y segmentación por riesgo, ingresos, edad y proporción préstamo/ingreso.
6. Escritura en S3 en formato Parquet y catalogación de los datos procesados para su consulta en Athena.

[Código ETL (Python/PySpark)](glue/credit_risk_etl.py).

## Análisis SQL en Amazon Athena

Se desarrollaron ocho consultas sobre la tabla `creditrisk_db.credit_risk_curated`, utilizando agregaciones, CTE, conversiones de tipos y funciones de ventana.

[Ver el script SQL completo](sql/athena_queries.sql).

| Consulta | Objetivo | Resultados | Evidencia |
|---|---|---|---|
| Q1. Validación general | Contar préstamos, defaults y tasa global | [CSV](sql/resultados/csv/01_validacion_general.csv) | [Captura](sql/resultados/capturas/01_validacion_general.png) |
| Q2. Datos faltantes | Cuantificar valores faltantes marcados por el ETL | [CSV](sql/resultados/csv/02_datos_faltantes.csv) | [Captura](sql/resultados/capturas/02_datos_faltantes.png) |
| Q3. Calificación crediticia | Comparar tasas de default e interés por calificación | [CSV](sql/resultados/csv/03_default_por_calificacion.csv) | [Captura](sql/resultados/capturas/03_default_por_calificacion.png) |
| Q4. Tipo de vivienda | Comparar incumplimiento por tenencia de vivienda | [CSV](sql/resultados/csv/04_default_por_vivienda.csv) | [Captura](sql/resultados/capturas/04_default_por_vivienda.png) |
| Q5. Proporción préstamo/ingreso | Comparar tasas y su salto entre rangos con LAG | [CSV](sql/resultados/csv/05_default_por_lti.csv) | [Captura](sql/resultados/capturas/05_default_por_lti.png) |
| Q6. Segmento de riesgo | Comparar tasas de riesgo bajo, medio y alto | [CSV](sql/resultados/csv/06_segmento_riesgo.csv) | [Captura](sql/resultados/capturas/06_segmento_riesgo.png) |
| Q7. Historial de default | Comparar préstamos con y sin incumplimiento previo | [CSV](sql/resultados/csv/07_historial_default.csv) | [Captura](sql/resultados/capturas/07_historial_default.png) |
| Q8. Motivo del préstamo | Ordenar motivos por tasa y medir su aporte a los defaults | [CSV](sql/resultados/csv/08_ranking_motivos.csv) | [Captura](sql/resultados/capturas/08_ranking_motivos.png) |

## Principales hallazgos

- El 21.9% de los préstamos registra default (7,088 de 32,409).
- La tasa de default sube de 20.8% en la calificación C a 59.0% en D.
- Los prestatarios que alquilan registran 31.6% de default, frente a 12.6% con hipoteca y 7.5% con vivienda propia.
- Cuando el préstamo equivale al 30% o más del ingreso anual, el default alcanza 65.6%, frente al 11.6% cuando es menor al 10%.
- Los prestatarios con historial previo de default registran 37.9%, frente al 18.4% sin historial.
- El segmento de riesgo alto registra 61.2% de default, frente al 13.1% del segmento bajo.
- La consolidación de deudas presenta la mayor tasa de default por motivo (28.7%).
- El monto asociado a préstamos en default asciende a 76.93 millones (no equivale a pérdidas realizadas).

## Dashboard en Power BI

Para explorar el dashboard interactivo en tiempo real haga clic en la imagen de abajo :

[![Ver Dashboard en Power BI](Para explorar el dashboard interactivo en tiempo real haga clic en la imagen de abajo :

[![Ver Dashboard en Power BI](doc/dashboard/01_resumen_ejecutivo.png)](https://app.powerbi.com/groups/me/reports/4cb1ef3d-ed08-467d-b974-2e9dfebfd129/6986c343084cb4abd1f7?experience=power-bi)

---.png)](https://app.powerbi.com/view?r=eyJrIjoiYTE4OGQ2MjAtOGUxMS00MWQ1LTg0MTUtNWI5NzgzZjg0NjNiIiwidCI6ImY5MzRlNWY3LTAwODgtNGJlZS1hN2RlLWI5ZWNjNWY2OTQxZCIsImMiOjR9)

---

## Reproducibilidad

1. Descargar el CSV original o utilizar el incluido en el repositorio (delimitador punto y coma).
2. Cargarlo en S3, crear el Data Catalog y configurar los permisos de IAM.
3. Ajustar las constantes BUCKET, DATABASE y TABLE_RAW del script ETL a los recursos propios; ejecutar el job en AWS Glue.
4. Catalogar la salida Parquet y ejecutar las ocho consultas en Athena. Ajustar el nombre de la tabla si es distinto.
5. Abrir el archivo PBIX en Power BI Desktop. Si requiere actualizar la fuente, editar su ruta o conexión en Power Query.

## Limitaciones

- Datos simulados, sin fechas para análisis temporal.
- Análisis descriptivo: las asociaciones no implican causalidad ni constituyen predicciones individuales.
- La segmentación de riesgo está basada en la calificación crediticia existente; no es un modelo de scoring.
- El monto en default no representa necesariamente una pérdida financiera efectiva.

## Siguientes pasos

- Automatizar el pipeline con eventos y Step Functions.
- Evaluar particionamiento a medida que aumente el volumen.
- Incorporar datos temporales y evaluar un modelo predictivo en un proyecto posterior.

## Autor

Bryan Ventura | Ingeniería Industrial · Data Analytics · Business Intelligence

[GitHub](https://github.com/bryanventura-data) · [LinkedIn](https://www.linkedin.com/in/bryanventuravela/)

