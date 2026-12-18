# Entrega 02

## Predicción

Antes de ejecutar el job se espera que la cobertura dependa del universo disponible en el Parquet y de la completitud de cada serie.

## Resultado

El job se ejecutó en WSL con PySpark 3.5.9 y terminó sin discrepancias entre RDD, DataFrame, Spark SQL y SQLite. La salida real quedó en `data/serving/spark/cobertura_decada/`.

## Decisiones

Se usa el indicador y la década como clave. Solo se cuentan valores no nulos, países distintos y rangos de años con dato.
Se estudiará el número de particiones y el efecto del shuffle al agrupar.

## Evidencia

La evidencia real incluye el subdirectorio `evidencias/spark-events/` y el fichero generado en el directorio de salida.

## País

El cálculo toma los países presentes en los datos, no una lista fija.

## Pendientes

- Ejecutar la prueba de streaming S19 con Kafka activo.
- Comparar el tamaño y lectura de CSV frente a Parquet.
