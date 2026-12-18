# Acta S19 - Streaming con Spark Structured Streaming

## Objetivo

Crear un query continuo sobre el topic Kafka `sensores.temp`, con ventanas de un minuto y estado temporal por sensor.

## Implementación acordada

- Fuente: Kafka en `127.0.0.1:9092`, topic `sensores.temp`.
- Esquema: `sensor` como string, `valor` como double y `ts` como timestamp.
- Ventana: un minuto sobre `ts`.
- Watermark: diez minutos.
- Sink principal: consola en modo `update`.
- Trigger: cinco segundos.
- Checkpoints separados:
  - `temp-stream`: `~/checkpoints/temp-stream`.
  - `temp-nulos`: `~/checkpoints/temp-nulos`.

## Comportamiento frente a datos tardíos y errores

- Los eventos anteriores al watermark pueden descartarse del estado y no generar nuevas correcciones.
- Una ventana ya emitida puede actualizarse mientras permanezca dentro del estado permitido.
- El esquema roto debe producir `valor == null` y aparecer en el query `temp-nulos`.
- La parada limpia se hace con `q.stop()` y `qn.stop()` sin borrar checkpoint.

## Evidencia pendiente

La ejecución real requiere Kafka activo y el conector Spark-Kafka. El acta registra la configuración implementada y deja documentado que no se sustituye una ejecución real por datos simulados.
