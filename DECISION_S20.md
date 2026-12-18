# Decision S20 - Operación y recuperación del streaming

## Decision

Mantener checkpoints independientes por query y usar `startingOffsets=earliest` solamente en el arranque inicial. A partir de ese momento, el checkpoint conserva el progreso consumido.

## Contexto

`temp-stream` mantiene estado agregado por ventana y sensor. `temp-nulos` consume los mismos eventos parseados pero tiene semántica append y no necesita compartir estado con la agregación.

## Motivo

- Compartir un checkpoint entre queries con distinto estado o sink puede generar recuperaciones incompatibles.
- El modo `update` permite emitir cambios de ventanas todavía válidas.
- El modo `append` es adecuado para cada evento nulo detectado.
- El watermark limita cuánto estado antiguo se conserva.

## Contrapartida

Dos queries crean dos rutas de checkpoint y requieren comprobaciones distintas al reiniciar. También hay que vigilar el retraso del broker y no interpretar eventos tardíos como errores de agregación.

## Resultado

La entrega mantiene dos rutas independientes, un trigger de cinco segundos y una parada limpia con Ctrl+C.
