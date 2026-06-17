# ef-shared-kafka

Paquete interno **versionado** con la definición canónica del plano de eventos
del análisis clínico en vivo. Es la **fuente única de verdad** de:

- Los **7 topics** (`session.started`, `session.ended`, `recording.ready`,
  `voice.transcription.ready`, `voice.ready`, `vision.ready`, `emotion.ready`).
- El **envelope común** (`schema_version`, `event_id`, `session_id`,
  `occurred_at`, `producer`, `data`) con validación Pydantic.
- Los **payloads por topic**. En particular, `voice.ready` y `vision.ready`
  transportan **vectores normalizados** (`V1..V7` / `R1..R10` / `C1..C7`, cada
  uno en `[0.0, 1.0]`), **no** transcripción ni landmarks. Los nombres de
  campo y la validación reflejan el esquema de ingesta de
  `ef-reporting-service`, de modo que un consumidor en vivo puede mapear un
  evento a un DTO de ingesta 1:1.
- Un **`SafeProducer` fail-open** (nunca rompe el flujo; reconecta; cuenta
  drops) y un **`IdempotentConsumer`** at-least-once desacoplado del store de
  dedupe (`DedupeStore`, inyectable: Postgres `live.processed_event` o Redis).

> **Por qué un paquete y no copiar `shared/kafka`:** copiar el contrato a cada
> repo genera *drift* (cada servicio diverge en envelope, garantías de entrega,
> claves de vector). Un paquete versionado lo elimina (DRY) y permite validar
> el contrato con un único schema.

## Instalación (consumo desde cada servicio)

Hasta publicar en un índice privado, se consume por path (editable, dev) o por
git URL (CI/prod):

```bash
# editable, desarrollo local
pip install -e ../ef-shared-kafka
# o git (cuando sea su propio repo)
pip install "ef-shared-kafka @ git+https://bitbucket.org/emeraldfirelabs/ef-shared-kafka.git@<tag>"
```

`poetry` (voice / reporting):

```toml
ef-shared-kafka = { path = "../ef-shared-kafka", develop = true }
```

## Uso

```python
from ef_shared_kafka import SafeProducer, build_event, partition_key, TOPIC_VOICE_READY

producer = SafeProducer(bootstrap_servers=BOOTSTRAP, enabled=KAFKA_ENABLED, client_id="voice-service")
await producer.start()

event = build_event(
    TOPIC_VOICE_READY,
    session_id=session_id,
    producer="voice-service",
    event_id=f"{session_id}:{window_index}:voice",  # determinista -> dedupe correcto
    data={"window_index": w, "subject_id": sid, "start_ms": a, "end_ms": b, "voice_variables": vars7},
)
await producer.emit(TOPIC_VOICE_READY, key=session_id, value=event)
```

## Sincronía con el motor (regla dura)

Las claves `VOICE_VARIABLE_KEYS` / `FACE_VARIABLE_KEYS` / `BODY_VARIABLE_KEYS`
son un espejo de `ef-reporting-service` `src/domain/entities/constants.py`
(`EXPECTED_VOICE_KEYS` / `EXPECTED_FACE_KEYS` / `EXPECTED_BODY_KEYS`). El
dominio del motor es **puro** (sin dependencias externas), por eso no puede
importar este paquete; el acoplamiento se mantiene con el test guardia
`tests/test_contracts.py::test_expected_key_sets_match_engine_literals`. Si el
motor cambia las claves, este paquete debe seguirlo y subir de versión.

## Tests

```bash
pip install -e ".[dev]"
pytest
```
