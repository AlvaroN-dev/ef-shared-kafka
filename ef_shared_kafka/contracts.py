"""Canonical event contracts for the live-analysis event plane.

This module is the SINGLE SOURCE OF TRUTH for the seven Kafka topics, the
common envelope and the per-topic ``data`` payloads. Every service that
produces or consumes events depends on this package instead of copy-pasting
the contract, which is what prevents schema drift across the polyrepo.

Design rules baked in here:

- The event plane carries ONLY thin control + result JSON. Raw media never
  travels through Kafka (that is LiveKit/Egress territory).
- ``voice.ready`` / ``vision.ready`` carry the NORMALIZED feature vectors that
  the Emotion Engine actually ingests (``V1..V7`` / ``R1..R10`` / ``C1..C7``,
  each in ``[0.0, 1.0]``), NOT raw transcription / landmarks. The field names
  and validation mirror ``ef-reporting-service`` ingestion schema so a live
  consumer can map an event to an ingestion DTO one-to-one. The reporting
  service's ``src/domain/entities/constants.py`` remains the authoritative
  definition of the key sets; the sets below MUST stay in sync with it
  (see ``tests/test_contracts.py`` for the guard rationale).
- ``session_id`` is the partition key for every topic, so all events of a
  session land on one partition and stay ordered per session.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

SCHEMA_VERSION = "1.0"

# --- Topic names (control + results) -------------------------------------
TOPIC_SESSION_STARTED = "session.started"
TOPIC_SESSION_ENDED = "session.ended"
TOPIC_RECORDING_READY = "recording.ready"
TOPIC_VOICE_TRANSCRIPTION_READY = "voice.transcription.ready"
TOPIC_VOICE_READY = "voice.ready"
TOPIC_VISION_READY = "vision.ready"
TOPIC_EMOTION_READY = "emotion.ready"

ALL_TOPICS: tuple[str, ...] = (
    TOPIC_SESSION_STARTED,
    TOPIC_SESSION_ENDED,
    TOPIC_RECORDING_READY,
    TOPIC_VOICE_TRANSCRIPTION_READY,
    TOPIC_VOICE_READY,
    TOPIC_VISION_READY,
    TOPIC_EMOTION_READY,
)

# --- Normalized feature-vector key sets ----------------------------------
# Mirror of ef-reporting-service EXPECTED_VOICE_KEYS / EXPECTED_FACE_KEYS /
# EXPECTED_BODY_KEYS. Kept as frozensets to validate exact-match semantics
# identical to the engine's ingestion validators.
VOICE_VARIABLE_KEYS: frozenset[str] = frozenset({"V1", "V2", "V3", "V4", "V5", "V6", "V7"})
FACE_VARIABLE_KEYS: frozenset[str] = frozenset({"R1", "R2", "R3", "R4", "R5", "R6", "R7", "R8", "R9", "R10"})
BODY_VARIABLE_KEYS: frozenset[str] = frozenset({"C1", "C2", "C3", "C4", "C5", "C6", "C7"})


def _validate_unit_interval_vector(values: dict[str, float], expected_keys: frozenset[str], field_name: str) -> None:
    if set(values.keys()) != set(expected_keys):
        raise ValueError(f"{field_name} keys must exactly match {sorted(expected_keys)}")
    for key, value in values.items():
        if not (0.0 <= value <= 1.0):
            raise ValueError(f"{field_name}[{key}] must be in [0.0, 1.0], got {value}")


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- Per-topic data payloads ---------------------------------------------
class ParticipantRef(_StrictModel):
    subject_id: str
    livekit_identity: str
    role: str


class SessionStartedData(_StrictModel):
    room_name: str
    livekit_url: str
    language: str = "es"
    # session_epoch_ms anchors every *_ms timestamp emitted by Voice/Vision
    # to a single per-session clock, so windows align by magnitude.
    session_epoch_ms: int = Field(..., ge=0)
    participants: list[ParticipantRef] = Field(..., min_length=1)


class SessionEndedData(_StrictModel):
    ended_at: datetime
    reason: str


class RecordingReadyData(_StrictModel):
    video_url: str  # s3://...
    duration_ms: int = Field(..., ge=0)
    egress_id: str


class VoiceTranscriptionReadyData(_StrictModel):
    transcription_url: str  # s3://...{id}-pratt.json


class VoiceReadyData(_StrictModel):
    """Result payload compatible with the engine voice ingestion DTO.

    ``voice_variables`` are the normalized acoustic features V1..V7 in
    ``[0.0, 1.0]``; ``start_ms``/``end_ms`` are relative to the session epoch.
    """

    window_index: int = Field(..., ge=0)
    subject_id: str
    start_ms: int = Field(..., ge=0)
    end_ms: int = Field(..., gt=0)
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    voice_variables: dict[str, float]

    @model_validator(mode="after")
    def _check(self) -> "VoiceReadyData":
        _validate_unit_interval_vector(self.voice_variables, VOICE_VARIABLE_KEYS, "voice_variables")
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must be greater than start_ms")
        return self


class VisionReadyData(_StrictModel):
    """Result payload compatible with the engine vision ingestion DTO.

    Carries normalized face (R1..R10) and/or body (C1..C7) vectors, never raw
    landmarks/labels. At least one of the two vectors must be present.
    """

    window_index: int = Field(..., ge=0)
    subject_id: str
    start_ms: int = Field(..., ge=0)
    end_ms: int = Field(..., gt=0)
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    face_variables: Optional[dict[str, float]] = None
    body_variables: Optional[dict[str, float]] = None

    @model_validator(mode="after")
    def _check(self) -> "VisionReadyData":
        if self.face_variables is None and self.body_variables is None:
            raise ValueError("at least one of face_variables or body_variables must be provided")
        if self.face_variables is not None:
            _validate_unit_interval_vector(self.face_variables, FACE_VARIABLE_KEYS, "face_variables")
        if self.body_variables is not None:
            _validate_unit_interval_vector(self.body_variables, BODY_VARIABLE_KEYS, "body_variables")
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must be greater than start_ms")
        return self


class EmotionReadyData(_StrictModel):
    """Result emitted by the Emotion Engine live consumer (Phase 5, consumer
    out of the current scope; contract frozen in Phase 0 per the plan)."""

    window_index: int = Field(..., ge=0)
    subject_id: Optional[str] = None  # None = session aggregate
    dominant_emotion: Optional[str] = None
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    qd: Optional[float] = None
    emotions: dict[str, float] = Field(default_factory=dict)
    analysis_version: str


TOPIC_DATA_MODELS: dict[str, type[BaseModel]] = {
    TOPIC_SESSION_STARTED: SessionStartedData,
    TOPIC_SESSION_ENDED: SessionEndedData,
    TOPIC_RECORDING_READY: RecordingReadyData,
    TOPIC_VOICE_TRANSCRIPTION_READY: VoiceTranscriptionReadyData,
    TOPIC_VOICE_READY: VoiceReadyData,
    TOPIC_VISION_READY: VisionReadyData,
    TOPIC_EMOTION_READY: EmotionReadyData,
}


# --- Common envelope ------------------------------------------------------
class Envelope(BaseModel):
    """Common envelope wrapping every event's topic-specific ``data``."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = SCHEMA_VERSION
    event_id: str
    session_id: str
    occurred_at: datetime
    producer: str
    data: dict[str, Any]

    def data_model(self) -> BaseModel:
        """Validate and return the strongly-typed payload for this topic."""
        model = TOPIC_DATA_MODELS.get(self.topic_hint or "")
        if model is None:
            raise ValueError("cannot resolve data model without a known topic; use parse_event(topic, ...)")
        return model.model_validate(self.data)

    # topic_hint is populated by parse_event(); it is not part of the wire format.
    topic_hint: Optional[str] = Field(default=None, exclude=True)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def build_event(
    topic: str,
    *,
    session_id: str,
    producer: str,
    data: BaseModel | dict[str, Any],
    event_id: str,
    occurred_at: Optional[datetime] = None,
) -> dict[str, Any]:
    """Build a wire-ready event dict, validating ``data`` against the topic.

    ``event_id`` is mandatory and caller-supplied so producers can choose a
    deterministic id (e.g. derived from egress_id or session+window+channel)
    to make at-least-once delivery dedupe correctly downstream.
    """
    if topic not in TOPIC_DATA_MODELS:
        raise ValueError(f"unknown topic {topic!r}")
    model_cls = TOPIC_DATA_MODELS[topic]
    payload = data if isinstance(data, model_cls) else model_cls.model_validate(data if isinstance(data, dict) else data.model_dump())
    envelope = Envelope(
        event_id=event_id,
        session_id=session_id,
        occurred_at=occurred_at or _utcnow(),
        producer=producer,
        data=payload.model_dump(mode="json"),
    )
    return envelope.model_dump(mode="json", exclude={"topic_hint"})


def parse_event(topic: str, raw: dict[str, Any]) -> tuple[Envelope, BaseModel]:
    """Parse and validate a raw event for ``topic``; returns (envelope, data)."""
    if topic not in TOPIC_DATA_MODELS:
        raise ValueError(f"unknown topic {topic!r}")
    envelope = Envelope.model_validate(raw)
    envelope.topic_hint = topic
    data = TOPIC_DATA_MODELS[topic].model_validate(envelope.data)
    return envelope, data
