"""Operational metadata for the seven topics.

Separates two classes of topic so retention and offset-reset semantics can be
tuned per criticality instead of one uniform policy:

- CONTROL topics drive the post-session pipeline (barrier, recording,
  transcription). They must NOT be silently dropped on a late-starting
  consumer, so they want durable retention and ``earliest`` offset reset.
- RESULT topics are high-frequency, reconstructible live feedback. They can
  use shorter retention and ``latest`` offset reset.
"""

from __future__ import annotations

from .contracts import (
    TOPIC_EMOTION_READY,
    TOPIC_RECORDING_READY,
    TOPIC_SESSION_ENDED,
    TOPIC_SESSION_STARTED,
    TOPIC_VISION_READY,
    TOPIC_VOICE_READY,
    TOPIC_VOICE_TRANSCRIPTION_READY,
)

CLASS_CONTROL = "control"
CLASS_RESULT = "result"

TOPIC_CLASS: dict[str, str] = {
    TOPIC_SESSION_STARTED: CLASS_CONTROL,
    TOPIC_SESSION_ENDED: CLASS_CONTROL,
    TOPIC_RECORDING_READY: CLASS_CONTROL,
    TOPIC_VOICE_TRANSCRIPTION_READY: CLASS_CONTROL,
    TOPIC_VOICE_READY: CLASS_RESULT,
    TOPIC_VISION_READY: CLASS_RESULT,
    TOPIC_EMOTION_READY: CLASS_RESULT,
}

# Recommended offset reset per class for a NEW consumer group with no commit.
OFFSET_RESET: dict[str, str] = {
    CLASS_CONTROL: "earliest",
    CLASS_RESULT: "latest",
}

# Recommended retention (ms). Control retained long enough for slow
# post-session consumers (Maverick/LLaMA); results short-lived.
RETENTION_MS: dict[str, int] = {
    CLASS_CONTROL: 7 * 24 * 60 * 60 * 1000,  # 7 days
    CLASS_RESULT: 24 * 60 * 60 * 1000,  # 24 hours
}


def partition_key(session_id: str) -> bytes:
    """Partition key for every topic: the session id, so a session's events
    stay on one partition and remain ordered."""
    return session_id.encode("utf-8")


def offset_reset_for(topic: str) -> str:
    return OFFSET_RESET[TOPIC_CLASS.get(topic, "result")]


def retention_ms_for(topic: str) -> int:
    return RETENTION_MS[TOPIC_CLASS.get(topic, "result")]
