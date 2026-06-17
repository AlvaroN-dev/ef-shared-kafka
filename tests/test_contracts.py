import uuid

import pytest

from ef_shared_kafka import (
    BODY_VARIABLE_KEYS,
    FACE_VARIABLE_KEYS,
    TOPIC_VISION_READY,
    TOPIC_VOICE_READY,
    VOICE_VARIABLE_KEYS,
    build_event,
    parse_event,
)
from ef_shared_kafka.contracts import (
    TOPIC_SESSION_STARTED,
)


def _voice_vars(value: float = 0.5) -> dict[str, float]:
    return {k: value for k in VOICE_VARIABLE_KEYS}


def _face_vars(value: float = 0.5) -> dict[str, float]:
    return {k: value for k in FACE_VARIABLE_KEYS}


def _body_vars(value: float = 0.5) -> dict[str, float]:
    return {k: value for k in BODY_VARIABLE_KEYS}


def test_expected_key_sets_match_engine_literals():
    # Guard: these MUST mirror ef-reporting-service EXPECTED_*_KEYS. If the
    # engine changes them, this test pins the contract that must follow.
    assert VOICE_VARIABLE_KEYS == frozenset({"V1", "V2", "V3", "V4", "V5", "V6", "V7"})
    assert FACE_VARIABLE_KEYS == frozenset({f"R{i}" for i in range(1, 11)})
    assert BODY_VARIABLE_KEYS == frozenset({f"C{i}" for i in range(1, 8)})


def test_voice_ready_round_trip():
    sid = str(uuid.uuid4())
    event = build_event(
        TOPIC_VOICE_READY,
        session_id=sid,
        producer="voice-service",
        event_id="evt-1",
        data={"window_index": 0, "subject_id": str(uuid.uuid4()), "start_ms": 0, "end_ms": 2000, "voice_variables": _voice_vars()},
    )
    envelope, data = parse_event(TOPIC_VOICE_READY, event)
    assert envelope.session_id == sid
    assert envelope.event_id == "evt-1"
    assert set(data.voice_variables) == set(VOICE_VARIABLE_KEYS)


def test_voice_ready_rejects_wrong_keys():
    with pytest.raises(ValueError):
        build_event(
            TOPIC_VOICE_READY,
            session_id="s",
            producer="voice-service",
            event_id="e",
            data={"window_index": 0, "subject_id": "x", "start_ms": 0, "end_ms": 1, "voice_variables": {"V1": 0.5}},
        )


def test_voice_ready_rejects_out_of_range():
    with pytest.raises(ValueError):
        build_event(
            TOPIC_VOICE_READY,
            session_id="s",
            producer="voice-service",
            event_id="e",
            data={"window_index": 0, "subject_id": "x", "start_ms": 0, "end_ms": 1, "voice_variables": _voice_vars(1.5)},
        )


def test_vision_ready_requires_at_least_one_vector():
    with pytest.raises(ValueError):
        build_event(
            TOPIC_VISION_READY,
            session_id="s",
            producer="vision-service",
            event_id="e",
            data={"window_index": 0, "subject_id": "x", "start_ms": 0, "end_ms": 1},
        )


def test_vision_ready_body_only_is_valid():
    event = build_event(
        TOPIC_VISION_READY,
        session_id="s",
        producer="vision-service",
        event_id="e",
        data={"window_index": 1, "subject_id": "x", "start_ms": 0, "end_ms": 333, "body_variables": _body_vars()},
    )
    _, data = parse_event(TOPIC_VISION_READY, event)
    assert data.face_variables is None
    assert set(data.body_variables) == set(BODY_VARIABLE_KEYS)


def test_session_started_requires_participants():
    with pytest.raises(ValueError):
        build_event(
            TOPIC_SESSION_STARTED,
            session_id="s",
            producer="control-plane",
            event_id="e",
            data={"room_name": "sess-s", "livekit_url": "ws://x", "language": "es", "session_epoch_ms": 0, "participants": []},
        )


def test_unknown_topic_rejected():
    with pytest.raises(ValueError):
        build_event("nope.topic", session_id="s", producer="p", event_id="e", data={})
