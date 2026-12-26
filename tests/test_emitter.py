"""Tests for plato-forge-emitter — artifact emission, versioning and quality gates."""
import json

import pytest

from plato_forge_emitter import Artifact, ForgeEmitter


@pytest.fixture
def emitter(tmp_path):
    return ForgeEmitter(output_dir=str(tmp_path))


def test_emit_returns_artifact(emitter, tmp_path):
    art = emitter.emit(name="model", content="payload", quality_score=0.9)
    assert isinstance(art, Artifact)
    assert art.name == "model"
    assert art.version == "1"
    assert art.content == "payload"
    assert art.quality_score == 0.9
    assert art.metadata == {}
    assert art.created_at > 0
    assert (tmp_path / "model_v1.json").exists()


def test_emit_writes_json_payload(emitter, tmp_path):
    emitter.emit("m", "c", 0.8, metadata={"tag": "x"})
    data = json.loads((tmp_path / "m_v1.json").read_text())
    assert data["name"] == "m"
    assert data["metadata"] == {"tag": "x"}
    assert data["quality_score"] == 0.8


def test_quality_gate_rejects_below_threshold(emitter, tmp_path):
    assert emitter.quality_gate(0.49) is False
    assert emitter.emit("bad", "c", 0.4) is None
    assert list(tmp_path.iterdir()) == []


def test_quality_gate_accepts_at_threshold(emitter):
    assert emitter.quality_gate(0.5) is True


def test_quality_gate_per_call_override(emitter):
    assert emitter.quality_gate(0.1, min_quality=0.05) is True


def test_auto_version_increments(emitter, tmp_path):
    first = emitter.emit("m", "c", 0.9)
    second = emitter.emit("m", "c2", 0.9)
    assert first.version == "1"
    assert second.version == "2"
    assert (tmp_path / "m_v2.json").exists()


def test_auto_version_disabled(tmp_path):
    fixed = ForgeEmitter(output_dir=str(tmp_path), auto_version=False)
    assert fixed.emit("m", "c", 0.9).version == "1"
    assert fixed.emit("m", "c", 0.9).version == "1"


def test_emit_batch_skips_low_quality(emitter):
    arts = emitter.emit_batch([
        {"name": "a", "content": "x", "quality_score": 0.9},
        {"name": "b", "content": "y", "quality_score": 0.1},
        {"name": "c", "content": "z", "quality_score": 0.7},
    ])
    assert [a.name for a in arts] == ["a", "c"]
    assert [a.version for a in arts] == ["1", "1"]


def test_latest_version_none_when_empty(emitter):
    assert emitter.latest_version("missing") is None


def test_latest_version_picks_highest(emitter):
    emitter.emit("m", "c", 0.9)
    emitter.emit("m", "c", 0.9)
    emitter.emit("m", "c", 0.9)
    assert emitter.latest_version("m") == "3"


def test_list_artifacts_roundtrip(emitter):
    emitter.emit("m", "c", 0.9)
    emitter.emit("n", "c", 0.5)
    arts = emitter.list_artifacts()
    assert {a.name for a in arts} == {"m", "n"}
    assert all(isinstance(a, Artifact) for a in arts)


def test_list_artifacts_skips_corrupt_files(emitter, tmp_path):
    emitter.emit("m", "c", 0.9)
    (tmp_path / "broken.json").write_text("{not json")
    (tmp_path / "wrong.json").write_text(json.dumps({"nope": 1}))
    assert [a.name for a in emitter.list_artifacts()] == ["m"]


def test_list_artifacts_ignores_non_json(emitter, tmp_path):
    emitter.emit("m", "c", 0.9)
    (tmp_path / "notes.txt").write_text("hello")
    assert len(emitter.list_artifacts()) == 1


def test_stats(emitter):
    emitter.emit("m", "c", 0.9)
    emitter.emit("m", "c", 0.5)
    emitter.emit("n", "c", 0.7)
    stats = emitter.stats()
    assert stats["total_emitted"] == 3
    assert stats["by_name"] == {"m": 2, "n": 1}
    assert stats["avg_quality"] == pytest.approx((0.9 + 0.5 + 0.7) / 3)


def test_stats_empty(emitter):
    assert emitter.stats() == {"total_emitted": 0, "by_name": {}, "avg_quality": 0.0}


def test_format_commit_message(emitter):
    art = emitter.emit("m", "c", 0.856)
    assert emitter.format_commit_message(art) == "[I2I:FORGE] m v1 — quality 0.86"


def test_constructor_creates_output_dir(tmp_path):
    target = tmp_path / "nested" / "artifacts"
    ForgeEmitter(output_dir=str(target))
    assert target.is_dir()


def test_next_version_survives_non_numeric_version(emitter, tmp_path):
    # A stray non-numeric artifact file must not crash the emitter.
    (tmp_path / "m_vabc.json").write_text(json.dumps({"name": "m"}))
    art = emitter.emit("m", "c", 0.9)
    assert art is not None
    assert art.version != "abc"
