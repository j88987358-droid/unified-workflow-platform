import pytest

from platform_core.monitoring.monitoring_repository import MonitoringRepository
from platform_core.storage.memory_storage import InMemoryStorage


def test_monitoring_items_are_upserted_by_source_and_source_id():
    repository = MonitoringRepository(InMemoryStorage())
    original = {
        "source": "Reddit",
        "source_id": "abc123",
        "title": "First title",
        "content": "Original raw content",
        "url": "https://reddit.com/example",
    }
    first = repository.save_item(original)
    updated = repository.save_item({**original, "title": "Updated title"})

    assert first["inserted"] is True
    assert updated["inserted"] is False
    assert updated["record_key"] == "reddit:abc123"


def test_analysis_is_persisted_separately():
    storage = InMemoryStorage()
    repository = MonitoringRepository(storage)
    result = repository.save_analysis({
        "source": "hackernews",
        "source_id": "987",
        "pain_point": "Manual repetitive work",
        "score": 82,
    })
    assert result["inserted"] is True


@pytest.mark.parametrize("record", [None, [], "bad"])
def test_invalid_monitor_record_is_rejected(record):
    repository = MonitoringRepository(InMemoryStorage())
    with pytest.raises(TypeError):
        repository.save_item(record)


def test_source_and_id_are_required():
    repository = MonitoringRepository(InMemoryStorage())
    with pytest.raises(ValueError, match="source_id"):
        repository.save_item({"source": "reddit"})
