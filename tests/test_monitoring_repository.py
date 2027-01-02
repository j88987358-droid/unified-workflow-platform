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



@pytest.mark.parametrize(
    ("source", "namespace_field", "namespace_a", "namespace_b"),
    [
        ("stack_exchange", "source_group", "stackoverflow", "superuser"),
        ("discourse", "source_group", "forum-a.example", "forum-b.example"),
        ("lemmy", "source_instance", "lemmy-a.example", "lemmy-b.example"),
        ("mastodon", "source_group", "social-a.example", "social-b.example"),
    ],
)
def test_same_source_id_in_different_namespaces_is_not_a_duplicate(
    source, namespace_field, namespace_a, namespace_b
):
    repository = MonitoringRepository(InMemoryStorage())
    first = repository.save_item({
        "source": source, "source_id": "123", namespace_field: namespace_a,
        "title": "First instance",
    })
    second = repository.save_item({
        "source": source, "source_id": "123", namespace_field: namespace_b,
        "title": "Second instance",
    })
    repeat = repository.save_item({
        "source": source, "source_id": "123", namespace_field: namespace_a,
        "title": "Updated first instance",
    })

    assert first["inserted"] is True
    assert second["inserted"] is True
    assert repeat["inserted"] is False
    assert first["record_key"] != second["record_key"]


def test_global_source_ids_keep_legacy_record_key_shape():
    repository = MonitoringRepository(InMemoryStorage())
    result = repository.save_item({
        "source": "hackernews", "source_id": "123",
        "title": "Global ID",
    })
    assert result["record_key"] == "hackernews:123"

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


@pytest.mark.parametrize("upsert_method", ["monitor_upsert", "monitor_analysis_upsert"])
def test_same_lemmy_instance_and_id_in_different_communities_are_distinct(upsert_method):
    storage = InMemoryStorage()
    upsert = getattr(storage, upsert_method)
    common = {"source": "lemmy", "source_instance": "lemmy.example", "source_id": "123"}

    first = upsert({**common, "source_group": "community-a"})
    second = upsert({**common, "source_group": "community-b"})
    repeat = upsert({**common, "source_group": "community-a", "title": "Updated"})

    assert first["inserted"] is True
    assert second["inserted"] is True
    assert repeat["inserted"] is False
    assert first["record_key"] == "lemmy:lemmy.example:community-a:123"
    assert second["record_key"] == "lemmy:lemmy.example:community-b:123"


@pytest.mark.parametrize("upsert_method", ["monitor_upsert", "monitor_analysis_upsert"])
def test_same_lemmy_community_id_in_different_instances_are_distinct(upsert_method):
    storage = InMemoryStorage()
    upsert = getattr(storage, upsert_method)
    common = {"source": "lemmy", "source_group": "community-a", "source_id": "123"}

    first = upsert({**common, "source_instance": "lemmy-a.example"})
    second = upsert({**common, "source_instance": "lemmy-b.example"})
    repeat = upsert({**common, "source_instance": "lemmy-a.example"})

    assert first["inserted"] is True
    assert second["inserted"] is True
    assert repeat["inserted"] is False
    assert first["record_key"] != second["record_key"]
