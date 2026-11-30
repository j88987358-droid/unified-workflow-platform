from datetime import datetime, timezone


class MonitoringRepository:
    """Persists source items and analysis records through a shared storage adapter."""

    def __init__(self, storage):
        if storage is None or not callable(getattr(storage, "monitor_upsert", None)):
            raise TypeError("Storage must implement monitor_upsert(record)")
        if not callable(getattr(storage, "monitor_analysis_upsert", None)):
            raise TypeError("Storage must implement monitor_analysis_upsert(record)")
        self.storage = storage

    @staticmethod
    def _required_text(record, field):
        value = record.get(field)
        if value is None or not str(value).strip():
            raise ValueError(f"{field} is required")
        return str(value).strip()

    def save_item(self, record):
        if not isinstance(record, dict):
            raise TypeError("record must be a dictionary")
        source = self._required_text(record, "source").lower()
        source_id = self._required_text(record, "source_id")
        now = datetime.now(timezone.utc).isoformat()
        normalized = dict(record)
        normalized["source"] = source
        normalized["source_id"] = source_id
        normalized.setdefault("collected_at", now)
        normalized.setdefault("processing_status", "NEW")
        return self.storage.monitor_upsert(normalized)

    def save_analysis(self, record):
        if not isinstance(record, dict):
            raise TypeError("record must be a dictionary")
        source = self._required_text(record, "source").lower()
        source_id = self._required_text(record, "source_id")
        normalized = dict(record)
        normalized["source"] = source
        normalized["source_id"] = source_id
        normalized.setdefault("analyzed_at", datetime.now(timezone.utc).isoformat())
        return self.storage.monitor_analysis_upsert(normalized)
