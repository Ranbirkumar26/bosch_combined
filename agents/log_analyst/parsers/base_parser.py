"""Base class for all dataset parsers.

A parser turns ONE raw line into ONE record (a dict following common.schema).
It never raises and never drops a line: unparseable lines come back with
parse_status="failed", the reason in parse_error, and the raw text intact.

Subclasses only implement `enrich()` to add dataset-specific fields.
"""
from __future__ import annotations

import re
from typing import Dict, Optional

from common.schema import new_record
from config.dataset_configs import DatasetConfig
from processing import cleaner, normalizer


# Turns one raw log line into a structured record using the dataset's regular expression. Subclasses add the dataset's own fields.
class BaseParser:
    # Compile the line pattern and remember the file name, so the file's own tag (normal or abnormal) can be read from it.
    def __init__(self, config: DatasetConfig, source_file: Optional[str] = None):
        self.config = config
        self.source_file = source_file
        self._regex = re.compile(config.line_regex)
        self._file_name = (source_file or "").replace("\\", "/").rsplit("/", 1)[-1]
        self._file_label = self._label_from_filename()

    # Look up the file's tag from its name, for datasets where a whole file is normal or abnormal.
    def _label_from_filename(self) -> Optional[str]:
        for pattern, label in self.config.label_by_filename:
            if re.search(pattern, self._file_name):
                return label
        return None

    # ------------------------------------------------------------------
    def parse_line(self, raw: str, line_no: int) -> Dict:
        record = new_record(self.config.name, line_no, raw, self.source_file)
        cleaned = cleaner.clean_line(raw)
        if not cleaned:
            record["parse_error"] = "empty_line"
            return record
        match = self._regex.match(cleaned)
        if match is None:
            record["parse_error"] = "no_regex_match"
            return record
        try:
            self._fill(record, match.groupdict())
        except Exception as exc:  # defensive: a bad line must never crash the run
            record["parse_status"] = "failed"
            record["parse_error"] = f"exception: {exc!r}"
        return record

    # Fill the fields every dataset shares: severity (raw and normalised), component, process id and message.
    def _fill(self, record: Dict, g: Dict) -> None:
        cfg = self.config
        record["severity_raw"] = g.get("level")
        record["severity"] = normalizer.normalize_severity(g.get("level"), cfg.severity_map)
        record["component"] = g.get("component")
        record["process_id"] = g.get("pid")
        record["message"] = g.get("content") or ""

        epoch, quality, error = normalizer.build_timestamp(cfg.timestamp, g)
        record["timestamp_epoch"] = epoch
        record["ts_quality"] = quality
        if error:
            record["parse_status"] = "partial"  # line understood, timestamp not
            record["parse_error"] = error
        else:
            record["parse_status"] = "success"

        if self._file_label:
            record["label"] = self._file_label
            record["label_scope"] = "file"
            record["label_detail"] = self._file_name

        self.enrich(record, g)

    def enrich(self, record: Dict, g: Dict) -> None:  # pragma: no cover - overridden
        """Add dataset-specific parsed fields (source, session_id, fields, label)."""
