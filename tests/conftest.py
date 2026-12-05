"""Shared fixtures (pattern จาก financial-etl-pipeline/tests). ตัวช่วยอื่นอยู่ใน tests/helpers.py"""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture
def workdir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """ทำงานใน tmp_path: ไฟล์ .db/log ที่โค้ดสร้างจะไม่หลุดมาที่ repo."""
    monkeypatch.chdir(tmp_path)
    return tmp_path
