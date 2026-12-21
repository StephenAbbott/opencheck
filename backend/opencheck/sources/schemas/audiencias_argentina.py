"""Pydantic schema for the Registro Único de Audiencias (Argentina) bundle.

Assembled by ``AudienciasArgentinaAdapter`` from the SQLite index built by
``scripts/build_audiencias_argentina_index.py``. Only the fields the mapper,
hit builder and card read are declared. No person's name is in it.
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class AudienciasBody(_Base):
    body: str
    meetings: int


class AudienciasMeeting(_Base):
    day: str | None = None
    body: str = ""
    post: str = ""
    subject: str = ""


class AudienciasArgentinaBundle(_Base):
    """Top-level shape returned by AudienciasArgentinaAdapter.fetch."""

    cuit: str
    name: str
    meetings: int = Field(ge=1)
    first_day: str | None = None
    last_day: str | None = None
    body_count: int = 0
    top_bodies: list[AudienciasBody] = Field(default_factory=list)
    recent: list[AudienciasMeeting] = Field(default_factory=list)
    names: list[str] = Field(default_factory=list)
    cut: str | None = None
    link: str
