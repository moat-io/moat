import hashlib

from database import BaseModel
from sqlalchemy import Column, Integer, String
from sqlalchemy.orm import Mapped

from . import MetadataDboMixin


def grant_key(platform: str, action: str, principal_fq_name: str, resource_fq_name: str) -> str:
    """Unique key of a grant; the migration computes the same value in SQL, keep them in sync."""
    joined: str = "\x1f".join((platform, action, principal_fq_name, resource_fq_name))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


class PolicyEvaluatorGrantDbo(MetadataDboMixin, BaseModel):
    """Every grant any retained snapshot may reference; rows are never updated."""

    __tablename__ = "policy_evaluator_grants"

    id: Mapped[int] = Column(Integer, primary_key=True, autoincrement=True)
    # a unique index on the four name columns exceeds MySQL's utf8mb4 key length limit
    grant_key: Mapped[str] = Column(String(64), nullable=False, unique=True)
    platform: Mapped[str] = Column(String(100))
    action: Mapped[str] = Column(String(100))
    principal_fq_name: Mapped[str] = Column(String(512))
    resource_fq_name: Mapped[str] = Column(String(512))
    # the bundle that first produced the grant
    bundle_e_tag: Mapped[str] = Column(String(255))
    bundle_policy_hash: Mapped[str] = Column(String(255))
