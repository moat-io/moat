from database import BaseModel
from sqlalchemy import Column, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped

from . import MetadataDboMixin


class PolicyEvaluatorResultDbo(MetadataDboMixin, BaseModel):
    """A current grant; revoked grants are deleted and kept only in policy_evaluator_grants."""

    __tablename__ = "policy_evaluator_results"

    # the grant's id in policy_evaluator_grants, so snapshots and role mappings share one id
    id: Mapped[int] = Column(
        Integer,
        ForeignKey("policy_evaluator_grants.id"),
        primary_key=True,
        autoincrement=False,
    )
    principal_fq_name: Mapped[str] = Column(String(512))
    resource_fq_name: Mapped[str] = Column(String(512))
    platform: Mapped[str] = Column(String(100))
    action: Mapped[str] = Column(String(100))
    # the bundle that granted it
    bundle_e_tag: Mapped[str] = Column(String(255))
    bundle_policy_hash: Mapped[str] = Column(String(255))
