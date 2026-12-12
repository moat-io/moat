from database import BaseModel
from sqlalchemy import Boolean, Column, Index, Integer, LargeBinary, String
from sqlalchemy.dialects import mysql
from sqlalchemy.orm import Mapped
from sqlalchemy.sql import expression

from . import MetadataDboMixin


class PolicyEvaluatorSnapshotDbo(MetadataDboMixin, BaseModel):
    """The grant ids current after one evaluation, as a serialized Roaring bitmap; never modified."""

    __tablename__ = "policy_evaluator_snapshots"
    __table_args__ = (
        Index("ix_policy_evaluator_snapshots_scope", "platform", "action", "id"),
    )

    id: Mapped[int] = Column(Integer, primary_key=True, autoincrement=True)
    platform: Mapped[str] = Column(String(100), nullable=False)
    action: Mapped[str] = Column(String(100), nullable=False)
    # copied from opa_bundles rather than referenced, as old bundles are pruned
    bundle_e_tag: Mapped[str] = Column(String(255))
    bundle_policy_hash: Mapped[str] = Column(String(255))
    # MySQL's plain BLOB holds only 64 KB
    membership: Mapped[bytes] = Column(
        LargeBinary().with_variant(mysql.LONGBLOB(), "mysql")
    )
    cardinality: Mapped[int] = Column(Integer, nullable=False)
    checksum: Mapped[str] = Column(String(64), nullable=False)
    format_version: Mapped[int] = Column(Integer, nullable=False)
    status: Mapped[str] = Column(String(20), nullable=False)  # committed, expired


class PolicyEvaluatorStateDbo(BaseModel):
    """Which snapshot is applied to policy_evaluator_results; its row also serializes writers."""

    __tablename__ = "policy_evaluator_state"

    platform: Mapped[str] = Column(String(100), primary_key=True)
    action: Mapped[str] = Column(String(100), primary_key=True)
    active_snapshot_id: Mapped[int] = Column(Integer)
    latest_snapshot_id: Mapped[int] = Column(Integer)
    # set by a rollback: new evaluations are stored but not applied until promoted
    pinned: Mapped[bool] = Column(
        Boolean, nullable=False, default=False, server_default=expression.false()
    )
