from sqlalchemy import Column, Integer, String
from sqlalchemy.orm import Mapped

from database import BaseModel


class RoleDbo(BaseModel):
    __tablename__ = "roles"

    # no foreign key: its per-row check made large mappings ~10x slower; RoleRepository.reconcile
    # deletes the rows of revoked grants
    policy_evaluator_result_id: Mapped[int] = Column(Integer, primary_key=True)
    role_id: Mapped[str] = Column(String(256), nullable=False, index=True)
