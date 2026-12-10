from models import OpaBundleDbo
from sqlalchemy import func, select

from .repository_base import RepositoryBase


class BundleRepository(RepositoryBase):

    @staticmethod
    def get_bundle_by_id(session, bundle_id: int) -> OpaBundleDbo | None:
        return session.query(OpaBundleDbo).filter(OpaBundleDbo.opa_bundle_id == bundle_id).first()

    @staticmethod
    def get_latest_bundle_id(session, platform: str | None = None) -> int | None:
        query = select(func.max(OpaBundleDbo.opa_bundle_id))
        if platform:
            query = query.where(OpaBundleDbo.platform == platform)
        return session.scalar(query)

    @staticmethod
    def get_bundles_after_id(
        session, after_bundle_id: int, platform: str | None = None
    ) -> list[OpaBundleDbo]:
        query = select(OpaBundleDbo).where(OpaBundleDbo.opa_bundle_id > after_bundle_id)
        if platform:
            query = query.where(OpaBundleDbo.platform == platform)
        return list(session.scalars(query.order_by(OpaBundleDbo.opa_bundle_id)).all())
