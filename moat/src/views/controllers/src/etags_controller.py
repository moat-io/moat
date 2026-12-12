from models import PolicyEvaluatorStateDbo
from repositories import PolicyEvaluatorSnapshotRepository
from repositories.src.policy_evaluator_snapshot_repository import COMMITTED


class EtagsController:
    @staticmethod
    def get_scopes(session) -> list[PolicyEvaluatorStateDbo]:
        """The platform/action pairs the policy evaluator has stored snapshots for."""
        return list(
            session.query(PolicyEvaluatorStateDbo).order_by(
                PolicyEvaluatorStateDbo.platform, PolicyEvaluatorStateDbo.action
            )
        )

    @staticmethod
    def get_snapshots(session, state: PolicyEvaluatorStateDbo) -> list[dict]:
        """Retained snapshots, newest first; expired ones can no longer be compared."""
        return [
            {
                "snapshot": snapshot,
                "active": snapshot.id == state.active_snapshot_id,
                "latest": snapshot.id == state.latest_snapshot_id,
            }
            for snapshot in PolicyEvaluatorSnapshotRepository.list_snapshots(
                session, state.platform, state.action
            )
            if snapshot.status == COMMITTED
        ]

    @staticmethod
    def compare(
        session, from_id: int, to_id: int, change: str, page_number: int, page_size: int
    ) -> dict:
        """Counts of the net change between two snapshots and one page of the added or removed grants."""
        diff = PolicyEvaluatorSnapshotRepository.diff(session, from_id, to_id)
        grant_ids = diff.added if change == "added" else diff.removed
        start: int = page_number * page_size
        return {
            "added": len(diff.added),
            "removed": len(diff.removed),
            "unchanged": diff.unchanged_count,
            "record_count": len(grant_ids),
            "grants": PolicyEvaluatorSnapshotRepository.get_grants(
                session, grant_ids[start : start + page_size]
            ),
        }
