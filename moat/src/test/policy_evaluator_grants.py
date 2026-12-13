from models import PolicyEvaluatorGrantDbo, PolicyEvaluatorResultDbo, grant_key


def add_current_grants(session, rows: list[dict]) -> list[PolicyEvaluatorResultDbo]:
    """Store each row (PolicyEvaluatorResultDbo fields) as a grant plus a current result sharing its id."""
    results: list[PolicyEvaluatorResultDbo] = []
    for row in rows:
        names = {key: row[key] for key in ("platform", "action", "principal_fq_name", "resource_fq_name")}
        grant = PolicyEvaluatorGrantDbo(grant_key=grant_key(**names), **names)
        session.add(grant)
        session.flush()
        results.append(PolicyEvaluatorResultDbo(id=grant.id, **row))
    session.add_all(results)
    session.flush()
    return results


def remove_grants(session, grant_ids: list[int]) -> None:
    session.query(PolicyEvaluatorResultDbo).filter(
        PolicyEvaluatorResultDbo.id.in_(grant_ids)
    ).delete(synchronize_session=False)
    session.query(PolicyEvaluatorGrantDbo).filter(
        PolicyEvaluatorGrantDbo.id.in_(grant_ids)
    ).delete(synchronize_session=False)
