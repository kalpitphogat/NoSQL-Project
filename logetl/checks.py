"""Conservation gates: sanity relations between the results of one run (or one batch).

They only read the rows the engines produced; nothing is recomputed from the raw data.
"""
from . import spec


def conservation(results, valid, label="run"):
    q1, q2, q3 = results["q1"], results["q2"], results["q3"]
    problems = []
    q1_total = sum(int(r[2]) for r in q1)
    q1_errors = sum(int(r[2]) for r in q1 if spec.ERROR_MIN <= int(r[1]) <= spec.ERROR_MAX)
    q3_total = sum(int(r[3]) for r in q3)
    q3_errors = sum(int(r[2]) for r in q3)
    if q1_total != valid:
        problems.append(f"sum of Q1 request_count {q1_total} != valid records {valid}")
    if q3_total != valid:
        problems.append(f"sum of Q3 total_request_count {q3_total} != valid records {valid}")
    if q3_errors != q1_errors:
        problems.append(f"Q3 error requests {q3_errors} != Q1 requests with status 400-599 {q1_errors}")
    if any(int(r[2]) > int(r[3]) or int(r[5]) > int(r[2]) for r in q3):
        problems.append("Q3 has an hour with more error requests than requests, or more error "
                        "hosts than error requests")
    if len(q2) > spec.TOP_N:
        problems.append(f"Q2 has {len(q2)} rows, more than {spec.TOP_N}")
    keys = [(-int(r[1]), r[0].encode("utf-8")) for r in q2]
    if keys != sorted(keys):
        problems.append("Q2 rows are not ordered by request_count desc, resource_path asc")
    if sum(int(r[1]) for r in q2) > valid:
        problems.append("Q2 counts exceed the number of valid records")
    if problems:
        raise RuntimeError(f"conservation check failed ({label}): " + "; ".join(problems))
