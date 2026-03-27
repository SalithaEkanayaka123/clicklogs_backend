"""
queries.py  –  Firebase Firestore analytical queries for clicklogs data

Run:
    export GOOGLE_APPLICATION_CREDENTIALS="/path/to/serviceAccountKey.json"
    export FIREBASE_PROJECT_ID="your-project-id"
    python queries.py
"""

import os
from collections import defaultdict
import firebase_admin
from firebase_admin import credentials, firestore

# ── Init (skip if already initialised in the same process) ───────────────────
if not firebase_admin._apps:
    cred = credentials.ApplicationDefault()
    firebase_admin.initialize_app(cred, {
        "projectId": os.environ.get("FIREBASE_PROJECT_ID", "your-project-id")
    })

db  = firestore.client()
ref = db.collection("tap_logs")


# ─────────────────────────────────────────────────────────────────────────────
# Q4a  Mean tap duration — Android vs PC
# ─────────────────────────────────────────────────────────────────────────────
def query_4a_mean_duration_by_platform():
    """
    Pipeline logic:
      1. Fetch only documents where duration is not None (exclude bad taps).
      2. Group by devicePlatform, accumulate sum and count.
      3. Compute mean = sum / count.

    Why not use Firestore aggregation (count/sum)?
      Firestore's native sum() aggregation (added 2023) could be used, but
      it requires two separate queries (one per platform).  Fetching the
      relevant fields in one query and aggregating in Python is simpler,
      avoids two round-trips, and works on the free Spark plan.
    """
    print("\n── Q4a: Mean tap duration by platform (Android vs PC) ──────────")

    docs = ref.where("duration", "!=", None).stream()

    groups = defaultdict(lambda: {"sum": 0, "count": 0})
    for doc in docs:
        d = doc.to_dict()
        platform = d.get("devicePlatform", "unknown")
        groups[platform]["sum"]   += d["duration"]
        groups[platform]["count"] += 1

    if not groups:
        print("  No data found.")
        return

    for platform, agg in sorted(groups.items()):
        mean = agg["sum"] / agg["count"]
        print(f"  {platform.upper():10s}  →  mean duration = {mean:.1f} ms  "
              f"(n = {agg['count']} taps)")

    platforms = list(groups.keys())
    if len(platforms) == 2:
        means = {p: groups[p]["sum"] / groups[p]["count"] for p in platforms}
        diff  = abs(means[platforms[0]] - means[platforms[1]])
        faster = min(means, key=means.get)
        print(f"\n  Interpretation: {faster.upper()} users tap faster on average "
              f"by {diff:.1f} ms per tap.")


# ─────────────────────────────────────────────────────────────────────────────
# Q4b  Mean tap duration — feedbackshown vs nofeedback
# ─────────────────────────────────────────────────────────────────────────────
def query_4b_mean_duration_by_interface():
    """
    Pipeline logic:
      1. Filter out taps with null duration.
      2. Group by interfaceType ("feedbackshown" | "nofeedback").
      3. Compute mean per group.

    Edge case: A tap whose interfaceType is "unknown" is excluded from
    comparison but reported separately so data quality issues are visible.
    """
    print("\n── Q4b: Mean tap duration by interface type ─────────────────────")

    docs = ref.where("duration", "!=", None).stream()

    groups = defaultdict(lambda: {"sum": 0, "count": 0})
    for doc in docs:
        d = doc.to_dict()
        itype = d.get("interfaceType", "unknown")
        groups[itype]["sum"]   += d["duration"]
        groups[itype]["count"] += 1

    if not groups:
        print("  No data found.")
        return

    for itype, agg in sorted(groups.items()):
        mean = agg["sum"] / agg["count"]
        print(f"  {itype:20s}  →  mean duration = {mean:.1f} ms  "
              f"(n = {agg['count']} taps)")

    feedback    = groups.get("feedbackshown",  {"sum": 0, "count": 0})
    no_feedback = groups.get("nofeedback",     {"sum": 0, "count": 0})

    if feedback["count"] > 0 and no_feedback["count"] > 0:
        mean_f  = feedback["sum"]    / feedback["count"]
        mean_nf = no_feedback["sum"] / no_feedback["count"]
        diff    = mean_f - mean_nf
        direction = "longer" if diff > 0 else "shorter"
        print(f"\n  Interpretation: Taps WITH feedback are {abs(diff):.1f} ms "
              f"{direction} on average than without feedback.")


# ─────────────────────────────────────────────────────────────────────────────
# Q4c  Session completion — both variations vs dropped off after first
# ─────────────────────────────────────────────────────────────────────────────
def query_4c_session_completion():
    """
    Pipeline logic:
      1. Fetch sessionId and interfaceSequence for every tap.
      2. Per session, collect the set of interfaceSequence values seen.
      3. A session is "complete" if it has taps with both sequence 1 AND 2.
      4. A session "dropped off" if it only has sequence 1.

    Edge cases handled:
      • Sessions with only sequence 2 (shouldn't happen but logged).
      • Sessions with sequence values outside {1, 2} (data quality flag).

    Why not store a sessions collection?
      The original system stores no explicit session document, so we derive
      completion from the tap records themselves.  If future work needs
      faster completion queries, adding a sessions/{sessionId} document
      updated via a Cloud Function would be the right approach.
    """
    print("\n── Q4c: Session completion — both variations vs dropped off ──────")

    docs = ref.select(["sessionId", "interfaceSequence"]).stream()

    sessions = defaultdict(set)
    for doc in docs:
        d = doc.to_dict()
        sid = d.get("sessionId")
        seq = d.get("interfaceSequence")
        if sid and seq is not None:
            sessions[sid].add(seq)

    completed  = 0
    dropped    = 0
    anomalies  = 0

    for sid, seqs in sessions.items():
        if 1 in seqs and 2 in seqs:
            completed += 1
        elif 1 in seqs and 2 not in seqs:
            dropped   += 1
        else:
            anomalies += 1

    total = completed + dropped + anomalies
    if total == 0:
        print("  No session data found.")
        return

    comp_pct = (completed / total) * 100
    drop_pct = (dropped   / total) * 100

    print(f"  Total sessions    : {total}")
    print(f"  Completed both    : {completed}  ({comp_pct:.1f}%)")
    print(f"  Dropped after #1  : {dropped}   ({drop_pct:.1f}%)")
    if anomalies:
        print(f"  Anomalous sessions: {anomalies}  (missing seq 1 — data quality issue)")

    print(f"\n  Interpretation: {comp_pct:.1f}% of users completed the full "
          f"experiment (both interface variations).  "
          f"{drop_pct:.1f}% dropped off after the first block.")


# ── Run all queries ───────────────────────────────────────────────────────────
if __name__ == "__main__":
    query_4a_mean_duration_by_platform()
    query_4b_mean_duration_by_interface()
    query_4c_session_completion()