"""
app.py  –  Flask backend for clicklogs tap experiment
Receives POST data from index.html and writes to Firebase Firestore.

Install:
    pip install flask flask-cors firebase-admin

Run:
    export GOOGLE_APPLICATION_CREDENTIALS="/path/to/serviceAccountKey.json"
    export FIREBASE_PROJECT_ID="your-project-id"
    python app.py
"""

import json
import os
import time
from flask import Flask, request, jsonify
from flask_cors import CORS
import firebase_admin
from firebase_admin import credentials, firestore

# ── Firebase initialisation ───────────────────────────────────────────────────
# Option 1: Using GOOGLE_APPLICATION_CREDENTIALS env variable (recommended)
cred = credentials.ApplicationDefault()

# Option 2: Explicit path to service account key file
# cred = credentials.Certificate("serviceAccountKey.json")

firebase_admin.initialize_app(cred, {
    "projectId": os.environ.get("FIREBASE_PROJECT_ID", "your-project-id")
})

db = firestore.client()

# ── Flask setup ───────────────────────────────────────────────────────────────
app = Flask(__name__)
CORS(app)   # allow cross-origin from GitHub Pages / local HTML


# ── POST /saveTaps.php ────────────────────────────────────────────────────────
# Keeping the same endpoint URL so index.html works without modification.
@app.route("/saveTaps.php", methods=["POST"])
def save_taps():
    """
    Receives:
        id   – unique session identifier
        var  – device platform ("android" | "pc")
        taps – JSON array string of tap objects

    Firestore document structure (collection: tap_logs):
    ┌─────────────────────────────────────────────────────────────┐
    │ sessionId          : str   – unique per user session         │
    │ devicePlatform     : str   – "android" | "pc"               │
    │ tapSequenceNumber  : int   – 1-based counter in session      │
    │ startTimestamp     : int   – epoch ms (mousedown/touchstart) │
    │ endTimestamp       : int   – epoch ms (mouseup/touchend)     │
    │ duration           : int   – endTs - startTs (ms)            │
    │ interfaceType      : str   – "feedbackshown"|"nofeedback"    │
    │ interfaceSequence  : int   – which block (1 or 2)            │
    │ serverTimestamp    : int   – epoch ms at receipt             │
    └─────────────────────────────────────────────────────────────┘

    Design decisions:
    • duration is stored (not computed at query time) because Firestore
      has no arithmetic operators in queries/aggregations.
    • sessionId is denormalised onto every tap document to avoid joins
      (Firestore has no JOIN).
    • Auto-generated document IDs avoid hotspot writes.
    """

    session_id      = request.form.get("id")
    device_platform = request.form.get("var")
    taps_raw        = request.form.get("taps")

    # ── Validate ──────────────────────────────────────────────────────────────
    if not session_id or not device_platform or not taps_raw:
        return jsonify({"error": "Missing required fields: id, var, taps"}), 400

    try:
        tap_strings = json.loads(taps_raw)   # outer list
        if not isinstance(tap_strings, list) or len(tap_strings) == 0:
            raise ValueError("Empty or non-list taps")
    except (json.JSONDecodeError, ValueError) as e:
        return jsonify({"error": f"Invalid taps format: {str(e)}"}), 400

    # ── Batch write ───────────────────────────────────────────────────────────
    # Firestore batch limit = 500; a session has at most 100 taps (2 × 50)
    batch          = db.batch()
    tap_logs_ref   = db.collection("tap_logs")
    server_ts      = int(time.time() * 1000)   # epoch ms
    errors         = []
    written        = 0

    for tap_string in tap_strings:
        try:
            tap = json.loads(tap_string) if isinstance(tap_string, str) else tap_string

            start_ts = tap.get("startTimestamp", 0)
            end_ts   = tap.get("endTimestamp",   0)
            duration = (end_ts - start_ts) if start_ts > 0 and end_ts > 0 else None

            doc = {
                "sessionId":         session_id,
                "devicePlatform":    device_platform,
                "tapSequenceNumber": tap.get("tapSequenceNumber", 0),
                "startTimestamp":    start_ts,
                "endTimestamp":      end_ts,
                "duration":          duration,
                "interfaceType":     tap.get("interface", "unknown"),
                "interfaceSequence": tap.get("interfaceSequence", 0),
                "serverTimestamp":   server_ts,
            }

            new_doc_ref = tap_logs_ref.document()   # auto-generated ID
            batch.set(new_doc_ref, doc)
            written += 1

        except Exception as e:
            errors.append(f"Tap parse error: {str(e)}")

    try:
        batch.commit()
    except Exception as e:
        return jsonify({"error": f"Firestore write failed: {str(e)}"}), 500

    if not errors:
        return "Data saved successfully", 200   # matches check in index.html
    else:
        return jsonify({
            "message": "Partial success",
            "written": written,
            "errors":  errors
        }), 207


# ── Health check ──────────────────────────────────────────────────────────────
@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"}), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(debug=False, host="0.0.0.0", port=port)