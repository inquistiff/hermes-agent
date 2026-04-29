"""
cron/experiment_hook.py — Pre/post execution hooks for A/B experiment pair collection.

Called by scheduler.py before and after each cron run:
  - pre_run():  Check if a running experiment targets this cron. If in ab_test phase,
                return the variant model so scheduler can swap it.
  - post_run(): After execution, record quality/cost as an observation tagged with
                which arm (control/variant) actually ran.

The experiment_lifecycle.py (6h timer) then reads these observations, runs Bayesian
analysis, and auto-resolves experiments.

Cost: $0 (pure DB reads/writes, no LLM calls).
"""

import json
import logging
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger("experiment_hook")

_HERMES_HOME = Path(os.environ.get("HERMES_HOME", os.path.expanduser("~/.hermes")))
_STATE_DB = _HERMES_HOME / "state.db"


def _db():
    """Open a connection to state.db."""
    if not _STATE_DB.exists():
        return None
    conn = sqlite3.connect(str(_STATE_DB), timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _get_phase(day: int, total_days: int) -> str:
    """Determine experiment phase from day number."""
    PHASES = {
        7: [(1, 1, "baseline"), (2, 5, "ab_test"), (6, 6, "measure"), (7, 7, "decision")],
        5: [(1, 1, "baseline"), (2, 3, "ab_test"), (4, 4, "measure"), (5, 5, "decision")],
        3: [(1, 1, "baseline"), (2, 2, "ab_test"), (3, 3, "decision")],
    }
    phases = PHASES.get(total_days, PHASES[7])
    for start, end, name in phases:
        if start <= day <= end:
            return name
    return "complete" if day > total_days else "pending"


def pre_run(cron_id: str) -> Optional[dict]:
    """Pre-execution hook: check for active experiment on this cron.

    Returns dict with experiment info if variant should be used:
      {
        "experiment_id": str,
        "variant_model": str or None,   # model to use instead of control
        "phase": str,                    # current phase
        "arm": str,                      # "control" or "variant"
      }
    Returns None if no experiment applies or should use control.
    """
    db = _db()
    if not db:
        return None

    try:
        row = db.execute("""
            SELECT id, type, phase, day, total_days, control_config, variant_config
            FROM experiments
            WHERE cron_id = ? AND state = 'running'
            ORDER BY created_at DESC LIMIT 1
        """, (cron_id,)).fetchone()

        if not row:
            return None

        exp = dict(row)
        phase = exp["phase"]

        # Recalculate phase from day (might have been updated by lifecycle timer)
        day = exp["day"] or 0
        total_days = exp["total_days"] or 7
        calc_phase = _get_phase(day, total_days)
        if calc_phase != phase:
            phase = calc_phase

        # During baseline or measure phases, use control (normal model)
        if phase in ("baseline", "measure", "decision", "pending", "complete"):
            return {
                "experiment_id": exp["id"],
                "variant_model": None,
                "phase": phase,
                "arm": "control",
            }

        # During ab_test phase, use variant
        if phase == "ab_test":
            variant_config = json.loads(exp["variant_config"] or "{}")
            variant_model = variant_config.get("model")

            if not variant_model and exp["type"] == "model_ab":
                # No variant model configured — can't run variant arm
                logger.warning(
                    "experiment_hook: exp %s is model_ab in ab_test phase but "
                    "variant_config has no 'model'. Running as control.",
                    exp["id"],
                )
                return {
                    "experiment_id": exp["id"],
                    "variant_model": None,
                    "phase": phase,
                    "arm": "control",
                }

            return {
                "experiment_id": exp["id"],
                "variant_model": variant_model,
                "phase": phase,
                "arm": "variant",
            }

        return None

    except Exception as e:
        logger.debug("experiment_hook pre_run failed for %s: %s", cron_id, e)
        return None
    finally:
        db.close()


def post_run(cron_id: str, cron_name: str, model_used: str,
             cost: float, quality_score: Optional[float],
             experiment_id: Optional[str] = None,
             arm: Optional[str] = None):
    """Post-execution hook: record observation for experiment pair collection.

    Writes an observation into the experiment's pairs JSON array so the
    lifecycle timer can analyze it.

    Args:
        cron_id:         The cron job ID that just ran
        cron_name:       The cron job name (for logging)
        model_used:      The model that was actually used for execution
        cost:            Actual cost of this run (from LiteLLM or estimate)
        quality_score:   AI QA score (1-5) if available, else None
        experiment_id:   If pre_run returned info, pass the experiment_id
        arm:             "control" or "variant" (from pre_run)
    """
    db = _db()
    if not db:
        return

    try:
        # Find the experiment if not provided
        if not experiment_id:
            row = db.execute("""
                SELECT id, phase FROM experiments
                WHERE cron_id = ? AND state = 'running'
                ORDER BY created_at DESC LIMIT 1
            """, (cron_id,)).fetchone()
            if not row:
                return
            experiment_id = row["id"]
            # If arm wasn't specified, determine from phase
            if not arm:
                arm = "variant" if row["phase"] == "ab_test" else "control"

        # Load current pairs
        row = db.execute(
            "SELECT pairs, phase FROM experiments WHERE id = ?",
            (experiment_id,)
        ).fetchone()
        if not row:
            return

        pairs = json.loads(row["pairs"] or "[]")
        now = datetime.now().isoformat()

        # Add observation (not yet paired — lifecycle engine will pair them)
        observation = {
            "arm": arm or "control",
            "model": model_used,
            "cost": cost or 0.0,
            "quality": quality_score,
            "timestamp": now,
            "cron_name": cron_name,
        }

        # Store as observation in a new 'observations' key alongside pairs
        # We'll convert observations → pairs in the lifecycle engine
        # For backward compat, also try to form pairs if we have both arms
        pairs.append(observation)

        # Update experiment
        db.execute(
            "UPDATE experiments SET pairs = ? WHERE id = ?",
            (json.dumps(pairs), experiment_id),
        )

        # Also update cost_spent
        db.execute(
            "UPDATE experiments SET cost_spent = COALESCE(cost_spent, 0) + ? WHERE id = ?",
            (cost or 0.0, experiment_id),
        )

        db.commit()
        logger.info(
            "experiment_hook: recorded %s observation for exp %s "
            "(cron=%s, model=%s, cost=$%.6f, quality=%s)",
            arm, experiment_id, cron_name, model_used,
            cost or 0.0, quality_score,
        )

    except Exception as e:
        logger.error("experiment_hook post_run failed for %s: %s", cron_id, e)
    finally:
        db.close()
