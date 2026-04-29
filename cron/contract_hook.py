"""
contract_hook — post-run output-artifact contract gate for Hermes cron jobs.

Fix A (panel-approved EFF-V1 APPROVE-WITH-CHANGES, 2026-04-26):
  Address the silent-failure pattern where Phase 4/5 of Dream Cycle ran with
  status=ok but produced no output artifacts. The cron framework's status was
  reconstructed post-hoc by a sweep process from logs, never from direct
  evidence of "did the work product land."

Hook point: scheduler.py tick() loop, called by run_job's caller AFTER the
agent loop returns and BEFORE mark_job_run(). Mirrors the existing pattern
of experiment_hook (pre/post-run) and learning_hook (pre-run prompt enrich).

ISOLATION: read-only filesystem stat + one UPSERT to cron_runs.contract_*
columns keyed on (cron_id, ran_at). NO agent invocations. NO escalations
in log_only mode. NO scheduler-tick crash potential — caller wraps in
try/except per SRE lens issue SRE#1.

Job dict consumed: optional `output_contract` field shaped:
  {
    "mode": "log_only" | "enforce",
    "expected_artifacts": [
      {
        "path": "/abs/path/to/file-${TODAY}.md",   # ${TODAY} substituted server-side
        "min_size_bytes": 200,                       # default 500
        "completion_markers": ["Phase 4 complete"],  # optional
        "fresh_hours": 4                             # default 12
      }
    ]
  }
If no output_contract → contract_status='unknown', no enforcement.

Author: claude-cowork (Fix A panel-approved with 10 mandatory changes)
Date:   2026-04-26
"""
from __future__ import annotations

import json
import logging
import os
import sqlite3
from pathlib import Path
from typing import Optional

logger = logging.getLogger("contract_hook")


def _state_db_path() -> str:
    return os.environ.get(
        "HERMES_STATE_DB",
        "/home/openclawops/.hermes/state.db",
    )


def post_run(
    job: dict,
    success: bool,
    output: str,
    error: Optional[str],
    *,
    ran_at: Optional[str] = None,
) -> dict:
    """Run the contract check for a job and persist result to cron_runs.

    Returns a dict with the contract verdict. Always returns; never raises
    (caller wraps in try/except for belt-and-suspenders).

    Args:
        job: The job dict (jobs.json row) — must have id, name, optional output_contract.
        success: run_job's success flag.
        output: run_job's output string.
        error: run_job's error string (if any).
        ran_at: Override the ran_at timestamp used for the cron_runs UPSERT key.
                Defaults to now in UTC.

    Returns:
        {
            "contract_status": "pass" | "fail" | "unknown",
            "mode": "log_only" | "enforce" | None,
            "checked": [ {path, present, size_bytes, ...}, ... ],
            "summary": "human-readable one-line",
        }
    """
    from datetime import datetime, timezone

    job_id = job.get("id", "?")
    job_name = job.get("name", "?")
    contract = job.get("output_contract")

    # Default no-contract result
    if not contract or not isinstance(contract, dict):
        result = {
            "contract_status": "unknown",
            "mode": None,
            "checked": [],
            "summary": "no output_contract declared",
        }
        _persist_to_cron_runs(job_id, ran_at, result)
        return result

    mode = str(contract.get("mode", "log_only")).lower()
    # #1748 (2026-04-28): accept fail_on_missing as alias for enforce.
    # Normalize so downstream scheduler enforcement is uniform.
    if mode == "fail_on_missing":
        mode = "enforce"
    if mode not in ("log_only", "enforce"):
        logger.warning(
            "contract_hook: invalid mode '%s' for job %s — defaulting to log_only",
            mode, job_id,
        )
        mode = "log_only"

    artifacts = contract.get("expected_artifacts") or []
    if not isinstance(artifacts, list) or not artifacts:
        result = {
            "contract_status": "unknown",
            "mode": mode,
            "checked": [],
            "summary": "output_contract has no expected_artifacts",
        }
        _persist_to_cron_runs(job_id, ran_at, result)
        return result

    # Lazy-import phase_presence_lib so this hook can be enabled
    # before the lib is deployed (graceful degradation per v2.4 #5).
    try:
        from phase_presence_lib import check_artifact, substitute_today
    except ImportError:
        try:
            import sys
            sys.path.insert(0, "/home/openclawops/.hermes/scripts")
            from phase_presence_lib import check_artifact, substitute_today
        except ImportError as e:
            logger.warning(
                "contract_hook: phase_presence_lib not importable (%s) — skipping contract check for %s",
                e, job_id,
            )
            return {
                "contract_status": "unknown",
                "mode": mode,
                "checked": [],
                "summary": f"phase_presence_lib not available: {e}",
            }

    checked = []
    all_present = True
    for spec in artifacts:
        if not isinstance(spec, dict) or "path" not in spec:
            checked.append({"path": str(spec), "error": "malformed spec"})
            all_present = False
            continue
        path = substitute_today(spec["path"])
        markers = spec.get("completion_markers")
        min_bytes = int(spec.get("min_size_bytes", 500))
        fresh_h = float(spec.get("fresh_hours", 12))
        r = check_artifact(
            path=path,
            completion_markers=markers,
            min_bytes=min_bytes,
            fresh_hours=fresh_h,
        )
        checked.append(r)
        if not r["present"]:
            all_present = False

    contract_status = "pass" if all_present else "fail"
    summary = (
        f"contract={contract_status} mode={mode} "
        f"checked={len(checked)} fail_paths="
        + ",".join(c["path"] for c in checked if not c.get("present"))
    )
    result = {
        "contract_status": contract_status,
        "mode": mode,
        "checked": checked,
        "summary": summary,
    }

    # Always log — that's the whole point in log_only mode.
    log_level = logging.WARNING if contract_status == "fail" else logging.INFO
    logger.log(
        log_level,
        "contract_hook: job=%s name=%r status=%s mode=%s — %s",
        job_id, job_name, contract_status, mode, summary,
    )

    _persist_to_cron_runs(job_id, ran_at, result)

    # In log_only mode we never override status or push escalations.
    # In enforce mode the CALLER (scheduler.py) reads the result and decides;
    # this hook is purely advisory.
    return result


def _persist_to_cron_runs(job_id: str, ran_at: Optional[str], result: dict) -> None:
    """UPSERT contract_status, contract_path_checked, contract_check_mode for the
    most-recent cron_runs row matching (cron_id, ran_at).

    Backend lens issue Backend#2: the post-hoc time_correlation/sweep writes
    cron_runs rows with INSERT OR REPLACE keyed on (cron_id, ran_at). To avoid
    losing our contract data when sweep later overwrites the row, we:
      1. Try UPDATE keyed on (cron_id, ran_at) — succeeds if sweep already ran.
      2. If UPDATE affected 0 rows, INSERT a placeholder row with our data.
      3. If sweep later runs INSERT OR REPLACE on the same key, our data is
         lost — that's a known limitation flagged for follow-up. Mitigation:
         contract data is also visible in agent.log so the truth is recoverable.
    """
    if not job_id:
        return
    db_path = _state_db_path()
    try:
        con = sqlite3.connect(db_path, timeout=10.0)
        con.execute("PRAGMA busy_timeout=10000")
        try:
            paths_json = json.dumps([c.get("path") for c in result.get("checked", [])])
            mode = result.get("mode")
            status = result.get("contract_status")

            if ran_at:
                # Targeted UPDATE
                cur = con.execute(
                    """UPDATE cron_runs
                       SET contract_status = ?,
                           contract_path_checked = ?,
                           contract_check_mode = ?
                       WHERE cron_id = ? AND ran_at = ?""",
                    (status, paths_json, mode, job_id, ran_at),
                )
                con.commit()
                if cur.rowcount > 0:
                    logger.debug(
                        "contract_hook: updated cron_runs(cron_id=%s, ran_at=%s) status=%s",
                        job_id, ran_at, status,
                    )
                    return

            # Fallback: UPDATE most recent row for this cron_id within last 5 min.
            # (Sweep may not have written its row yet.)
            cur = con.execute(
                """UPDATE cron_runs
                   SET contract_status = ?,
                       contract_path_checked = ?,
                       contract_check_mode = ?
                   WHERE id = (
                       SELECT id FROM cron_runs
                       WHERE cron_id = ?
                         AND datetime(ran_at) >= datetime('now','-5 minutes')
                       ORDER BY id DESC LIMIT 1
                   )""",
                (status, paths_json, mode, job_id),
            )
            con.commit()
            if cur.rowcount == 0:
                logger.debug(
                    "contract_hook: no recent cron_runs row for %s; sweep will pick it up later (contract data only in log)",
                    job_id,
                )
        finally:
            con.close()
    except sqlite3.Error as e:
        logger.warning("contract_hook: sqlite write failed (%s) — non-fatal", e)
