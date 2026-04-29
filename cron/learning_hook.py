"""
cron/learning_hook.py — Pre-execution hook for the self-learning feedback loop.

Called by _build_job_prompt() in scheduler.py before each cron run.
Provides two capabilities:

  C1: EVOLVED PROMPT DEPLOYMENT
      If prompt_versions has a 'testing' or 'active' version for this cron,
      use it instead of the default prompt.

  C2: QUALITY CONTEXT INJECTION
      Prepend the deterministic injection context (corrections, drift warnings,
      phrasing improvements) from the learning loop API.

  M3: VERSION TRACKING
      Sets HERMES_PROMPT_VERSION_ID env var so the cron run recorder can
      log which prompt version was used.

Integration:
  This module reads directly from state.db (same DB as learning_loop.py)
  rather than calling the HTTP API, to avoid adding a network dependency
  to the critical cron execution path.

Cost: $0 (pure DB reads, no LLM calls).
"""

import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

logger = logging.getLogger("learning_hook")

_HERMES_HOME = Path(os.environ.get("HERMES_HOME", os.path.expanduser("~/.hermes")))
_STATE_DB = _HERMES_HOME / "state.db"
_MC_API_BASE = os.environ.get("MC_API_BASE", "http://127.0.0.1:7722")

# Feature flags — can be disabled via env vars without code changes
ENABLE_PROMPT_EVOLUTION = os.environ.get("LEARNING_HOOK_EVOLUTION", "1") == "1"
ENABLE_INJECTION = os.environ.get("LEARNING_HOOK_INJECTION", "1") == "1"


def _db():
    """Open a read-only connection to state.db."""
    if not _STATE_DB.exists():
        return None
    conn = sqlite3.connect(str(_STATE_DB), timeout=3)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def get_evolved_prompt(cron_id: str) -> Optional[dict]:
    """C1: Check if an evolved prompt should replace the default.

    Priority:
      1. 'active' prompt version (promoted, proven better)
      2. 'testing' prompt version (needs validation runs)

    Returns dict with {text, version_id, version, status} or None.
    """
    if not ENABLE_PROMPT_EVOLUTION:
        return None

    db = _db()
    if not db:
        return None

    try:
        row = db.execute("""
            SELECT id, version, prompt_text, status
            FROM prompt_versions
            WHERE cron_id = ? AND status IN ('active', 'testing')
            ORDER BY
                CASE status WHEN 'active' THEN 0 WHEN 'testing' THEN 1 END,
                version DESC
            LIMIT 1
        """, (cron_id,)).fetchone()

        if row and row["prompt_text"] and len(row["prompt_text"]) > 50:
            return {
                "text": row["prompt_text"],
                "version_id": row["id"],
                "version": row["version"],
                "status": row["status"],
            }
        return None
    except Exception as e:
        logger.debug("learning_hook: evolved prompt check failed for %s: %s", cron_id, e)
        return None
    finally:
        db.close()


def get_injection_context(cron_id: str) -> Optional[str]:
    """C2: Get the quality improvement context to prepend to the prompt.

    Reads from the qa-learning memory in state.db (written by learning_loop.py).
    Falls back gracefully if no learning data exists.

    Returns the injection text string or None.
    """
    if not ENABLE_INJECTION:
        return None

    db = _db()
    if not db:
        return None

    try:
        row = db.execute(
            "SELECT content FROM memories WHERE category = 'qa-learning' AND tags LIKE ?",
            (f'%"cron_id:{cron_id}"%',),
        ).fetchone()

        if row and row["content"] and len(row["content"]) > 20:
            return row["content"]
        return None
    except Exception as e:
        logger.debug("learning_hook: injection context failed for %s: %s", cron_id, e)
        return None
    finally:
        db.close()


def enhance_prompt(cron_id: str, cron_name: str, original_prompt: str) -> str:
    """Main entry point: enhance a cron prompt with learning loop intelligence.

    Called by _build_job_prompt() in scheduler.py.

    Args:
        cron_id: The cron job ID
        cron_name: The cron job name (for logging)
        original_prompt: The default prompt from the job config

    Returns:
        The enhanced prompt (may be the original if no enhancements apply).
        Also sets HERMES_PROMPT_VERSION_ID env var if an evolved prompt is used.
    """
    prompt = original_prompt

    # ── C1: Check for evolved prompt ──
    evolved = get_evolved_prompt(cron_id)
    if evolved:
        prompt = evolved["text"]
        os.environ["HERMES_PROMPT_VERSION_ID"] = evolved["version_id"]
        logger.info(
            "learning_hook: using evolved prompt v%d (%s) for '%s' [%s]",
            evolved["version"], evolved["status"], cron_name, cron_id,
        )
    else:
        # Clear any stale version ID from a previous run
        os.environ.pop("HERMES_PROMPT_VERSION_ID", None)

    # ── C2: Prepend injection context ──
    injection = get_injection_context(cron_id)
    if injection:
        prompt = injection + "\n\n" + prompt
        logger.info(
            "learning_hook: injected quality context (%d chars) for '%s'",
            len(injection), cron_name,
        )

    return prompt
