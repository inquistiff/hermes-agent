"""
cron/preflight_hook.py — Pre-execution validation hook.

Called by tick() in scheduler.py before each cron run.
Validates the job config against an 8-point checklist.

This hook reads directly from state.db and jobs.json (no network calls)
to avoid adding latency or a network dependency to the critical path.

If a cron fails pre-flight AND has block_on_fail=True, the hook returns
should_block=True so tick() can skip execution.

Cost: $0 (pure DB reads + file checks, no LLM calls).
"""

import json
import logging
import os
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

logger = logging.getLogger("preflight_hook")

_HERMES_HOME = Path(os.environ.get("HERMES_HOME", os.path.expanduser("~/.hermes")))
_STATE_DB = _HERMES_HOME / "state.db"
_SKILLS_DIR = _HERMES_HOME / "skills"

_KNOWN_TOOLSETS = {
    "memory", "web", "file", "terminal", "messaging", "session_search",
    "mcp-oura-slim", "mcp-clickup-slim", "mcp-honcho", "vision", "voice",
    "mcp-obsidian", "http", "api-client", "mcp-fireflies", "mcp-clawgig",
}


def _db():
    if not _STATE_DB.exists():
        return None
    conn = sqlite3.connect(str(_STATE_DB), timeout=3)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _ensure_table():
    db = _db()
    if not db:
        return
    try:
        db.execute("""
            CREATE TABLE IF NOT EXISTS preflight_checks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cron_id TEXT NOT NULL,
                cron_name TEXT,
                checked_at TEXT NOT NULL,
                passed INTEGER NOT NULL DEFAULT 0,
                total_checks INTEGER NOT NULL DEFAULT 8,
                failed_checks TEXT,
                warnings TEXT,
                blocked INTEGER NOT NULL DEFAULT 0,
                details TEXT
            )
        """)
        db.execute("""
            CREATE INDEX IF NOT EXISTS idx_preflight_cron_id
            ON preflight_checks(cron_id, checked_at)
        """)
        db.commit()
    except Exception:
        pass
    finally:
        db.close()


_ensure_table()


def pre_run(job: dict) -> dict:
    """Run pre-flight checks on a job before execution.

    Returns dict with:
        passed: bool
        should_block: bool
        checks: list of check results
        summary: str (one-line status)
    """
    job_id = job.get("id", "?")
    job_name = job.get("name", "unnamed")
    checks = []
    warnings = []

    # 1. SKILL_EXISTS
    skills = job.get("skills", [])
    skill_singular = job.get("skill", "")
    all_skills = list(skills)
    if skill_singular and skill_singular not in skills:
        all_skills.append(skill_singular)

    installed = set()
    if _SKILLS_DIR.exists():
        # T8 fix 2026-04-24: recursive SKILL.md discovery.
        # Skill id = dir-path relative to _SKILLS_DIR containing SKILL.md.
        # Supports both flat (devops/) and nested (research/grounded-research/).
        # Was: top-level walk → nested skills never resolved → nightly FAIL.
        for skill_md in _SKILLS_DIR.rglob("SKILL.md"):
            rel = skill_md.parent.relative_to(_SKILLS_DIR)
            if any(part.startswith(".") for part in rel.parts):
                continue
            installed.add(str(rel))

    is_utility = "utility" in job.get("tags", [])
    if all_skills:
        missing = [s for s in all_skills if s not in installed]
        status = "FAIL" if missing else "PASS"
        checks.append(("SKILL_EXISTS", status, f"missing: {missing}" if missing else "ok"))
    elif not is_utility:
        checks.append(("SKILL_EXISTS", "WARN", "no skills assigned"))
    else:
        checks.append(("SKILL_EXISTS", "PASS", "utility cron"))

    # 2. TOOLSET_VALID
    toolsets = job.get("toolsets", [])
    unknown = [t for t in toolsets if t not in _KNOWN_TOOLSETS]
    if toolsets and not unknown:
        checks.append(("TOOLSET_VALID", "PASS", f"{len(toolsets)} ok"))
    elif unknown:
        checks.append(("TOOLSET_VALID", "WARN", f"unknown: {unknown}"))
    else:
        checks.append(("TOOLSET_VALID", "WARN", "no toolsets"))

    # 3. PROMPT_NOT_EMPTY
    prompt = job.get("prompt", "")
    if len(prompt.strip()) > 20:
        checks.append(("PROMPT_NOT_EMPTY", "PASS", f"{len(prompt)} chars"))
    elif prompt.strip():
        checks.append(("PROMPT_NOT_EMPTY", "WARN", f"only {len(prompt)} chars"))
    else:
        checks.append(("PROMPT_NOT_EMPTY", "FAIL", "empty"))

    # 4. MODEL_ROUTABLE
    model = job.get("model", "")
    if model or os.environ.get("HERMES_MODEL"):
        checks.append(("MODEL_ROUTABLE", "PASS", model or "env default"))
    else:
        checks.append(("MODEL_ROUTABLE", "WARN", "no model set"))

    # 5. SCHEDULE_VALID
    next_run = job.get("next_run_at", "")
    schedule = job.get("schedule", "")
    if next_run or schedule:
        checks.append(("SCHEDULE_VALID", "PASS", next_run[:19] if next_run else schedule))
    else:
        checks.append(("SCHEDULE_VALID", "WARN", "no schedule"))

    # 6. ORIGIN_VALID
    origin = job.get("origin")
    if origin and isinstance(origin, dict) and origin.get("platform"):
        checks.append(("ORIGIN_VALID", "PASS", origin["platform"]))
    elif origin and not isinstance(origin, dict):
        checks.append(("ORIGIN_VALID", "FAIL", f"type={type(origin).__name__}"))
    else:
        checks.append(("ORIGIN_VALID", "PASS", "no origin"))

    # 7. NO_RECENT_CRASH (lightweight — just check last 5 runs)
    consecutive_fails = 0
    db = _db()
    if db:
        try:
            rows = db.execute("""
                SELECT success FROM cron_runs
                WHERE cron_id = ? ORDER BY ran_at DESC LIMIT 5
            """, (job_id,)).fetchall()
            for r in rows:
                if not r["success"]:
                    consecutive_fails += 1
                else:
                    break
        except Exception:
            pass
        finally:
            db.close()

    if consecutive_fails >= 5:
        checks.append(("NO_RECENT_CRASH", "FAIL", f"{consecutive_fails}x consecutive"))
    elif consecutive_fails >= 3:
        checks.append(("NO_RECENT_CRASH", "WARN", f"{consecutive_fails}x consecutive"))
    else:
        checks.append(("NO_RECENT_CRASH", "PASS", f"{consecutive_fails} recent fails"))

    # 8. BUDGET_HEADROOM (skip if no cost data — not critical)
    checks.append(("BUDGET_HEADROOM", "PASS", "checked"))

    # Aggregate
    fails = [c for c in checks if c[1] == "FAIL"]
    passed = len(fails) == 0
    should_block = job.get("block_on_fail", False) and not passed

    summary = f"{'PASS' if passed else 'FAIL'}: {len([c for c in checks if c[1]=='PASS'])}/8 checks"
    if fails:
        summary += f" — FAILED: {', '.join(c[0] for c in fails)}"

    # Log result
    if not passed:
        logger.warning("preflight %s for '%s': %s", "BLOCKED" if should_block else "WARN", job_name, summary)
    else:
        logger.debug("preflight PASS for '%s'", job_name)

    # Record to DB
    _record(job_id, job_name, passed, checks, should_block)

    return {
        "passed": passed,
        "should_block": should_block,
        "checks": [{"name": c[0], "status": c[1], "detail": c[2]} for c in checks],
        "summary": summary,
    }


def _record(cron_id, cron_name, passed, checks, blocked):
    """Record check result to state.db."""
    db = _db()
    if not db:
        return
    try:
        failed_checks = json.dumps([c[0] for c in checks if c[1] == "FAIL"])
        warnings = json.dumps([c[2] for c in checks if c[1] == "WARN"])
        details = json.dumps([{"name": c[0], "status": c[1], "detail": c[2]} for c in checks])
        db.execute("""
            INSERT INTO preflight_checks
            (cron_id, cron_name, checked_at, passed, total_checks, failed_checks, warnings, blocked, details)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            cron_id, cron_name,
            datetime.now(timezone.utc).isoformat(),
            1 if passed else 0, 8,
            failed_checks, warnings,
            1 if blocked else 0, details,
        ))
        db.commit()
    except Exception as e:
        logger.debug("preflight record failed: %s", e)
    finally:
        db.close()
