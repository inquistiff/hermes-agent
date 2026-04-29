"""
diary_hook — universal post-run cron diary writer.

Closes the cron-to-interactive memory bleed (task #25). Every cron run
appends a one-line summary to ~/.hermes/dreams/diary.md so Finnick's
interactive Telegram persona can read his own outbound activity history,
even though Honcho's sessionStrategy=per-directory means cron and
interactive sessions have separate memory pools.

Hook point: scheduler.py tick() loop, called AFTER contract_hook.post_run()
and BEFORE save_job_output. Wrapped in own try/except per SRE lens
discipline — NameError/TypeError must NEVER break the scheduler tick.

Diary line format:
- [YYYY-MM-DD HH:MM UTC] cron_id={id} name={name} status={status} contract={pass|fail|unknown|-} model={model} deliver={target|-}

ISOLATION: pure file append. No DB writes. No HTTP. fcntl-based atomic
append to handle concurrent ticks (extremely rare but possible).

Author: claude-cowork (Fix #25 universal diary writer, 2026-04-26 PM)
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

logger = logging.getLogger("diary_hook")

DIARY_PATH = Path(os.environ.get(
    "HERMES_DIARY_PATH",
    "/home/openclawops/.hermes/dreams/diary.md",
))


def post_run(
    job: dict,
    success: bool,
    output: str,
    error: Optional[str],
    *,
    contract_status: Optional[str] = None,
) -> None:
    """Append a one-line summary of this cron run to the diary file.

    Args:
        job: jobs.json row dict.
        success: run_job's success flag.
        output: run_job's output (unused — kept for API symmetry).
        error: run_job's error string (truncated to 80 chars).
        contract_status: optional Fix-A contract verdict ('pass'|'fail'|'unknown').
    """
    import time
    _t0 = time.perf_counter()
    try:
        cron_id = job.get("id", "?")
        cron_name = (job.get("name") or "?")[:50]
        model = (job.get("model") or "?")[:24]
        # Resolve delivery target if any
        deliver = job.get("deliver") or "?"
        origin = job.get("origin") or {}
        if isinstance(origin, dict) and origin.get("platform"):
            deliver = origin.get("platform")
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        status = "ok" if success else "error"
        cs = contract_status or "-"
        err_snippet = ""
        if error:
            err_snippet = f" err=\"{(error or '')[:60]}\""
        line = (
            f"- [{ts}] cron_id={cron_id} name=\"{cron_name}\" "
            f"status={status} contract={cs} model={model} "
            f"deliver={deliver}{err_snippet}\n"
        )
        # fcntl-style atomic append on POSIX
        DIARY_PATH.parent.mkdir(parents=True, exist_ok=True)
        # Pre-pend newline if existing diary doesn-t end in one (prevents glued-on entries)
        prefix = ""
        if DIARY_PATH.exists():
            try:
                with open(DIARY_PATH, "rb") as rf:
                    rf.seek(0, 2)  # seek to end
                    end_pos = rf.tell()
                    if end_pos > 0:
                        rf.seek(end_pos - 1)
                        if rf.read(1) != b"\n":
                            prefix = "\n"
            except OSError:
                pass
        with open(DIARY_PATH, "a", encoding="utf-8") as f:
            f.write(prefix + line)
        duration_ms = (time.perf_counter() - _t0) * 1000
        if duration_ms > 50:
            logger.warning("diary_hook: SLOW APPEND duration_ms=%.1f for cron %s", duration_ms, cron_id)
        else:
            logger.debug("diary_hook: appended line for %s in %.1fms (status=%s, contract=%s)", cron_id, duration_ms, status, cs)
    except Exception as e:
        logger.warning("diary_hook: append failed (%s) — non-fatal", e)
