"""
Cron job scheduler - executes due jobs.

Provides tick() which checks for due jobs and runs them. The gateway
calls this every 60 seconds from a background thread.

Uses a file-based lock (~/.hermes/cron/.tick.lock) so only one tick
runs at a time if multiple processes overlap.
"""

import asyncio
import concurrent.futures
import contextvars
import json
import logging
import os
import subprocess
import sys
import urllib.request
import urllib.error

# fcntl is Unix-only; on Windows use msvcrt for file locking
try:
    import fcntl
except ImportError:
    fcntl = None
    try:
        import msvcrt
    except ImportError:
        msvcrt = None
from pathlib import Path
from typing import List, Optional

# Add parent directory to path for imports BEFORE repo-level imports.
# Without this, standalone invocations (e.g. after `hermes update` reloads
# the module) fail with ModuleNotFoundError for hermes_time et al.
sys.path.insert(0, str(Path(__file__).parent.parent))

from hermes_constants import get_hermes_home
from hermes_cli.config import load_config
from hermes_time import now as _hermes_now

logger = logging.getLogger(__name__)


# B-B (#2968 — 2026-05-08): cost-estimate fetcher for LiteLLM metadata injection.
# Pulls from mc_api /crons/llm/cost-estimate (which calls cost_estimator.get_cost_estimate
# — the v2 historical-actual estimator). Best-effort: returns None on any error
# so cron firing is never blocked by an estimator hiccup. Caches per cron_id
# for 10 min to deduplicate within a tick loop.
_COST_EST_CACHE: dict = {}  # cron_id → (estimate, fetched_at_unix)
_COST_EST_TTL_SEC = 600  # 10 min


def _fetch_cost_estimate(cron_id: str) -> Optional[float]:
    """Best-effort: GET cost estimate from mc_api. Returns float or None."""
    if not cron_id:
        return None
    import time as _time
    now = _time.time()
    cached = _COST_EST_CACHE.get(cron_id)
    if cached and cached[1] > now - _COST_EST_TTL_SEC:
        return cached[0]
    try:
        url = "http://127.0.0.1:7722/crons/llm/cost-estimate?cron_id=" + urllib.request.quote(str(cron_id))
        with urllib.request.urlopen(url, timeout=4.0) as resp:  # bumped 1.5→4.0 per Langfuse docs guidance (3-5s for low-latency) 2026-05-13
            data = json.loads(resp.read().decode("utf-8"))
        if data.get("ok"):
            est = data.get("result", {}).get("estimate")
            if est is not None:
                val = float(est)
                _COST_EST_CACHE[cron_id] = (val, now)
                return val
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError, KeyError, OSError) as e:
        logger.debug("cost-estimate fetch failed for %s: %s (non-fatal)", cron_id, e)
    return None


# ── Tier-3 Phase 2.5 (2026-05-08): Langfuse prompt read-path ─────────────────
# Try Langfuse Prompts API first via mc_api proxy. Fall back to jobs.json[].prompt
# (the existing cache) on any failure. Adds prompt_version to metadata.tags so
# downstream traces capture which version was used. Result schema returned:
#   {"prompt": <str>, "version": <int>, "name": <str>}  on Langfuse hit
#   None                                                on any failure
# T-LF-PROMPT-SOURCE-METADATA-GAP scope fix (2026-05-14):
# _build_job_prompt sets provenance here; run_job reads + resets.
# ContextVar is naturally per-job-execution scoped via _ctx.run() at line ~1649
# (avoids ThreadPoolExecutor race vs a module-level dict).
import contextvars as _cv_mod
_PROMPT_PROVENANCE_CTX: _cv_mod.ContextVar = _cv_mod.ContextVar("prompt_provenance", default=None)

_LF_PROMPT_CACHE = {}
_LF_PROMPT_TTL_SEC = 60  # short TTL: prompt edits should land fast


def _fetch_langfuse_prompt(cron_id: str, label: str = "production") -> Optional[dict]:
    if not cron_id:
        return None
    import time as _time
    now = _time.time()
    cache_key = f"{cron_id}@{label}"
    cached = _LF_PROMPT_CACHE.get(cache_key)
    if cached and cached[1] > now - _LF_PROMPT_TTL_SEC:
        return cached[0]
    try:
        from urllib.parse import quote as _quote
        name = f"cron:{cron_id}"
        url = f"http://127.0.0.1:7722/langfuse/prompts/{_quote(name, safe='')}?label={_quote(label)}"
        with urllib.request.urlopen(url, timeout=4.0) as resp:  # T-LF-FETCH-TIMEOUT-FIX 2026-05-14: corrected — 39807bf21 mis-bumped _fetch_cost_estimate instead of _fetch_langfuse_prompt
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, dict):
            return None
        # mc_api proxy returns the Langfuse v2 prompt shape directly
        prompt_text = data.get("prompt")
        version = data.get("version")
        if not prompt_text:
            return None
        # T-LF-PROMPT-LINK-V1 (2026-05-13): preserve full Langfuse prompt object
        # so we can pass it via metadata.prompt to LiteLLM, which lets the Langfuse
        # callback auto-link the trace to the prompt version. Verified working
        # on LiteLLM v1.82.3 — ClickHouse observations table populates prompt_id.
        result = {"prompt": prompt_text, "version": version, "name": name, "_full": data}
        _LF_PROMPT_CACHE[cache_key] = (result, now)
        return result
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError, KeyError, OSError) as e:
        logger.debug("langfuse-prompt fetch failed for %s: %s (non-fatal)", cron_id, e)
    return None


# T-LF-VARIABLE-COMPILE-V1 (2026-05-13)
# Mustache-style {{var}} substitution for Langfuse prompts. Matches Langfuse's
# canonical compile() pattern. Per-cron compile_vars come from jobs.json
# (optional dict field). Universal vars (today_date, today_iso, cron_id,
# cron_name, soft_cap, hard_cap) are auto-injected.
#
# Behavior: idempotent + no-op if prompt has no {{var}} patterns. Missing
# vars left as literal {{var_name}} (NOT replaced with empty string) — surfaces
# the gap rather than silently swallowing.
_VAR_PATTERN = __import__('re').compile(r'\{\{\s*(\w+)\s*\}\}')

def _build_universal_vars(job: dict) -> dict:
    """Universal vars available to every cron prompt."""
    import datetime as _dt
    now = _dt.datetime.now(_dt.timezone.utc)
    return {
        'today_date': now.strftime('%Y-%m-%d'),
        'today_iso': now.isoformat(),
        'today_human': now.strftime('%A, %B %d %Y'),
        'cron_id': str(job.get('id', '') or ''),
        'cron_name': str(job.get('name', '') or ''),
        'soft_cap': '120',  # USD/mo, BUDGET_SOFT_CAP
        'hard_cap': '250',  # USD/mo, BUDGET_HARD_CAP
    }


def _compile_prompt_vars(prompt: str, job: dict, extra_vars: dict | None = None) -> tuple[str, list[str]]:
    """Substitute {{var}} placeholders in prompt with values from:
      1. extra_vars (caller-provided, e.g. runtime context)
      2. job['compile_vars'] (jobs.json cron entry's compile_vars dict)
      3. _build_universal_vars (today_date, cron_id, etc.)
    Returns (compiled_prompt, missing_vars_list).
    missing_vars_list is the names of {{vars}} that had no value source —
    left as literal {{name}} in the output for visibility.
    """
    if not prompt or '{{' not in prompt:
        return prompt, []
    universal = _build_universal_vars(job)
    job_vars = job.get('compile_vars') if isinstance(job.get('compile_vars'), dict) else {}
    # Priority order: extra_vars > job_vars > universal
    values = {**universal, **{k: str(v) for k, v in (job_vars or {}).items()}, **(extra_vars or {})}
    missing = []
    def _repl(m):
        name = m.group(1)
        if name in values:
            return str(values[name])
        missing.append(name)
        return m.group(0)  # leave {{name}} literal
    out = _VAR_PATTERN.sub(_repl, prompt)
    if missing:
        logger.warning("langfuse-prompt.compile cron=%s missing_vars=%s", job.get('id'), missing)
    return out, missing


def _resolve_cron_enabled_toolsets(job: dict, cfg: dict) -> list[str] | None:
    """Resolve the toolset list for a cron job.

    Precedence:
    1. Per-job ``enabled_toolsets`` (set via ``cronjob`` tool on create/update).
       Keeps the agent's job-scoped toolset override intact — #6130.
    2. Per-platform ``hermes tools`` config for the ``cron`` platform.
       Mirrors gateway behavior (``_get_platform_tools(cfg, platform_key)``)
       so users can gate cron toolsets globally without recreating every job.
    3. Legacy ``toolsets`` field (pre-2026-05-05 migration) — fail-safe for
       jobs that didn't get migrated.
    4. ``[]`` on any lookup failure — AIAgent loads NO tools (fail-CLOSED).
       Was ``None`` (fail-open: load 132 tools) before T-LEAK-FAIL-CLOSED
       2026-05-08; that fail-open path leaked tool schemas across crons that
       declared smaller toolsets, costing ~$3-8/day in schema overhead and
       blast-radius risk if the agent picked an unexpected tool.

    _DEFAULT_OFF_TOOLSETS ({moa, homeassistant, rl}) are removed by
    ``_get_platform_tools`` for unconfigured platforms, so fresh installs
    get cron WITHOUT ``moa`` by default (issue reported by Norbert —
    surprise $4.63 run).
    """
    per_job = job.get("enabled_toolsets")
    if per_job:
        return per_job
    # T-LEAK-FAIL-CLOSED 2026-05-08 (Tiffany ROOT 5 P0): legacy `toolsets` field
    # fallback — closes the gap where the 2026-05-05 toolset-rename migration
    # left some jobs with neither field. Without this, AIAgent loaded ALL 132
    # tools (verified: 5/4 finnick-queue-qa session — 9 MCP servers leaked).
    legacy = job.get("toolsets")
    if legacy:
        return legacy
    try:
        from hermes_cli.tools_config import _get_platform_tools  # lazy: avoid heavy import at cron module load
        return sorted(_get_platform_tools(cfg or {}, "cron"))
    except Exception as exc:
        # T-LEAK-FAIL-CLOSED 2026-05-08: was `return None` (fail-OPEN -> load all
        # tools). Now `return []` (fail-CLOSED -> no tools, clear failure mode).
        # ERROR not WARN so a regression pages instead of self-healing silently.
        logger.error(
            "Cron toolset resolution failed for job %s, returning [] (fail-closed): %s",
            job.get("id", "?"),
            exc,
        )
        return []

# Valid delivery platforms — used to validate user-supplied platform names
# in cron delivery targets, preventing env var enumeration via crafted names.
_KNOWN_DELIVERY_PLATFORMS = frozenset({
    "telegram", "discord", "slack", "whatsapp", "signal",
    "matrix", "mattermost", "homeassistant", "dingtalk", "feishu",
    "wecom", "wecom_callback", "weixin", "sms", "email", "webhook", "bluebubbles",
    "qqbot", "yuanbao",
})

# Platforms that support a configured cron/notification home target, mapped to
# the environment variable used by gateway setup/runtime config.
_HOME_TARGET_ENV_VARS = {
    "matrix": "MATRIX_HOME_ROOM",
    "telegram": "TELEGRAM_HOME_CHANNEL",
    "discord": "DISCORD_HOME_CHANNEL",
    "slack": "SLACK_HOME_CHANNEL",
    "signal": "SIGNAL_HOME_CHANNEL",
    "mattermost": "MATTERMOST_HOME_CHANNEL",
    "sms": "SMS_HOME_CHANNEL",
    "email": "EMAIL_HOME_ADDRESS",
    "dingtalk": "DINGTALK_HOME_CHANNEL",
    "feishu": "FEISHU_HOME_CHANNEL",
    "wecom": "WECOM_HOME_CHANNEL",
    "weixin": "WEIXIN_HOME_CHANNEL",
    "bluebubbles": "BLUEBUBBLES_HOME_CHANNEL",
    "qqbot": "QQBOT_HOME_CHANNEL",
}

# Legacy env var names kept for back-compat.  Each entry is the current
# primary env var → the previous name.  _get_home_target_chat_id falls
# back to the legacy name if the primary is unset, so users who set the
# old name before the rename keep working until they migrate.
_LEGACY_HOME_TARGET_ENV_VARS = {
    "QQBOT_HOME_CHANNEL": "QQ_HOME_CHANNEL",
}

from cron.jobs import get_due_jobs, mark_job_run, save_job_output, advance_next_run

# Sentinel: when a cron agent has nothing new to report, it can start its
# response with this marker to suppress delivery.  Output is still saved
# locally for audit.
SILENT_MARKER = "[SILENT]"

# Resolve Hermes home directory (respects HERMES_HOME override)
_hermes_home = get_hermes_home()

# File-based lock prevents concurrent ticks from gateway + daemon + systemd timer
_LOCK_DIR = _hermes_home / "cron"
_LOCK_FILE = _LOCK_DIR / ".tick.lock"


def _resolve_origin(job: dict) -> Optional[dict]:
    """Extract origin info from a job, preserving any extra routing metadata."""
    origin = job.get("origin")
    if not origin:
        return None
    platform = origin.get("platform")
    chat_id = origin.get("chat_id")
    if platform and chat_id:
        return origin
    return None


def _get_home_target_chat_id(platform_name: str) -> str:
    """Return the configured home target chat/room ID for a delivery platform."""
    env_var = _HOME_TARGET_ENV_VARS.get(platform_name.lower())
    if not env_var:
        return ""
    value = os.getenv(env_var, "")
    if not value:
        legacy = _LEGACY_HOME_TARGET_ENV_VARS.get(env_var)
        if legacy:
            value = os.getenv(legacy, "")
    return value


def _resolve_single_delivery_target(job: dict, deliver_value: str) -> Optional[dict]:
    """Resolve one concrete auto-delivery target for a cron job."""

    origin = _resolve_origin(job)

    if deliver_value == "local":
        return None

    if deliver_value == "origin":
        if origin:
            return {
                "platform": origin["platform"],
                "chat_id": str(origin["chat_id"]),
                "thread_id": origin.get("thread_id"),
            }
        # Origin missing (e.g. job created via API/script) — try each
        # platform's home channel as a fallback instead of silently dropping.
        for platform_name in _HOME_TARGET_ENV_VARS:
            chat_id = _get_home_target_chat_id(platform_name)
            if chat_id:
                logger.info(
                    "Job '%s' has deliver=origin but no origin; falling back to %s home channel",
                    job.get("name", job.get("id", "?")),
                    platform_name,
                )
                return {
                    "platform": platform_name,
                    "chat_id": chat_id,
                    "thread_id": None,
                }
        return None

    if ":" in deliver_value:
        platform_name, rest = deliver_value.split(":", 1)
        platform_key = platform_name.lower()

        from tools.send_message_tool import _parse_target_ref

        parsed_chat_id, parsed_thread_id, is_explicit = _parse_target_ref(platform_key, rest)
        if is_explicit:
            chat_id, thread_id = parsed_chat_id, parsed_thread_id
        else:
            chat_id, thread_id = rest, None

        # Resolve human-friendly labels like "Alice (dm)" to real IDs.
        try:
            from gateway.channel_directory import resolve_channel_name
            resolved = resolve_channel_name(platform_key, chat_id)
            if resolved:
                parsed_chat_id, parsed_thread_id, resolved_is_explicit = _parse_target_ref(platform_key, resolved)
                if resolved_is_explicit:
                    chat_id = parsed_chat_id
                    if parsed_thread_id is not None:
                        thread_id = parsed_thread_id
                else:
                    chat_id = resolved
        except Exception:
            pass

        return {
            "platform": platform_name,
            "chat_id": chat_id,
            "thread_id": thread_id,
        }

    platform_name = deliver_value
    if origin and origin.get("platform") == platform_name:
        return {
            "platform": platform_name,
            "chat_id": str(origin["chat_id"]),
            "thread_id": origin.get("thread_id"),
        }

    if platform_name.lower() not in _KNOWN_DELIVERY_PLATFORMS:
        return None
    chat_id = _get_home_target_chat_id(platform_name)
    if not chat_id:
        return None

    return {
        "platform": platform_name,
        "chat_id": chat_id,
        "thread_id": None,
    }


def _normalize_deliver_value(deliver) -> str:
    """Normalize a stored/submitted ``deliver`` value to its canonical string form.

    The contract is that ``deliver`` is a string (``"local"``, ``"origin"``,
    ``"telegram"``, ``"telegram:-1001:17"``, or comma-separated combinations).
    Historically some callers — MCP clients passing an array, direct edits of
    ``jobs.json``, or stale code paths — have stored a list/tuple like
    ``["telegram"]``.  ``str(["telegram"])`` would serialize to the literal
    string ``"['telegram']"``, which is not a known platform and fails
    resolution silently.  Flatten lists/tuples into a comma-separated string
    so both forms work.  Returns ``"local"`` for anything falsy.
    """
    if deliver is None or deliver == "":
        return "local"
    if isinstance(deliver, (list, tuple)):
        parts = [str(p).strip() for p in deliver if str(p).strip()]
        return ",".join(parts) if parts else "local"
    return str(deliver)


def _resolve_delivery_targets(job: dict) -> List[dict]:
    """Resolve all concrete auto-delivery targets for a cron job (supports comma-separated deliver)."""
    deliver = _normalize_deliver_value(job.get("deliver", "local"))
    if deliver == "local":
        return []
    parts = [p.strip() for p in deliver.split(",") if p.strip()]
    seen = set()
    targets = []
    for part in parts:
        target = _resolve_single_delivery_target(job, part)
        if target:
            key = (target["platform"].lower(), str(target["chat_id"]), target.get("thread_id"))
            if key not in seen:
                seen.add(key)
                targets.append(target)
    return targets


def _resolve_delivery_target(job: dict) -> Optional[dict]:
    """Resolve the concrete auto-delivery target for a cron job, if any."""
    targets = _resolve_delivery_targets(job)
    return targets[0] if targets else None


# Media extension sets — keep in sync with gateway/platforms/base.py:_process_message_background
_AUDIO_EXTS = frozenset({'.ogg', '.opus', '.mp3', '.wav', '.m4a'})
_VIDEO_EXTS = frozenset({'.mp4', '.mov', '.avi', '.mkv', '.webm', '.3gp'})
_IMAGE_EXTS = frozenset({'.jpg', '.jpeg', '.png', '.webp', '.gif'})


def _send_media_via_adapter(adapter, chat_id: str, media_files: list, metadata: dict | None, loop, job: dict) -> None:
    """Send extracted MEDIA files as native platform attachments via a live adapter.

    Routes each file to the appropriate adapter method (send_voice, send_image_file,
    send_video, send_document) based on file extension — mirroring the routing logic
    in ``BasePlatformAdapter._process_message_background``.
    """
    from pathlib import Path

    for media_path, _is_voice in media_files:
        try:
            ext = Path(media_path).suffix.lower()
            if ext in _AUDIO_EXTS:
                coro = adapter.send_voice(chat_id=chat_id, audio_path=media_path, metadata=metadata)
            elif ext in _VIDEO_EXTS:
                coro = adapter.send_video(chat_id=chat_id, video_path=media_path, metadata=metadata)
            elif ext in _IMAGE_EXTS:
                coro = adapter.send_image_file(chat_id=chat_id, image_path=media_path, metadata=metadata)
            else:
                coro = adapter.send_document(chat_id=chat_id, file_path=media_path, metadata=metadata)

            future = asyncio.run_coroutine_threadsafe(coro, loop)
            try:
                result = future.result(timeout=30)
            except TimeoutError:
                future.cancel()
                raise
            if result and not getattr(result, "success", True):
                logger.warning(
                    "Job '%s': media send failed for %s: %s",
                    job.get("id", "?"), media_path, getattr(result, "error", "unknown"),
                )
        except Exception as e:
            logger.warning("Job '%s': failed to send media %s: %s", job.get("id", "?"), media_path, e)


def _deliver_result(job: dict, content: str, adapters=None, loop=None) -> Optional[str]:
    """
    Deliver job output to the configured target(s) (origin chat, specific platform, etc.).

    When ``adapters`` and ``loop`` are provided (gateway is running), tries to
    use the live adapter first — this supports E2EE rooms (e.g. Matrix) where
    the standalone HTTP path cannot encrypt.  Falls back to standalone send if
    the adapter path fails or is unavailable.

    Returns None on success, or an error string on failure.
    """
    targets = _resolve_delivery_targets(job)
    if not targets:
        if job.get("deliver", "local") != "local":
            msg = f"no delivery target resolved for deliver={job.get('deliver', 'local')}"
            logger.warning("Job '%s': %s", job["id"], msg)
            return msg
        return None  # local-only jobs don't deliver — not a failure

    from tools.send_message_tool import _send_to_platform
    from gateway.config import load_gateway_config, Platform

    platform_map = {
        "telegram": Platform.TELEGRAM,
        "discord": Platform.DISCORD,
        "slack": Platform.SLACK,
        "whatsapp": Platform.WHATSAPP,
        "signal": Platform.SIGNAL,
        "matrix": Platform.MATRIX,
        "mattermost": Platform.MATTERMOST,
        "homeassistant": Platform.HOMEASSISTANT,
        "dingtalk": Platform.DINGTALK,
        "feishu": Platform.FEISHU,
        "wecom": Platform.WECOM,
        "wecom_callback": Platform.WECOM_CALLBACK,
        "weixin": Platform.WEIXIN,
        "email": Platform.EMAIL,
        "sms": Platform.SMS,
        "bluebubbles": Platform.BLUEBUBBLES,
        "qqbot": Platform.QQBOT,
        "yuanbao": Platform.YUANBAO,
    }

    # Optionally wrap the content with a header/footer so the user knows this
    # is a cron delivery.  Wrapping is on by default; set cron.wrap_response: false
    # in config.yaml for clean output.
    wrap_response = True
    try:
        user_cfg = load_config()
        wrap_response = user_cfg.get("cron", {}).get("wrap_response", True)
    except Exception:
        pass

    if wrap_response:
        task_name = job.get("name", job["id"])
        job_id = job.get("id", "")
        delivery_content = (
            f"Cronjob Response: {task_name}\n"
            f"(job_id: {job_id})\n"
            f"-------------\n\n"
            f"{content}\n\n"
            f"To stop or manage this job, send me a new message (e.g. \"stop reminder {task_name}\")."
        )
    else:
        delivery_content = content

    # Extract MEDIA: tags so attachments are forwarded as files, not raw text
    from gateway.platforms.base import BasePlatformAdapter
    media_files, cleaned_delivery_content = BasePlatformAdapter.extract_media(delivery_content)

    try:
        config = load_gateway_config()
    except Exception as e:
        msg = f"failed to load gateway config: {e}"
        logger.error("Job '%s': %s", job["id"], msg)
        return msg

    delivery_errors = []

    for target in targets:
        platform_name = target["platform"]
        chat_id = target["chat_id"]
        thread_id = target.get("thread_id")

        # Diagnostic: log thread_id for topic-aware delivery debugging
        origin = job.get("origin") or {}
        origin_thread = origin.get("thread_id")
        if origin_thread and not thread_id:
            logger.warning(
                "Job '%s': origin has thread_id=%s but delivery target lost it "
                "(deliver=%s, target=%s)",
                job["id"], origin_thread, job.get("deliver", "local"), target,
            )
        elif thread_id:
            logger.debug(
                "Job '%s': delivering to %s:%s thread_id=%s",
                job["id"], platform_name, chat_id, thread_id,
            )

        platform = platform_map.get(platform_name.lower())
        if not platform:
            msg = f"unknown platform '{platform_name}'"
            logger.warning("Job '%s': %s", job["id"], msg)
            delivery_errors.append(msg)
            continue

        # Prefer the live adapter when the gateway is running — this supports E2EE
        # rooms (e.g. Matrix) where the standalone HTTP path cannot encrypt.
        runtime_adapter = (adapters or {}).get(platform)
        delivered = False
        if runtime_adapter is not None and loop is not None and getattr(loop, "is_running", lambda: False)():
            send_metadata = {"thread_id": thread_id} if thread_id else None
            try:
                # Send cleaned text (MEDIA tags stripped) — not the raw content
                text_to_send = cleaned_delivery_content.strip()
                adapter_ok = True
                if text_to_send:
                    future = asyncio.run_coroutine_threadsafe(
                        runtime_adapter.send(chat_id, text_to_send, metadata=send_metadata),
                        loop,
                    )
                    try:
                        send_result = future.result(timeout=60)
                    except TimeoutError:
                        future.cancel()
                        raise
                    if send_result and not getattr(send_result, "success", True):
                        err = getattr(send_result, "error", "unknown")
                        logger.warning(
                            "Job '%s': live adapter send to %s:%s failed (%s), falling back to standalone",
                            job["id"], platform_name, chat_id, err,
                        )
                        adapter_ok = False  # fall through to standalone path

                # Send extracted media files as native attachments via the live adapter
                if adapter_ok and media_files:
                    _send_media_via_adapter(runtime_adapter, chat_id, media_files, send_metadata, loop, job)

                if adapter_ok:
                    logger.info("Job '%s': delivered to %s:%s via live adapter", job["id"], platform_name, chat_id)
                    delivered = True
            except Exception as e:
                logger.warning(
                    "Job '%s': live adapter delivery to %s:%s failed (%s), falling back to standalone",
                    job["id"], platform_name, chat_id, e,
                )

        if not delivered:
            pconfig = config.platforms.get(platform)
            if not pconfig or not pconfig.enabled:
                msg = f"platform '{platform_name}' not configured/enabled"
                logger.warning("Job '%s': %s", job["id"], msg)
                delivery_errors.append(msg)
                continue

            # Standalone path: run the async send in a fresh event loop (safe from any thread)
            coro = _send_to_platform(platform, pconfig, chat_id, cleaned_delivery_content, thread_id=thread_id, media_files=media_files)
            try:
                result = asyncio.run(coro)
            except RuntimeError:
                # asyncio.run() checks for a running loop before awaiting the coroutine;
                # when it raises, the original coro was never started — close it to
                # prevent "coroutine was never awaited" RuntimeWarning, then retry in a
                # fresh thread that has no running loop.
                coro.close()
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future = pool.submit(asyncio.run, _send_to_platform(platform, pconfig, chat_id, cleaned_delivery_content, thread_id=thread_id, media_files=media_files))
                    result = future.result(timeout=30)
            except Exception as e:
                msg = f"delivery to {platform_name}:{chat_id} failed: {e}"
                logger.error("Job '%s': %s", job["id"], msg)
                delivery_errors.append(msg)
                continue

            if result and result.get("error"):
                msg = f"delivery error: {result['error']}"
                logger.error("Job '%s': %s", job["id"], msg)
                delivery_errors.append(msg)
                continue

            logger.info("Job '%s': delivered to %s:%s", job["id"], platform_name, chat_id)

    if delivery_errors:
        return "; ".join(delivery_errors)
    return None


_DEFAULT_SCRIPT_TIMEOUT = 120  # seconds
# Backward-compatible module override used by tests and emergency monkeypatches.
_SCRIPT_TIMEOUT = _DEFAULT_SCRIPT_TIMEOUT


def _get_script_timeout() -> int:
    """Resolve cron pre-run script timeout from module/env/config with a safe default."""
    if _SCRIPT_TIMEOUT != _DEFAULT_SCRIPT_TIMEOUT:
        try:
            timeout = int(float(_SCRIPT_TIMEOUT))
            if timeout > 0:
                return timeout
        except Exception:
            logger.warning("Invalid patched _SCRIPT_TIMEOUT=%r; using env/config/default", _SCRIPT_TIMEOUT)

    env_value = os.getenv("HERMES_CRON_SCRIPT_TIMEOUT", "").strip()
    if env_value:
        try:
            timeout = int(float(env_value))
            if timeout > 0:
                return timeout
        except Exception:
            logger.warning("Invalid HERMES_CRON_SCRIPT_TIMEOUT=%r; using config/default", env_value)

    try:
        cfg = load_config() or {}
        cron_cfg = cfg.get("cron", {}) if isinstance(cfg, dict) else {}
        configured = cron_cfg.get("script_timeout_seconds")
        if configured is not None:
            timeout = int(float(configured))
            if timeout > 0:
                return timeout
    except Exception as exc:
        logger.debug("Failed to load cron script timeout from config: %s", exc)

    return _DEFAULT_SCRIPT_TIMEOUT


def _run_job_script(script_path: str) -> tuple[bool, str]:
    """Execute a cron job's data-collection script and capture its output.

    Scripts must reside within HERMES_HOME/scripts/.  Both relative and
    absolute paths are resolved and validated against this directory to
    prevent arbitrary script execution via path traversal or absolute
    path injection.

    Args:
        script_path: Path to a Python script.  Relative paths are resolved
            against HERMES_HOME/scripts/.  Absolute and ~-prefixed paths
            are also validated to ensure they stay within the scripts dir.

    Returns:
        (success, output) — on failure *output* contains the error message so the
        LLM can report the problem to the user.
    """
    from hermes_constants import get_hermes_home

    scripts_dir = get_hermes_home() / "scripts"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    scripts_dir_resolved = scripts_dir.resolve()

    raw = Path(script_path).expanduser()
    if raw.is_absolute():
        path = raw.resolve()
    else:
        path = (scripts_dir / raw).resolve()

    # Guard against path traversal, absolute path injection, and symlink
    # escape — scripts MUST reside within HERMES_HOME/scripts/.
    try:
        path.relative_to(scripts_dir_resolved)
    except ValueError:
        return False, (
            f"Blocked: script path resolves outside the scripts directory "
            f"({scripts_dir_resolved}): {script_path!r}"
        )

    if not path.exists():
        return False, f"Script not found: {path}"
    if not path.is_file():
        return False, f"Script path is not a file: {path}"

    script_timeout = _get_script_timeout()

    try:
        result = subprocess.run(
            [sys.executable, str(path)],
            capture_output=True,
            text=True,
            timeout=script_timeout,
            cwd=str(path.parent),
        )
        stdout = (result.stdout or "").strip()
        stderr = (result.stderr or "").strip()

        # Redact secrets from both stdout and stderr before any return path.
        try:
            from agent.redact import redact_sensitive_text
            stdout = redact_sensitive_text(stdout)
            stderr = redact_sensitive_text(stderr)
        except Exception:
            pass

        if result.returncode != 0:
            parts = [f"Script exited with code {result.returncode}"]
            if stderr:
                parts.append(f"stderr:\n{stderr}")
            if stdout:
                parts.append(f"stdout:\n{stdout}")
            return False, "\n".join(parts)

        return True, stdout

    except subprocess.TimeoutExpired:
        return False, f"Script timed out after {script_timeout}s: {path}"
    except Exception as exc:
        return False, f"Script execution failed: {exc}"


def _parse_wake_gate(script_output: str) -> bool:
    """Parse the last non-empty stdout line of a cron job's pre-check script
    as a wake gate.

    The convention (ported from nanoclaw #1232): if the last stdout line is
    JSON like ``{"wakeAgent": false}``, the agent is skipped entirely — no
    LLM run, no delivery. Any other output (non-JSON, missing flag, gate
    absent, or ``wakeAgent: true``) means wake the agent normally.

    Returns True if the agent should wake, False to skip.
    """
    if not script_output:
        return True
    stripped_lines = [line for line in script_output.splitlines() if line.strip()]
    if not stripped_lines:
        return True
    last_line = stripped_lines[-1].strip()
    try:
        gate = json.loads(last_line)
    except (json.JSONDecodeError, ValueError):
        return True
    if not isinstance(gate, dict):
        return True
    return gate.get("wakeAgent", True) is not False


def _build_job_prompt(job: dict, prerun_script: Optional[tuple] = None) -> str:
    """Build the effective prompt for a cron job, optionally loading one or more skills first.

    Args:
        job: The cron job dict.
        prerun_script: Optional ``(success, stdout)`` from a script that has
            already been executed by the caller (e.g. for a wake-gate check).
            When provided, the script is not re-executed and the cached
            result is used for prompt injection. When omitted, the script
            (if any) runs inline as before.
    """
    # Tier-3 Phase 2.5 (2026-05-08): try Langfuse Prompts API first; fall back
    # to jobs.json[].prompt on any failure (caches it as last-known-good).
    _job_id = job.get("id") or ""
    _lf_prompt = _fetch_langfuse_prompt(str(_job_id)) if _job_id else None
    if _lf_prompt and _lf_prompt.get("prompt"):
        prompt = _lf_prompt["prompt"]
        _prompt_source = "langfuse"
        _prompt_version = _lf_prompt.get("version")
    else:
        prompt = job.get("prompt", "")
        _prompt_source = "jobs.json"
        _prompt_version = None
    # T-LF-PROMPT-SOURCE-METADATA-GAP scope fix (2026-05-14): stash provenance
    # in ContextVar so run_job's _wave_b_request_overrides block (line ~1247)
    # can read it — pre-fix the locals died with this function's stack frame,
    # NameError was swallowed, prompt_source tag never landed.
    try:
        _PROMPT_PROVENANCE_CTX.set({
            "prompt_source": _prompt_source,
            "prompt_version": _prompt_version,
            "lf_prompt": _lf_prompt,
        })
    except Exception as _prov_err:
        # Fail-open: provenance write must never block cron fire
        logger.warning("prompt_provenance_ctx.set_failed cron=%s err=%s", _job_id, _prov_err)
    # T-LF-VARIABLE-COMPILE-V1 (2026-05-13): substitute {{var}} placeholders
    # No-op if prompt has no {{var}} patterns. Missing vars left as literal
    # {{name}} + warning logged. Universal vars (today_date, cron_id, etc.)
    # auto-injected; per-cron vars come from jobs.json[].compile_vars.
    try:
        prompt, _missing_vars = _compile_prompt_vars(prompt, job)
        if _missing_vars:
            _prompt_source = f"{_prompt_source}+compile_missing"  # surface in tag
    except Exception as _comp_err:
        # Fail-open: compile failure must not block cron fire. Original prompt
        # passes through unsubstituted.
        logger.warning("langfuse-prompt.compile_failed cron=%s err=%s", _job_id, _comp_err)
    skills = job.get("skills")

    # Run data-collection script if configured, inject output as context.
    script_path = job.get("script")
    if script_path:
        if prerun_script is not None:
            success, script_output = prerun_script
        else:
            success, script_output = _run_job_script(script_path)
        if success:
            if script_output:
                prompt = (
                    "## Script Output\n"
                    "The following data was collected by a pre-run script. "
                    "Use it as context for your analysis.\n\n"
                    f"```\n{script_output}\n```\n\n"
                    f"{prompt}"
                )
            else:
                prompt = (
                    "[Script ran successfully but produced no output.]\n\n"
                    f"{prompt}"
                )
        else:
            prompt = (
                "## Script Error\n"
                "The data-collection script failed. Report this to the user.\n\n"
                f"```\n{script_output}\n```\n\n"
                f"{prompt}"
            )

    # Inject output from referenced cron jobs as context.
    context_from = job.get("context_from")
    if context_from:
        from cron.jobs import OUTPUT_DIR
        if isinstance(context_from, str):
            context_from = [context_from]
        for source_job_id in context_from:
            # Guard against path traversal — valid job IDs are 12-char hex strings
            if not source_job_id or not all(c in "0123456789abcdef" for c in source_job_id):
                logger.warning("context_from: skipping invalid job_id %r", source_job_id)
                continue
            try:
                job_output_dir = OUTPUT_DIR / source_job_id
                if not job_output_dir.exists():
                    continue  # silent skip — no output yet
                output_files = sorted(
                    job_output_dir.glob("*.md"),
                    key=lambda f: f.stat().st_mtime,
                    reverse=True,
                )
                if not output_files:
                    continue  # silent skip — no output yet
                latest_output = output_files[0].read_text(encoding="utf-8").strip()
                # Truncate to 8K characters to avoid prompt bloat
                _MAX_CONTEXT_CHARS = 8000
                if len(latest_output) > _MAX_CONTEXT_CHARS:
                    latest_output = latest_output[:_MAX_CONTEXT_CHARS] + "\n\n[... output truncated ...]"
                if latest_output:
                    prompt = (
                        f"## Output from job '{source_job_id}'\n"
                        "The following is the most recent output from a preceding "
                        "cron job. Use it as context for your analysis.\n\n"
                        f"```\n{latest_output}\n```\n\n"
                        f"{prompt}"
                    )
                else:
                    continue  # silent skip — empty output
            except (OSError, PermissionError) as e:
                logger.warning("context_from: failed to read output for job %r: %s", source_job_id, e)
                # silent skip — do not pollute the prompt with error messages

    # Always prepend cron execution guidance so the agent knows how
    # delivery works and can suppress delivery when appropriate.
    cron_hint = (
        "[IMPORTANT: You are running as a scheduled cron job. "
        "DELIVERY: Your final response will be automatically delivered "
        "to the user — do NOT use send_message or try to deliver "
        "the output yourself. Just produce your report/output as your "
        "final response and the system handles the rest. "
        "SILENT: If there is genuinely nothing new to report, respond "
        "with exactly \"[SILENT]\" (nothing else) to suppress delivery. "
        "Never combine [SILENT] with content — either report your "
        "findings normally, or say [SILENT] and nothing more.]\n\n"
    )
    prompt = cron_hint + prompt
    if skills is None:
        legacy = job.get("skill")
        skills = [legacy] if legacy else []

    skill_names = [str(name).strip() for name in skills if str(name).strip()]
    if not skill_names:
        return prompt

    from tools.skills_tool import skill_view

    parts = []
    skipped: list[str] = []
    for skill_name in skill_names:
        loaded = json.loads(skill_view(skill_name))
        if not loaded.get("success"):
            error = loaded.get("error") or f"Failed to load skill '{skill_name}'"
            logger.warning("Cron job '%s': skill not found, skipping — %s", job.get("name", job.get("id")), error)
            skipped.append(skill_name)
            continue

        content = str(loaded.get("content") or "").strip()
        if parts:
            parts.append("")
        parts.extend(
            [
                f'[IMPORTANT: The user has invoked the "{skill_name}" skill, indicating they want you to follow its instructions. The full skill content is loaded below.]',
                "",
                content,
            ]
        )

    if skipped:
        notice = (
            f"[IMPORTANT: The following skill(s) were listed for this job but could not be found "
            f"and were skipped: {', '.join(skipped)}. "
            f"Start your response with a brief notice so the user is aware, e.g.: "
            f"'⚠️ Skill(s) not found and skipped: {', '.join(skipped)}']"
        )
        parts.insert(0, notice)

    if prompt:
        # Path 4 (2026-05-13) — STATIC_PREFIX_END_SENTINEL marks the cache_control
        # boundary for crons in CACHE_ELIGIBLE_CRONS. Non-cache crons strip it
        # before LLM call in _maybe_strip_sentinel(). Sentinel is unique enough
        # that user content collision is cryptographically negligible.
        parts.append(STATIC_PREFIX_END_SENTINEL)
        parts.extend(["", f"The user has provided the following instruction alongside the skill invocation: {prompt}"])
    return "\n".join(parts)


def run_job(job: dict) -> tuple[bool, str, str, Optional[str]]:
    """
    Execute a single cron job.
    
    Returns:
        Tuple of (success, full_output_doc, final_response, error_message)
    """
    from run_agent import AIAgent
    
    # Initialize SQLite session store so cron job messages are persisted
    # and discoverable via session_search (same pattern as gateway/run.py).
    _session_db = None
    try:
        from hermes_state import SessionDB
        _session_db = SessionDB()
    except Exception as e:
        logger.debug("Job '%s': SQLite session store not available: %s", job.get("id", "?"), e)
    
    job_id = job["id"]
    job_name = job["name"]

    # Wake-gate: if this job has a pre-check script, run it BEFORE building
    # the prompt so a ``{"wakeAgent": false}`` response can short-circuit
    # the whole agent run. We pass the result into _build_job_prompt so
    # the script is only executed once.
    prerun_script = None
    script_path = job.get("script")
    if script_path:
        prerun_script = _run_job_script(script_path)
        _ran_ok, _script_output = prerun_script
        if _ran_ok and not _parse_wake_gate(_script_output):
            logger.info(
                "Job '%s' (ID: %s): wakeAgent=false, skipping agent run",
                job_name, job_id,
            )
            silent_doc = (
                f"# Cron Job: {job_name}\n\n"
                f"**Job ID:** {job_id}\n"
                f"**Run Time:** {_hermes_now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
                "Script gate returned `wakeAgent=false` — agent skipped.\n"
            )
            return True, silent_doc, SILENT_MARKER, None

    # Path 4 (2026-05-13): strip sentinel for non-cache crons.
    # When CACHE_ELIGIBLE_CRONS is empty, this is the only consumer.
    # Future: switch to build_prompt_for_cron() dispatcher for cache_aware support.
    prompt = _maybe_strip_sentinel(_build_job_prompt(job, prerun_script=prerun_script))
    origin = _resolve_origin(job)
    _cron_session_id = f"cron_{job_id}_{_hermes_now().strftime('%Y%m%d_%H%M%S')}"

    logger.info("Running job '%s' (ID: %s)", job_name, job_id)
    logger.info("Prompt: %s", prompt[:100])

    agent = None

    # Mark this as a cron session so the approval system can apply cron_mode.
    # This env var is process-wide and persists for the lifetime of the
    # scheduler process — every job this process runs is a cron job.
    os.environ["HERMES_CRON_SESSION"] = "1"

    # Use ContextVars for per-job session/delivery state so parallel jobs
    # don't clobber each other's targets (os.environ is process-global).
    from gateway.session_context import set_session_vars, clear_session_vars, _VAR_MAP

    _ctx_tokens = set_session_vars(
        platform=origin["platform"] if origin else "",
        chat_id=str(origin["chat_id"]) if origin else "",
        chat_name=origin.get("chat_name", "") if origin else "",
    )

    # Per-job working directory.  When set (and validated at create/update
    # time), we point TERMINAL_CWD at it so:
    #   - build_context_files_prompt() picks up AGENTS.md / CLAUDE.md /
    #     .cursorrules from the job's project dir, AND
    #   - the terminal, file, and code-exec tools run commands from there.
    #
    # tick() serializes workdir-jobs outside the parallel pool, so mutating
    # os.environ["TERMINAL_CWD"] here is safe for those jobs.  For workdir-less
    # jobs we leave TERMINAL_CWD untouched — preserves the original behaviour
    # (skip_context_files=True, tools use whatever cwd the scheduler has).
    _job_workdir = (job.get("workdir") or "").strip() or None
    if _job_workdir and not Path(_job_workdir).is_dir():
        # Directory was removed between create-time validation and now.  Log
        # and drop back to old behaviour rather than crashing the job.
        logger.warning(
            "Job '%s': configured workdir %r no longer exists — running without it",
            job_id, _job_workdir,
        )
        _job_workdir = None
    _prior_terminal_cwd = os.environ.get("TERMINAL_CWD", "_UNSET_")
    if _job_workdir:
        os.environ["TERMINAL_CWD"] = _job_workdir
        logger.info("Job '%s': using workdir %s", job_id, _job_workdir)

    try:
        # Re-read .env and config.yaml fresh every run so provider/key
        # changes take effect without a gateway restart.
        from dotenv import load_dotenv
        try:
            load_dotenv(str(_hermes_home / ".env"), override=True, encoding="utf-8")
        except UnicodeDecodeError:
            load_dotenv(str(_hermes_home / ".env"), override=True, encoding="latin-1")

        delivery_target = _resolve_delivery_target(job)
        if delivery_target:
            _VAR_MAP["HERMES_CRON_AUTO_DELIVER_PLATFORM"].set(delivery_target["platform"])
            _VAR_MAP["HERMES_CRON_AUTO_DELIVER_CHAT_ID"].set(str(delivery_target["chat_id"]))
            if delivery_target.get("thread_id") is not None:
                _VAR_MAP["HERMES_CRON_AUTO_DELIVER_THREAD_ID"].set(str(delivery_target["thread_id"]))

        model = job.get("model") or os.getenv("HERMES_MODEL") or ""

        # Load config.yaml for model, reasoning, prefill, toolsets, provider routing
        _cfg = {}
        try:
            import yaml
            _cfg_path = str(_hermes_home / "config.yaml")
            if os.path.exists(_cfg_path):
                with open(_cfg_path) as _f:
                    _cfg = yaml.safe_load(_f) or {}
                _model_cfg = _cfg.get("model", {})
                if not job.get("model"):
                    if isinstance(_model_cfg, str):
                        model = _model_cfg
                    elif isinstance(_model_cfg, dict):
                        model = _model_cfg.get("default", model)
        except Exception as e:
            logger.warning("Job '%s': failed to load config.yaml, using defaults: %s", job_id, e)

        # Apply IPv4 preference if configured.
        try:
            from hermes_constants import apply_ipv4_preference
            _net_cfg = _cfg.get("network", {})
            if isinstance(_net_cfg, dict) and _net_cfg.get("force_ipv4"):
                apply_ipv4_preference(force=True)
        except Exception:
            pass

        # Reasoning config from config.yaml
        from hermes_constants import parse_reasoning_effort
        effort = str(_cfg.get("agent", {}).get("reasoning_effort", "")).strip()
        reasoning_config = parse_reasoning_effort(effort)

        # Prefill messages from env or config.yaml
        prefill_messages = None
        prefill_file = os.getenv("HERMES_PREFILL_MESSAGES_FILE", "") or _cfg.get("prefill_messages_file", "")
        if prefill_file:
            pfpath = Path(prefill_file).expanduser()
            if not pfpath.is_absolute():
                pfpath = _hermes_home / pfpath
            if pfpath.exists():
                try:
                    with open(pfpath, "r", encoding="utf-8") as _pf:
                        prefill_messages = json.load(_pf)
                    if not isinstance(prefill_messages, list):
                        prefill_messages = None
                except Exception as e:
                    logger.warning("Job '%s': failed to parse prefill messages file '%s': %s", job_id, pfpath, e)
                    prefill_messages = None

        # Max iterations
        max_iterations = _cfg.get("agent", {}).get("max_turns") or _cfg.get("max_turns") or 90

        # Provider routing
        pr = _cfg.get("provider_routing", {})

        from hermes_cli.runtime_provider import (
            resolve_runtime_provider,
            format_runtime_provider_error,
        )
        from hermes_cli.auth import AuthError
        try:
            runtime_kwargs = {
                "requested": job.get("provider") or os.getenv("HERMES_INFERENCE_PROVIDER"),
            }
            # Phase 3 (2026-04-30, claude-cowork): cron LLM base_url default override.
            # When HERMES_CRON_LLM_BASE_URL is set, cron traffic flows through that endpoint
            # (canonically E20 conductor at http://127.0.0.1:8020/v1) for cost attribution +
            # observability. job.base_url overrides env; env overrides runtime default.
            _cron_base_default = os.getenv("HERMES_CRON_LLM_BASE_URL")
            if job.get("base_url"):
                runtime_kwargs["explicit_base_url"] = job.get("base_url")
            elif _cron_base_default:
                runtime_kwargs["explicit_base_url"] = _cron_base_default
            runtime = resolve_runtime_provider(**runtime_kwargs)
        except AuthError as auth_exc:
            # Primary provider auth failed — try fallback chain before giving up.
            logger.warning("Job '%s': primary auth failed (%s), trying fallback", job_id, auth_exc)
            fb = _cfg.get("fallback_providers") or _cfg.get("fallback_model")
            fb_list = (fb if isinstance(fb, list) else [fb]) if fb else []
            runtime = None
            for entry in fb_list:
                if not isinstance(entry, dict):
                    continue
                try:
                    fb_kwargs = {"requested": entry.get("provider")}
                    if entry.get("base_url"):
                        fb_kwargs["explicit_base_url"] = entry["base_url"]
                    if entry.get("api_key"):
                        fb_kwargs["explicit_api_key"] = entry["api_key"]
                    runtime = resolve_runtime_provider(**fb_kwargs)
                    logger.info("Job '%s': fallback resolved to %s", job_id, runtime.get("provider"))
                    break
                except Exception as fb_exc:
                    logger.debug("Job '%s': fallback %s failed: %s", job_id, entry.get("provider"), fb_exc)
            if runtime is None:
                raise RuntimeError(format_runtime_provider_error(auth_exc)) from auth_exc
        except Exception as exc:
            message = format_runtime_provider_error(exc)
            raise RuntimeError(message) from exc

        fallback_model = _cfg.get("fallback_providers") or _cfg.get("fallback_model") or None
        credential_pool = None
        runtime_provider = str(runtime.get("provider") or "").strip().lower()
        if runtime_provider:
            try:
                from agent.credential_pool import load_pool
                pool = load_pool(runtime_provider)
                if pool.has_credentials():
                    credential_pool = pool
                    logger.info(
                        "Job '%s': loaded credential pool for provider %s with %d entries",
                        job_id,
                        runtime_provider,
                        len(pool.entries()),
                    )
            except Exception as e:
                logger.debug("Job '%s': failed to load credential pool for %s: %s", job_id, runtime_provider, e)

        # Wave-B (2026-04-30, claude-cowork-cron-meta): cron_id metadata propagation.
        # request_overrides flows through AIAgent._inject_request_metadata into LiteLLM
        # SpendLogs at metadata.spend_logs_metadata.{cron_id, cron_name}. Verified
        # empirically against /v1/chat/completions on 2026-04-30.
        _cron_id_for_meta = job.get("id") or job.get("name") or job_id
        _cron_name_for_meta = job.get("name") or job.get("id") or job_id
        # TASK_TYPE_PROPAGATION_V1 (2026-05-02 Path C of T16 resolution) — forward
        # job.task_type into LLM request metadata so the conductor (currently in
        # bandit_shadow mode) can attribute traces by workload class. When
        # CONDUCTOR_MODE flips to bandit, this enables active routing per the
        # Thompson-sampling bandit (see /opt/openclaw/conductor/bandit.py).
        _task_type_for_meta = job.get("task_type")
        _wave_b_request_overrides = {
            "metadata": {
                "cron_id": str(_cron_id_for_meta) if _cron_id_for_meta is not None else "",
                "cron_name": str(_cron_name_for_meta) if _cron_name_for_meta is not None else "",
            }
        }
        if _task_type_for_meta:
            _wave_b_request_overrides["metadata"]["task_type"] = str(_task_type_for_meta)

        # B-B (#2968 — 2026-05-08): inject cost_estimated for downstream Langfuse
        # tagging. Closes the 12th provenance schema field. Best-effort: fetch
        # via mc_api with 1.5s timeout; on any failure, omit the field rather
        # than block the cron fire.
        _cost_est = _fetch_cost_estimate(str(_cron_id_for_meta)) if _cron_id_for_meta else None
        if _cost_est is not None:
            _wave_b_request_overrides["metadata"]["cost_estimated"] = round(float(_cost_est), 6)

        # Cleanup pass (#14 — 2026-05-08): per-output Langfuse trace_id linkage.
        # Generate UUID4 here, pass to LiteLLM as metadata.trace_id (the Langfuse
        # callback honors this — verified). cron_run_hook later writes this
        # uuid into cron_runs.langfuse_trace_id, which ai_qa_rater reads
        # directly instead of doing the noisy "most recent trace by tag" lookup.
        import uuid as _uuid
        _lf_trace_id = str(_uuid.uuid4())
        _wave_b_request_overrides["metadata"]["trace_id"] = _lf_trace_id

        # Tier-3 Phase 2.5 (2026-05-08) + T-LF-PROMPT-SOURCE-METADATA-GAP scope
        # fix (2026-05-14): prompt provenance read from ContextVar stashed by
        # _build_job_prompt. Pre-fix, _prompt_source / _prompt_version / _lf_prompt
        # were locals to _build_job_prompt; reading them here triggered NameError
        # caught by the broad except → tags never emitted. ContextVar is per-job
        # scoped via _ctx.run() pattern, safe under ThreadPoolExecutor.
        try:
            _prov = _PROMPT_PROVENANCE_CTX.get() or {}
            _ps_val = _prov.get("prompt_source")
            _pv_val = _prov.get("prompt_version")
            _lfp_val = _prov.get("lf_prompt")
            if _ps_val is not None:
                _wave_b_request_overrides["metadata"]["prompt_source"] = str(_ps_val)
            if _pv_val is not None:
                _wave_b_request_overrides["metadata"]["prompt_version"] = int(_pv_val)
            # T-LF-PROMPT-LINK-V1 (2026-05-13): pass full Langfuse prompt object
            # as metadata.prompt → LiteLLM Langfuse callback auto-links trace.
            # NOTE: Langfuse Issue #5751 documents this autolink as broken
            # upstream in LiteLLM v1.x; field is set defensively in case it's
            # fixed in a future bump. No-op if upstream remains broken.
            if _lfp_val is not None:
                _lf_full = _lfp_val.get("_full") if isinstance(_lfp_val, dict) else None
                if isinstance(_lf_full, dict):
                    _wave_b_request_overrides["metadata"]["prompt"] = _lf_full
            # Pop-not-peek: clear ContextVar so a stale entry from a crashed
            # prior run can't attach to the wrong trace.
            _PROMPT_PROVENANCE_CTX.set(None)
        except (ValueError, TypeError) as _prov_read_err:
            logger.warning("prompt_provenance_ctx.read_failed cron=%s err=%s",
                           _cron_id_for_meta, _prov_read_err)
        # PHASE-C-2026-05-09: stash-write block deleted. trace_id is now resolved
        # by cron_run_sweep.py via direct Langfuse lookup post-INSERT (no /tmp files,
        # no */2 cron, no systemd timer). See ADR
        # /opt/openclaw/data/vault/decisions/stash-sweeper-retirement-2026-05-09.md.
        agent = AIAgent(
            model=model,
            api_key=runtime.get("api_key"),
            base_url=runtime.get("base_url"),
            provider=runtime.get("provider"),
            api_mode=runtime.get("api_mode"),
            acp_command=runtime.get("command"),
            acp_args=runtime.get("args"),
            max_iterations=max_iterations,
            reasoning_config=reasoning_config,
            prefill_messages=prefill_messages,
            fallback_model=fallback_model,
            credential_pool=credential_pool,
            request_overrides=_wave_b_request_overrides,
            providers_allowed=pr.get("only"),
            providers_ignored=pr.get("ignore"),
            providers_order=pr.get("order"),
            provider_sort=pr.get("sort"),
            enabled_toolsets=_resolve_cron_enabled_toolsets(job, _cfg),
            disabled_toolsets=["cronjob", "messaging", "clarify"],
            quiet_mode=True,
            # Cron jobs should always inherit the user's SOUL.md identity from
            # HERMES_HOME. When a workdir is configured, also inject project
            # context files (AGENTS.md / CLAUDE.md / .cursorrules) from there.
            # Without a workdir, keep cwd context discovery disabled.
            skip_context_files=not bool(_job_workdir),
            load_soul_identity=True,
            skip_memory=True,  # Cron system prompts would corrupt user representations
            platform="cron",
            session_id=_cron_session_id,
            session_db=_session_db,
        )
        
        # Run the agent with an *inactivity*-based timeout: the job can run
        # for hours if it's actively calling tools / receiving stream tokens,
        # but a hung API call or stuck tool with no activity for the configured
        # duration is caught and killed.  Default 600s (10 min inactivity);
        # override via HERMES_CRON_TIMEOUT env var.  0 = unlimited.
        #
        # Uses the agent's built-in activity tracker (updated by
        # _touch_activity() on every tool call, API call, and stream delta).
        # PER-CRON-TIMEOUT-V1 (2026-05-13): honor job["timeout"] override before env var.
        # Reject ≤0 (would silently disable watchdog), cap at 1800s safety ceiling.
        # Source-of-truth precedence: per-cron > HERMES_CRON_TIMEOUT env > 600s default.
        # See Hermes/adr/ADR-XXX-percron-cron-timeout-2026-05-13.md (pending).
        _per_cron_timeout_raw = job.get("timeout") if isinstance(job, dict) else None
        _per_cron_timeout = None
        if _per_cron_timeout_raw is not None:
            try:
                _v = float(_per_cron_timeout_raw)
                if _v <= 0:
                    logger.warning(
                        "Rejecting per-cron timeout=%r (must be > 0) for job %s; falling through to env/default",
                        _per_cron_timeout_raw, job.get("id"),
                    )
                elif _v > 1800:
                    logger.warning(
                        "Capping per-cron timeout=%r to 1800s safety ceiling for job %s",
                        _per_cron_timeout_raw, job.get("id"),
                    )
                    _per_cron_timeout = 1800.0
                else:
                    _per_cron_timeout = _v
            except (ValueError, TypeError):
                logger.warning(
                    "Invalid per-cron timeout=%r for job %s; falling through to env/default",
                    _per_cron_timeout_raw, job.get("id"),
                )

        _raw_cron_timeout = os.getenv("HERMES_CRON_TIMEOUT", "").strip()
        _timeout_source = "default"
        if _per_cron_timeout is not None:
            _cron_timeout = _per_cron_timeout
            _timeout_source = "per-cron"
        elif _raw_cron_timeout:
            try:
                _cron_timeout = float(_raw_cron_timeout)
                _timeout_source = "env"
            except (ValueError, TypeError):
                logger.warning(
                    "Invalid HERMES_CRON_TIMEOUT=%r; using default 600s",
                    _raw_cron_timeout,
                )
                _cron_timeout = 600.0
                _timeout_source = "default-after-invalid-env"
        else:
            _cron_timeout = 600.0
        logger.info(
            "Cron %s inactivity_timeout=%.1fs (source=%s)",
            job.get("id"), _cron_timeout, _timeout_source,
        )
        _cron_inactivity_limit = _cron_timeout if _cron_timeout > 0 else None
        _POLL_INTERVAL = 5.0
        _cron_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        # Preserve scheduler-scoped ContextVar state (for example skill-declared
        # env passthrough registrations) when the cron run hops into the worker
        # thread used for inactivity timeout monitoring.
        _cron_context = contextvars.copy_context()
        _cron_future = _cron_pool.submit(_cron_context.run, agent.run_conversation, prompt)
        _inactivity_timeout = False
        try:
            if _cron_inactivity_limit is None:
                # Unlimited — just wait for the result.
                result = _cron_future.result()
            else:
                result = None
                while True:
                    done, _ = concurrent.futures.wait(
                        {_cron_future}, timeout=_POLL_INTERVAL,
                    )
                    if done:
                        result = _cron_future.result()
                        break
                    # Agent still running — check inactivity.
                    _idle_secs = 0.0
                    if hasattr(agent, "get_activity_summary"):
                        try:
                            _act = agent.get_activity_summary()
                            _idle_secs = _act.get("seconds_since_activity", 0.0)
                        except Exception:
                            pass
                    if _idle_secs >= _cron_inactivity_limit:
                        _inactivity_timeout = True
                        break
        except Exception:
            _cron_pool.shutdown(wait=False, cancel_futures=True)
            raise
        finally:
            _cron_pool.shutdown(wait=False, cancel_futures=True)

        if _inactivity_timeout:
            # Build diagnostic summary from the agent's activity tracker.
            _activity = {}
            if hasattr(agent, "get_activity_summary"):
                try:
                    _activity = agent.get_activity_summary()
                except Exception:
                    pass
            _last_desc = _activity.get("last_activity_desc", "unknown")
            _secs_ago = _activity.get("seconds_since_activity", 0)
            _cur_tool = _activity.get("current_tool")
            _iter_n = _activity.get("api_call_count", 0)
            _iter_max = _activity.get("max_iterations", 0)

            logger.error(
                "Job '%s' idle for %.0fs (inactivity limit %.0fs) "
                "| last_activity=%s | iteration=%s/%s | tool=%s",
                job_name, _secs_ago, _cron_inactivity_limit,
                _last_desc, _iter_n, _iter_max,
                _cur_tool or "none",
            )
            if hasattr(agent, "interrupt"):
                agent.interrupt("Cron job timed out (inactivity)")
            raise TimeoutError(
                f"Cron job '{job_name}' idle for "
                f"{int(_secs_ago)}s (limit {int(_cron_inactivity_limit)}s) "
                f"— last activity: {_last_desc}"
            )

        # Guard against non-dict returns from run_conversation under error conditions
        if not isinstance(result, dict):
            raise RuntimeError(
                f"agent.run_conversation returned {type(result).__name__} instead of dict: {result!r}"
            )

        final_response = result.get("final_response", "") or ""
        # Strip leaked placeholder text that upstream may inject on empty completions.
        if final_response.strip() == "(No response generated)":
            final_response = ""
        # Use a separate variable for log display; keep final_response clean
        # for delivery logic (empty response = no delivery).
        logged_response = final_response if final_response else "(No response generated)"
        
        output = f"""# Cron Job: {job_name}

**Job ID:** {job_id}
**Run Time:** {_hermes_now().strftime('%Y-%m-%d %H:%M:%S')}
**Schedule:** {job.get('schedule_display', 'N/A')}

## Prompt

{prompt}

## Response

{logged_response}
"""
        
        logger.info("Job '%s' completed successfully", job_name)
        return True, output, final_response, None
        
    except Exception as e:
        error_msg = f"{type(e).__name__}: {str(e)}"
        logger.exception("Job '%s' failed: %s", job_name, error_msg)
        
        output = f"""# Cron Job: {job_name} (FAILED)

**Job ID:** {job_id}
**Run Time:** {_hermes_now().strftime('%Y-%m-%d %H:%M:%S')}
**Schedule:** {job.get('schedule_display', 'N/A')}

## Prompt

{prompt}

## Error

```
{error_msg}
```
"""
        return False, output, "", error_msg

    finally:
        # Restore TERMINAL_CWD to whatever it was before this job ran.  We
        # only ever mutate it when the job has a workdir; see the setup block
        # at the top of run_job for the serialization guarantee.
        if _job_workdir:
            if _prior_terminal_cwd == "_UNSET_":
                os.environ.pop("TERMINAL_CWD", None)
            else:
                os.environ["TERMINAL_CWD"] = _prior_terminal_cwd
        # Clean up ContextVar session/delivery state for this job.
        clear_session_vars(_ctx_tokens)
        if _session_db:
            try:
                _session_db.end_session(_cron_session_id, "cron_complete")
            except (Exception, KeyboardInterrupt) as e:
                logger.debug("Job '%s': failed to end session: %s", job_id, e)
            try:
                _session_db.close()
            except (Exception, KeyboardInterrupt) as e:
                logger.debug("Job '%s': failed to close SQLite session store: %s", job_id, e)
        # Release subprocesses, terminal sandboxes, browser daemons, and the
        # main OpenAI/httpx client held by this ephemeral cron agent. Without
        # this, a gateway that ticks cron every N minutes leaks fds per job
        # until it hits EMFILE (#10200 / "too many open files").
        try:
            if agent is not None:
                agent.close()
        except (Exception, KeyboardInterrupt) as e:
            logger.debug("Job '%s': failed to close agent resources: %s", job_id, e)
        # Each cron run spins up a short-lived worker thread whose event loop
        # dies as soon as the ``ThreadPoolExecutor`` shuts down. Any async
        # httpx clients cached under that loop are now unusable — reap them
        # so their transports don't accumulate in the process-global cache.
        try:
            from agent.auxiliary_client import cleanup_stale_async_clients
            cleanup_stale_async_clients()
        except Exception as e:
            logger.debug("Job '%s': failed to reap stale auxiliary clients: %s", job_id, e)


def tick(verbose: bool = True, adapters=None, loop=None) -> int:
    """
    Check and run all due jobs.
    
    Uses a file lock so only one tick runs at a time, even if the gateway's
    in-process ticker and a standalone daemon or manual tick overlap.
    
    Args:
        verbose: Whether to print status messages
        adapters: Optional dict mapping Platform → live adapter (from gateway)
        loop: Optional asyncio event loop (from gateway) for live adapter sends
    
    Returns:
        Number of jobs executed (0 if another tick is already running)
    """
    _LOCK_DIR.mkdir(parents=True, exist_ok=True)

    # Cross-platform file locking: fcntl on Unix, msvcrt on Windows
    lock_fd = None
    try:
        lock_fd = open(_LOCK_FILE, "w")
        if fcntl:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        elif msvcrt:
            msvcrt.locking(lock_fd.fileno(), msvcrt.LK_NBLCK, 1)
    except (OSError, IOError):
        logger.debug("Tick skipped — another instance holds the lock")
        if lock_fd is not None:
            lock_fd.close()
        return 0

    try:
        due_jobs = get_due_jobs()

        if verbose and not due_jobs:
            logger.info("%s - No jobs due", _hermes_now().strftime('%H:%M:%S'))
            return 0

        if verbose:
            logger.info("%s - %s job(s) due", _hermes_now().strftime('%H:%M:%S'), len(due_jobs))

        # Advance next_run_at for all recurring jobs FIRST, under the file lock,
        # before any execution begins.  This preserves at-most-once semantics.
        for job in due_jobs:
            advance_next_run(job["id"])

        # Resolve max parallel workers: env var > config.yaml > unbounded.
        # Set HERMES_CRON_MAX_PARALLEL=1 to restore old serial behaviour.
        _max_workers: Optional[int] = None
        try:
            _env_par = os.getenv("HERMES_CRON_MAX_PARALLEL", "").strip()
            if _env_par:
                _max_workers = int(_env_par) or None
        except (ValueError, TypeError):
            logger.warning("Invalid HERMES_CRON_MAX_PARALLEL value; defaulting to unbounded")
        if _max_workers is None:
            try:
                _ucfg = load_config() or {}
                _cfg_par = (
                    _ucfg.get("cron", {}) if isinstance(_ucfg, dict) else {}
                ).get("max_parallel_jobs")
                if _cfg_par is not None:
                    _max_workers = int(_cfg_par) or None
            except Exception:
                pass

        if verbose:
            logger.info(
                "Running %d job(s) in parallel (max_workers=%s)",
                len(due_jobs),
                _max_workers if _max_workers else "unbounded",
            )

        def _process_job(job: dict) -> bool:
            """Run one due job end-to-end: execute, save, deliver, mark."""
            try:
                success, output, final_response, error = run_job(job)

                output_file = save_job_output(job["id"], output)
                if verbose:
                    logger.info("Output saved to: %s", output_file)

                # Deliver the final response to the origin/target chat.
                # If the agent responded with [SILENT], skip delivery (but
                # output is already saved above).  Failed jobs always deliver.
                deliver_content = final_response if success else f"⚠️ Cron job '{job.get('name', job['id'])}' failed:\n{error}"
                should_deliver = bool(deliver_content)
                if should_deliver and success and SILENT_MARKER in deliver_content.strip().upper():
                    logger.info("Job '%s': agent returned %s — skipping delivery", job["id"], SILENT_MARKER)
                    should_deliver = False

                delivery_error = None
                if should_deliver:
                    try:
                        delivery_error = _deliver_result(job, deliver_content, adapters=adapters, loop=loop)
                    except Exception as de:
                        delivery_error = str(de)
                        logger.error("Delivery failed for job %s: %s", job["id"], de)

                # Treat empty final_response as a soft failure so last_status
                # is not "ok" — the agent ran but produced nothing useful.
                # (issue #8585)
                if success and not final_response:
                    success = False
                    error = "Agent completed but produced empty response (model error, timeout, or misconfiguration)"

                mark_job_run(job["id"], success, error, delivery_error=delivery_error)
                return True

            except Exception as e:
                logger.error("Error processing job %s: %s", job['id'], e)
                mark_job_run(job["id"], False, str(e))
                return False

        # Partition due jobs: those with a per-job workdir mutate
        # os.environ["TERMINAL_CWD"] inside run_job, which is process-global —
        # so they MUST run sequentially to avoid corrupting each other.  Jobs
        # without a workdir leave env untouched and stay parallel-safe.
        workdir_jobs = [j for j in due_jobs if (j.get("workdir") or "").strip()]
        parallel_jobs = [j for j in due_jobs if not (j.get("workdir") or "").strip()]

        _results: list = []

        # Sequential pass for workdir jobs.
        for job in workdir_jobs:
            _ctx = contextvars.copy_context()
            _results.append(_ctx.run(_process_job, job))

        # Parallel pass for the rest — same behaviour as before.
        if parallel_jobs:
            with concurrent.futures.ThreadPoolExecutor(max_workers=_max_workers) as _tick_pool:
                _futures = []
                for job in parallel_jobs:
                    _ctx = contextvars.copy_context()
                    _futures.append(_tick_pool.submit(_ctx.run, _process_job, job))
                _results.extend(f.result() for f in _futures)

        # Best-effort sweep of MCP stdio subprocesses that survived their
        # session teardown during this tick.  Runs AFTER every job has
        # finished so active sessions (including live user chats) are
        # never touched — only PIDs explicitly detected as orphans in
        # tools.mcp_tool._run_stdio's finally block are reaped.
        try:
            from tools.mcp_tool import _kill_orphaned_mcp_children
            _kill_orphaned_mcp_children()
        except Exception as _e:
            logger.debug("Post-tick MCP orphan cleanup failed: %s", _e)

        return sum(_results)
    finally:
        if fcntl:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        elif msvcrt:
            try:
                msvcrt.locking(lock_fd.fileno(), msvcrt.LK_UNLCK, 1)
            except (OSError, IOError):
                pass
        lock_fd.close()


if __name__ == "__main__":
    tick(verbose=True)


# ─────────────────────────────────────────────────────────────────────────
# Path 4 (Arc D1 cache_control wrap, 2026-05-13) — STAGED DORMANT
# ─────────────────────────────────────────────────────────────────────────
# This wraps _build_effective_prompt to support Anthropic prompt caching
# WITHOUT refactoring the existing prompt assembly (which would touch all 47
# crons). The sentinel inserted near the end of _build_effective_prompt
# marks the static/dynamic boundary. For crons in CACHE_ELIGIBLE_CRONS,
# _build_cache_aware_prompt splits on the sentinel and returns structured
# content blocks with cache_control: ephemeral on the static block.
#
# ACTIVATION: populate CACHE_ELIGIBLE_CRONS with target cron_ids. Empty dict
# (default) means no cron uses cache_control. Behavior identical to pre-Path-4.
#
# DEACTIVATION (rollback): set CACHE_ELIGIBLE_CRONS = {} and (optionally) revert
# the sentinel insert.

STATIC_PREFIX_END_SENTINEL = "<!-- HERMES_STATIC_PREFIX_END_4f8a2b -->"

# DORMANT by default. After Arc A green-soaked + Skeptic gate cleared, enable:
#   "748ed111bda9": {"min_static_tokens": 1024, "ttl": "5m"},  # Mtg Intel Post-Meeting
CACHE_ELIGIBLE_CRONS: dict = {}


def _maybe_strip_sentinel(prompt: str) -> str:
    """Strip STATIC_PREFIX_END_SENTINEL from a prompt for non-cache crons.

    Per panel Backend mod: sentinel must NEVER reach LLM for non-cache crons.
    Uses rsplit to be defensive against multi-occurrence (in case user
    content somehow contains the sentinel).
    """
    if STATIC_PREFIX_END_SENTINEL in prompt:
        return prompt.replace(STATIC_PREFIX_END_SENTINEL, "")
    return prompt


def _split_static_dynamic(prompt: str) -> tuple:
    """Split a sentinel-decorated prompt into (static, dynamic) string tuple.

    Returns (static_str, dynamic_str) on success.
    Returns (None, prompt) if sentinel missing (defensive fallback).

    Per panel Backend mod: uses rsplit(sentinel, 1) to handle the
    cryptographically-improbable case of multi-occurrence — last occurrence
    wins as the boundary.
    """
    if STATIC_PREFIX_END_SENTINEL not in prompt:
        return (None, prompt)
    parts = prompt.rsplit(STATIC_PREFIX_END_SENTINEL, 1)
    if len(parts) != 2:
        return (None, prompt)
    static_str, dynamic_str = parts
    return (static_str.rstrip(), dynamic_str.lstrip())


def _build_cache_aware_prompt(job: dict, prerun_script=None) -> dict:
    """Path 4 wrap function — returns structured content blocks with
    cache_control on the static portion.

    Args:
        job: cron job dict (same as _build_effective_prompt)
        prerun_script: optional (success, stdout) tuple

    Returns dict:
        {
          "system":           list of content blocks with cache_control ephemeral
                              (or None if static portion <min_static_tokens or
                               sentinel missing — defensive fallback)
          "user":             list of content blocks (dynamic portion)
          "cache_control_applied": bool — for llm_trace.cache_control_applied
        }

    Caller (run_job) integrates this into the LLM call's messages array,
    splitting system + user appropriately for Anthropic's API.
    """
    cron_id = job.get("id") or job.get("cron_id")
    cfg = CACHE_ELIGIBLE_CRONS.get(cron_id) or {}
    min_static_tokens = cfg.get("min_static_tokens", 1024)

    # Build the prompt via existing function (sentinel-decorated)
    full_prompt = _build_job_prompt(job, prerun_script)

    # Split on sentinel
    static_str, dynamic_str = _split_static_dynamic(full_prompt)
    if static_str is None:
        # Sentinel missing → defensive: treat full prompt as user, no cache
        return {
            "system": None,
            "user": [{"type": "text", "text": dynamic_str}],
            "cache_control_applied": False,
            "reason": "sentinel_missing",
        }

    # Token-count guard (rough heuristic, 1 token ≈ 4 chars for english)
    static_token_estimate = len(static_str) // 4
    if static_token_estimate < min_static_tokens:
        return {
            "system": None,
            "user": [{"type": "text", "text": static_str + "\n" + dynamic_str}],
            "cache_control_applied": False,
            "reason": f"static_too_small_{static_token_estimate}<{min_static_tokens}",
        }

    return {
        "system": [{
            "type": "text",
            "text": static_str,
            "cache_control": {"type": "ephemeral"},
        }],
        "user": [{"type": "text", "text": dynamic_str}],
        "cache_control_applied": True,
        "static_token_estimate": static_token_estimate,
    }


def build_prompt_for_cron(job: dict, prerun_script=None):
    """Dispatcher — returns either a structured dict (cache eligible)
    or a flat string with sentinel stripped (non-eligible).

    Use this from run_job() instead of _build_effective_prompt() directly.
    """
    cron_id = job.get("id") or job.get("cron_id")
    if cron_id in CACHE_ELIGIBLE_CRONS and CACHE_ELIGIBLE_CRONS[cron_id]:
        return _build_cache_aware_prompt(job, prerun_script)
    # Non-cache crons: strip sentinel before returning flat string
    full_prompt = _build_job_prompt(job, prerun_script)
    return _maybe_strip_sentinel(full_prompt)

# ─────────────────────────────────────────────────────────────────────────
# End Path 4 additions
# ─────────────────────────────────────────────────────────────────────────
