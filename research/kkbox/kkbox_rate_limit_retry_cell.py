# Paste below the KKBox architecture comparison cell and run only this cell.
# Keep the original kkbox_audit_results. This retries the five-point benchmark.

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
from time import monotonic, sleep

KKBOX_RETRY_ENDPOINT = "system.ai.gpt-oss-120b"
KKBOX_RETRY_OUTPUT = ""  # Optional new /Volumes/.../kkbox-routing-paced-v1.json path.


class DeferredByRateLimit(RuntimeError):
    """The run paused provider calls after exhausting the bounded retry policy."""


def retry_after_seconds(exc):
    headers = getattr(getattr(exc, "response", None), "headers", {})
    value = headers.get("Retry-After") or headers.get("retry-after")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())
        except (OverflowError, TypeError, ValueError):
            return None


def paced_route(route, telemetry, now=monotonic, pause=sleep):
    min_interval = 4.0
    max_retry_wait = 60.0
    last_started = None

    def call(*args):
        nonlocal last_started
        if telemetry["circuit_open"]:
            telemetry["deferred_invocations"] += 1
            raise DeferredByRateLimit("The endpoint failed the bounded retry policy.")
        for attempt, fallback in enumerate((6.0, 12.0, None)):
            if last_started is not None:
                pause(max(0.0, min_interval - (now() - last_started)))
            last_started = now()
            telemetry["provider_attempts"] += 1
            if attempt:
                telemetry["retry_attempts"] += 1
            try:
                return route(*args)
            except Exception as exc:
                rate_limited = (
                    getattr(exc, "status_code", None) == 429
                    or type(exc).__name__ in {"OpenAIRateLimitError", "RateLimitError"}
                )
                if not rate_limited:
                    raise
                telemetry["rate_limit_responses"] += 1
                requested = retry_after_seconds(exc)
                wait = max(fallback or 0.0, requested or 0.0)
                if fallback is None or wait > max_retry_wait:
                    telemetry["circuit_open"] = True
                    raise
                pause(wait)

    return call


kkbox_retry_telemetry = {
    "provider_attempts": 0, "retry_attempts": 0, "rate_limit_responses": 0,
    "deferred_invocations": 0, "circuit_open": False,
}
original_router_factory = configure_langgraph


def configured_paced_router(endpoint, databricks=False):
    return paced_route(original_router_factory(endpoint, databricks=databricks), kkbox_retry_telemetry)


# Reuse the existing frozen strategy, tools, cases, and scorer. This override
# exists only during this run, and is restored even if the run raises.
configure_langgraph = configured_paced_router
try:
    kkbox_paced_results = run_kkbox_audit(endpoint=KKBOX_RETRY_ENDPOINT, budgets=(5,))
finally:
    configure_langgraph = original_router_factory

kkbox_paced_results["execution_profile"] = {
    "name": "serial-paced-4s-v1", "minimum_start_interval_seconds": 4,
    "retry_delays_seconds": [6, 12], "max_provider_retry_after_seconds": 60,
    "timing_scope": "Includes pacing and retry waits. Compare with unpaced latency only as separate execution profiles.",
    **kkbox_retry_telemetry,
}
display(spark.createDataFrame(kkbox_paced_results["summaries"]).orderBy("strategy"))
print(json.dumps(kkbox_paced_results["execution_profile"], indent=2))
if KKBOX_RETRY_OUTPUT:
    destination = Path(KKBOX_RETRY_OUTPUT)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("x", encoding="utf-8") as out:
        json.dump(kkbox_paced_results, out, indent=2, allow_nan=False)
        out.write("\n")
