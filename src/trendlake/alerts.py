"""Paging. One function, two transports.

TRENDLAKE_ALERT_URL can be an ntfy topic (https://ntfy.sh/<topic>, which
pushes to the ntfy phone app with no account) or a Slack-compatible incoming
webhook. With nothing configured the alert is logged and nothing else happens,
which is what the tests and the demo want.
"""

from __future__ import annotations

import logging

import httpx

log = logging.getLogger("trendlake.alerts")

PAGE = "page"  # wake someone up: the pipeline is broken or behind its SLO
NOTICE = "notice"  # look at it today: a WARN check tripped

_NTFY_PRIORITY = {PAGE: "urgent", NOTICE: "default"}


def notify(alert_url: str | None, title: str, body: str, level: str = PAGE) -> bool:
    """Send an alert. Returns True if it was delivered somewhere."""
    log.warning("[%s] %s: %s", level, title, body)
    if not alert_url:
        return False
    try:
        if "hooks.slack.com" in alert_url or alert_url.endswith("/slack"):
            response = httpx.post(alert_url, json={"text": f"*{title}*\n{body}"}, timeout=10)
        else:
            response = httpx.post(
                alert_url,
                content=body.encode(),
                headers={
                    "Title": title,
                    "Priority": _NTFY_PRIORITY[level],
                    "Tags": "rotating_light" if level == PAGE else "warning",
                },
                timeout=10,
            )
        response.raise_for_status()
        return True
    except httpx.HTTPError as error:
        # A failed page must never take the pipeline down with it.
        log.error("alert delivery failed: %s", error)
        return False
