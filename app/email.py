"""
Outbound email abstraction.

Three backends, picked by the EMAIL_BACKEND env var:

- ``log`` (default) — write the rendered email to the app logger. This is
  what the closed-beta runs on: the operator reads the password-reset
  link out of Render logs and pastes it into Slack/SMS for the tester.
  No credentials needed; no risk of leaking email addresses to a
  third-party provider while the auth flow is still being shaken down.

- ``smtp`` — stdlib ``smtplib`` over TLS. Configured by the ``EMAIL_SMTP_*``
  env vars. Works with any provider that exposes SMTP (Resend, Postmark,
  SES, …) and is the zero-code way to ship transactional mail: point it at
  the vendor's SMTP host and password reset goes out for real.

- ``resend`` — Resend HTTP API (https://resend.com) via stdlib ``urllib``.
  No vendor SDK — we keep the binary surface small. Needed for the richer
  product-marketing sends (HTML, ``List-Unsubscribe`` headers); set
  ``RESEND_API_KEY`` and ``EMAIL_FROM`` (a verified domain).

Callers should use the high-level helpers (``send_password_reset_email``,
``send_connection_dropped_email``, ``send_weekly_summary_email``, …) rather
than touching the backends directly so we have one place to add templating,
retry, suppression, or per-user opt-out.

Transactional vs lifecycle:
  Transactional mail (password reset, connection dropped) always sends —
  there is no opt-out. Lifecycle / product-marketing mail (weekly summary,
  weekly preview, re-engagement) carries a ``List-Unsubscribe`` header and
  an in-body unsubscribe link, and the *caller* is responsible for checking
  the recipient's opt-in flag before calling these helpers.
"""
from __future__ import annotations

from html import escape
import json
import logging
import os
import smtplib
import ssl
import urllib.error
import urllib.request
from email.message import EmailMessage
from typing import Mapping, Optional

_log = logging.getLogger(__name__)


def _html(value) -> str:
    """Escape a dynamic value before interpolating it into email HTML."""
    return escape(str(value if value is not None else ""), quote=True)


def _selected_backend() -> str:
    return (os.environ.get("EMAIL_BACKEND", "log") or "log").strip().lower()


def _from_address() -> str:
    """The 'From:' header. Falls back to a placeholder so tests don't
    need to set anything."""
    return os.environ.get("EMAIL_FROM", "HappyTrader <noreply@happytrader.me>").strip()


def app_base_url() -> str:
    """Absolute origin for building links in emails sent outside a request
    context (cron digests, the sync CLI). Inside a request the caller can
    pass an ``url_for(..., _external=True)`` link instead.

    Override with ``APP_BASE_URL`` (e.g. http://localhost:5000 in dev).
    """
    return (os.environ.get("APP_BASE_URL", "https://happytrader.me") or "").strip().rstrip("/")


def _send_via_log(
    *, to: str, subject: str, body: str, html_body: Optional[str] = None,
    headers: Optional[Mapping[str, str]] = None,
) -> None:
    """Backend that just logs the email. Used in dev / closed beta.

    We pick a clearly-tagged log line so the operator can grep
    ``EMAIL_OUTBOX`` to find the full message (and any link inside)
    without having to scroll past unrelated logs.
    """
    _log.warning(
        "EMAIL_OUTBOX backend=log to=%s subject=%r headers=%s\n%s",
        to,
        subject,
        dict(headers) if headers else {},
        body,
    )


def _send_via_smtp(
    *, to: str, subject: str, body: str, html_body: Optional[str] = None,
    headers: Optional[Mapping[str, str]] = None,
) -> None:
    """Stdlib SMTP backend.

    Env:
      EMAIL_SMTP_HOST     — required (e.g. smtp.resend.com)
      EMAIL_SMTP_PORT     — default 587
      EMAIL_SMTP_USER     — auth username (Resend: the literal 'resend')
      EMAIL_SMTP_PASSWORD — auth password / API token
      EMAIL_FROM          — From: header
      EMAIL_SMTP_USE_SSL  — '1' for direct TLS (port 465); default starttls.
    """
    host = os.environ.get("EMAIL_SMTP_HOST", "").strip()
    if not host:
        _log.error(
            "EMAIL_BACKEND=smtp but EMAIL_SMTP_HOST is empty; falling back to log."
        )
        _send_via_log(to=to, subject=subject, body=body, html_body=html_body, headers=headers)
        return

    port = int(os.environ.get("EMAIL_SMTP_PORT", "587"))
    user = os.environ.get("EMAIL_SMTP_USER", "")
    password = os.environ.get("EMAIL_SMTP_PASSWORD", "")
    use_ssl = (os.environ.get("EMAIL_SMTP_USE_SSL", "0") or "0") in ("1", "true", "yes")

    msg = EmailMessage()
    msg["From"] = _from_address()
    msg["To"] = to
    msg["Subject"] = subject
    for key, val in (headers or {}).items():
        msg[key] = val
    msg.set_content(body)
    if html_body:
        msg.add_alternative(html_body, subtype="html")

    ctx = ssl.create_default_context()
    if use_ssl:
        with smtplib.SMTP_SSL(host, port, context=ctx, timeout=15) as srv:
            if user:
                srv.login(user, password)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=15) as srv:
            srv.ehlo()
            srv.starttls(context=ctx)
            srv.ehlo()
            if user:
                srv.login(user, password)
            srv.send_message(msg)


def _send_via_resend(
    *, to: str, subject: str, body: str, html_body: Optional[str] = None,
    headers: Optional[Mapping[str, str]] = None,
) -> None:
    """Resend HTTP API backend (stdlib urllib — no vendor SDK).

    Env:
      RESEND_API_KEY — required (re_...). Get one at https://resend.com.
      EMAIL_FROM     — must be on a domain verified in Resend.
    """
    api_key = os.environ.get("RESEND_API_KEY", "").strip()
    if not api_key:
        _log.error(
            "EMAIL_BACKEND=resend but RESEND_API_KEY is empty; falling back to log."
        )
        _send_via_log(to=to, subject=subject, body=body, html_body=html_body, headers=headers)
        return

    payload: dict = {
        "from": _from_address(),
        "to": [to],
        "subject": subject,
        "text": body,
    }
    if html_body:
        payload["html"] = html_body
    if headers:
        payload["headers"] = dict(headers)

    req = urllib.request.Request(
        "https://api.resend.com/emails",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            # api.resend.com sits behind Cloudflare, which 403s (error 1010)
            # the default "Python-urllib/x" agent as a bot. Send a real UA.
            "User-Agent": "HappyTrader/1.0 (+https://happytrader.me)",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = getattr(resp, "status", 200)
            if status >= 300:
                raise RuntimeError(f"Resend API returned HTTP {status}")
    except urllib.error.HTTPError as exc:
        # urlopen raises on 4xx/5xx; Resend puts the actionable reason
        # (e.g. "domain not verified", restricted/test key) in the JSON
        # body, which is lost unless we read it off the error object.
        try:
            detail = exc.read().decode("utf-8", "replace")
        except Exception:
            detail = ""
        raise RuntimeError(
            f"Resend API returned HTTP {exc.code}: {detail or exc.reason}"
        ) from exc


def _is_suppressed(to: str, category: str) -> bool:
    """Check the suppression list before sending. ``hard_bounce`` /
    ``invalid`` / ``manual`` block everything; ``complaint`` blocks only
    lifecycle mail (we may still send critical transactional). Fails open
    (sends) if the lookup errors, so a DB hiccup never silently drops a
    password reset."""
    try:
        from app.models import get_email_suppression

        reason = get_email_suppression(to)
        if not reason:
            return False
        if reason == "complaint" and category != "lifecycle":
            return False
        return True
    except Exception as exc:  # pragma: no cover (defensive)
        _log.warning("suppression check failed (sending anyway): %s", exc)
        return False


def send_email(
    *, to: str, subject: str, body: str, html_body: Optional[str] = None,
    headers: Optional[Mapping[str, str]] = None,
    category: str = "transactional",
) -> None:
    """Dispatch to the configured backend. Never raises on send failure
    (caller cannot recover); errors are logged so we keep the request
    flow predictable for the user.

    ``body`` is always the plain-text alternative. ``html_body`` is
    optional; when present, capable backends send a multipart message.
    ``headers`` lets callers add e.g. ``List-Unsubscribe``.
    ``category`` is 'transactional' (default) or 'lifecycle' — it controls
    how the suppression list is applied (complaints suppress lifecycle only).
    """
    if _is_suppressed(to, category):
        _log.info("Email suppressed (category=%s) to=%s subject=%r", category, to, subject)
        return

    backend = _selected_backend()
    try:
        if backend == "smtp":
            _send_via_smtp(to=to, subject=subject, body=body, html_body=html_body, headers=headers)
        elif backend == "resend":
            _send_via_resend(to=to, subject=subject, body=body, html_body=html_body, headers=headers)
        else:
            _send_via_log(to=to, subject=subject, body=body, html_body=html_body, headers=headers)
    except Exception as exc:  # pragma: no cover (defensive)
        _log.exception("Email send failed (backend=%s): %s", backend, exc)


# ---------------------------------------------------------------------------
# HTML rendering
# ---------------------------------------------------------------------------

_ACCENT = "#b87333"


def _wrap_html(*, title: str, inner_html: str, unsubscribe_url: Optional[str] = None) -> str:
    """Minimal, inline-styled HTML shell. Email clients strip <style>
    blocks and external CSS, so everything is inlined. Kept deliberately
    plain — the goal is reliable rendering across Gmail / Outlook / Apple
    Mail, not a pixel-perfect newsletter."""
    foot = ""
    if unsubscribe_url:
        foot = (
            '<p style="margin:24px 0 0;font-size:12px;color:#9aa0a6;">'
            "You're receiving this because you opted into HappyTrader emails. "
            f'<a href="{unsubscribe_url}" style="color:#9aa0a6;">Unsubscribe</a>.'
            "</p>"
        )
    return (
        '<!DOCTYPE html><html><head>'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '</head><body style="margin:0;padding:0;'
        'background:#f4f5f7;font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif;">'
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        'style="background:#f4f5f7;padding:24px 12px;"><tr><td align="center">'
        '<table role="presentation" width="560" cellpadding="0" cellspacing="0" '
        'style="background:#ffffff;border-radius:12px;overflow:hidden;'
        'border:1px solid #e5e7eb;width:100%;max-width:560px;">'
        f'<tr><td style="background:{_ACCENT};padding:18px 20px;">'
        '<span style="color:#fff;font-size:18px;font-weight:700;">HappyTrader</span></td></tr>'
        f'<tr><td style="padding:20px;">'
        f'<h1 style="margin:0 0 16px;font-size:20px;color:#1a1a2e;">{title}</h1>'
        f'{inner_html}{foot}'
        '</td></tr></table>'
        '<p style="margin:16px 0 0;font-size:11px;color:#b0b4ba;">'
        "HappyTrader — your trading mirror.</p>"
        '</td></tr></table></body></html>'
    )


def _unsubscribe_headers(unsubscribe_url: Optional[str]) -> Optional[dict]:
    if not unsubscribe_url:
        return None
    return {
        "List-Unsubscribe": f"<{unsubscribe_url}>",
        "List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
    }


def _money(val) -> str:
    try:
        n = float(val or 0)
    except (TypeError, ValueError):
        n = 0.0
    sign = "-" if n < 0 else ""
    return f"{sign}${abs(n):,.2f}"


_DIGEST_UI = (
    "'Instrument Sans',-apple-system,BlinkMacSystemFont,'Segoe UI',"
    "Roboto,Helvetica,Arial,sans-serif"
)
_DIGEST_MONO = (
    "'JetBrains Mono',ui-monospace,SFMono-Regular,Menlo,Consolas,monospace"
)
_DIGEST_PAGE = "#0a0e17"
_DIGEST_CARD = "#121826"
_DIGEST_TILE = "#1a2233"
_DIGEST_LINE = "#243049"
_DIGEST_INK = "#e8edf7"
_DIGEST_MUTED = "#8a97b1"
_DIGEST_FOOT = "#7d8aa3"
_DIGEST_BLUE = "#5b8cff"
_DIGEST_GAIN = "#28c08a"
_DIGEST_LOSS = "#f0556d"
_DIGEST_AMBER = "#ffb454"


def _digest_signed_money(val) -> str:
    try:
        n = round(float(val or 0), 2)
    except (TypeError, ValueError):
        n = 0.0
    if n > 0:
        return f"+${n:,.2f}"
    if n < 0:
        return f"-${abs(n):,.2f}"
    return "$0.00"


def _digest_pnl_color(val) -> str:
    try:
        n = float(val or 0)
    except (TypeError, ValueError):
        n = 0.0
    if n > 0:
        return _DIGEST_GAIN
    if n < 0:
        return _DIGEST_LOSS
    return _DIGEST_INK


def _digest_mono(text, *, size, color, weight="600") -> str:
    return (
        f'<span style="font-family:{_DIGEST_MONO};font-size:{size};'
        f'font-weight:{weight};color:{color};font-variant-numeric:tabular-nums;'
        f'white-space:nowrap;">{text}</span>'
    )


def _wrap_weekly_html(*, inner_html: str, unsubscribe_url: Optional[str] = None) -> str:
    """Dark HappyTrader shell used only by the weekly digest."""
    foot = ""
    if unsubscribe_url:
        foot = (
            f'<tr><td style="padding:16px 20px 20px;border-top:1px solid {_DIGEST_LINE};'
            f'font-family:{_DIGEST_UI};font-size:12px;line-height:1.5;color:{_DIGEST_FOOT};">'
            "You're receiving this because you opted into HappyTrader emails. "
            f'<a href="{unsubscribe_url}" style="color:{_DIGEST_MUTED};'
            'text-decoration:underline;">Unsubscribe</a>.'
            "</td></tr>"
        )
    return (
        "<!DOCTYPE html><html><head>"
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta name="color-scheme" content="dark">'
        '<meta name="supported-color-schemes" content="dark">'
        "</head>"
        f'<body style="margin:0;padding:0;background:{_DIGEST_PAGE};'
        f'font-family:{_DIGEST_UI};" bgcolor="{_DIGEST_PAGE}">'
        f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        f'bgcolor="{_DIGEST_PAGE}" style="background:{_DIGEST_PAGE};padding:24px 12px;">'
        '<tr><td align="center">'
        '<table role="presentation" width="560" cellpadding="0" cellspacing="0" '
        f'bgcolor="{_DIGEST_CARD}" style="background:{_DIGEST_CARD};'
        f'border:1px solid {_DIGEST_LINE};border-radius:16px;width:100%;'
        'max-width:560px;overflow:hidden;">'
        f'<tr><td style="padding:16px 20px;border-bottom:1px solid {_DIGEST_LINE};">'
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
        f'<td style="font-family:{_DIGEST_UI};font-size:20px;font-weight:650;'
        'letter-spacing:-0.6px;line-height:1;">'
        '<span style="color:#ffffff;">happy</span>'
        f'<span style="color:{_DIGEST_BLUE};">trader</span></td>'
        f'<td align="right" style="font-family:{_DIGEST_UI};font-size:13px;'
        f'font-weight:600;color:{_DIGEST_MUTED};">Weekly recap</td>'
        "</tr></table></td></tr>"
        f'<tr><td style="padding:20px;">{inner_html}</td></tr>'
        f"{foot}"
        "</table>"
        f'<p style="margin:16px 0 0;font-family:{_DIGEST_UI};font-size:11px;'
        f'color:{_DIGEST_FOOT};">HappyTrader — your trading mirror.</p>'
        "</td></tr></table></body></html>"
    )


# ---------------------------------------------------------------------------
# High-level helpers — transactional (always send, no opt-out)
# ---------------------------------------------------------------------------


def send_password_reset_email(
    *,
    to: str,
    username: str,
    reset_url: str,
    ttl_minutes: int = 60,
) -> None:
    """Render and send the standard password-reset email."""
    subject = "Reset your HappyTrader password"
    body = (
        f"Hi {username},\n\n"
        "Someone (hopefully you) asked to reset your HappyTrader password.\n"
        "Open the link below to choose a new one — it expires in "
        f"{ttl_minutes} minutes and only works once:\n\n"
        f"{reset_url}\n\n"
        "If you didn't ask for this, you can ignore this email. Your "
        "current password will keep working.\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Reset your password",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            '<p style="color:#3c4043;font-size:15px;">Someone (hopefully you) asked to '
            "reset your HappyTrader password. Use the button below to choose a new one "
            f"— it expires in {ttl_minutes} minutes and only works once.</p>"
            f'<p style="margin:24px 0;"><a href="{reset_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Choose a new password</a></p>'
            '<p style="color:#9aa0a6;font-size:13px;">If the button doesn\'t work, paste this '
            f'link into your browser:<br><a href="{reset_url}" style="color:{_ACCENT};">{reset_url}</a></p>'
            '<p style="color:#9aa0a6;font-size:13px;">Didn\'t ask for this? Ignore this email '
            "— your current password keeps working.</p>"
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body)


def send_connection_dropped_email(
    *,
    to: str,
    username: str,
    broker_label: str,
    account_label: str,
    reconnect_url: str,
) -> None:
    """Tell a user their brokerage connection dropped and needs reconnecting.

    This is the practical "your token expired, please renew" message:
    SnapTrade connections are detected as broken at sync time (the broker
    revoked the grant or the authorization expired), so we notify reactively
    rather than on a countdown. Transactional — always sent.
    """
    broker = broker_label or "your broker"
    acct = f" ({account_label})" if account_label else ""
    subject = f"Action needed: reconnect {broker} to keep your data fresh"
    body = (
        f"Hi {username},\n\n"
        f"Your {broker}{acct} connection dropped, so HappyTrader can no longer "
        "pull your latest trades and positions. This usually happens when the "
        "broker's authorization expires and needs to be renewed.\n\n"
        "Reconnect in a minute here:\n"
        f"{reconnect_url}\n\n"
        "Your historical data is safe — reconnecting just resumes the daily sync.\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Reconnect your brokerage",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            f'<p style="color:#3c4043;font-size:15px;">Your <strong>{broker}</strong>{acct} '
            "connection dropped, so we can no longer pull your latest trades and positions. "
            "This usually happens when the broker's authorization expires and needs renewing.</p>"
            f'<p style="margin:24px 0;"><a href="{reconnect_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Reconnect now</a></p>'
            '<p style="color:#9aa0a6;font-size:13px;">Your historical data is safe — '
            "reconnecting just resumes the daily sync.</p>"
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body)


def send_connection_reminder_email(
    *,
    to: str,
    username: str,
    broker_label: str,
    account_label: str,
    stale_days: int,
    reconnect_url: str,
) -> None:
    """Recurring "you're still disconnected" nudge with a day count.

    The one-time ``send_connection_dropped_email`` fires the moment a sync
    flips ``connection_broken_at`` (week 0). This is the WEEKLY follow-up for
    users who haven't reconnected yet — same reconnect ask, but it leads with
    how long the data has been frozen so the cost of inaction is concrete.
    Transactional (account-health) — always sent; no opt-out.
    """
    broker = broker_label or "your broker"
    acct = f" ({account_label})" if account_label else ""
    days = max(1, int(stale_days or 0))
    day_phrase = f"{days} day" + ("s" if days != 1 else "")
    subject = f"Still disconnected: reconnect {broker} ({day_phrase} of frozen data)"
    body = (
        f"Hi {username},\n\n"
        f"Your {broker}{acct} connection has been disconnected for {day_phrase}, "
        "so HappyTrader hasn't been able to pull new trades, positions, or "
        "balances that whole time — your dashboard is showing stale numbers.\n\n"
        "Reconnect in a minute here:\n"
        f"{reconnect_url}\n\n"
        "Your historical data is safe — reconnecting just resumes the daily sync.\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Still disconnected — reconnect to unfreeze your data",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            f'<p style="color:#3c4043;font-size:15px;">Your <strong>{broker}</strong>{acct} '
            f"connection has been disconnected for <strong>{day_phrase}</strong>, so we "
            "haven't pulled new trades, positions, or balances that whole time — your "
            "dashboard is showing stale numbers.</p>"
            f'<p style="margin:24px 0;"><a href="{reconnect_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Reconnect now</a></p>'
            '<p style="color:#9aa0a6;font-size:13px;">Your historical data is safe — '
            "reconnecting just resumes the daily sync.</p>"
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body)


def send_welcome_verify_email(
    *,
    to: str,
    username: str,
    verify_url: str,
) -> None:
    """Signup welcome that doubles as the email-verification ask. One email
    at signup (welcome + verify CTA) rather than two. Transactional."""
    subject = "Welcome to HappyTrader — confirm your email"
    body = (
        f"Hi {username},\n\n"
        "Welcome to HappyTrader — your trading mirror. Confirm your email so "
        "we can send you password resets and (if you opt in) your weekly recap:\n\n"
        f"{verify_url}\n\n"
        "Next, connect a brokerage so we can build your Overview.\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Welcome to HappyTrader",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username}, welcome to '
            "HappyTrader — your trading mirror.</p>"
            '<p style="color:#3c4043;font-size:15px;">Confirm your email so we can send '
            "password resets and (if you opt in) your weekly recap.</p>"
            f'<p style="margin:24px 0;"><a href="{verify_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Confirm my email</a></p>'
            '<p style="color:#9aa0a6;font-size:13px;">Then connect a brokerage and we\'ll '
            "build your Overview automatically.</p>"
            '<p style="color:#9aa0a6;font-size:13px;">If the button doesn\'t work, paste this '
            f'link into your browser:<br><a href="{verify_url}" style="color:{_ACCENT};">{verify_url}</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body)


def send_data_ready_email(
    *,
    to: str,
    username: str,
    dashboard_url: str,
) -> None:
    """Fired once after a user's first warehouse rebuild — Overview
    actually has rows. Transactional (one-time activation moment)."""
    subject = "Your HappyTrader data is ready"
    body = (
        f"Hi {username},\n\n"
        "Good news — we finished pulling your brokerage data. Your positions, "
        "trades, and P&L are now in your Overview.\n\n"
        f"Take a look: {dashboard_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Your data is ready",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            '<p style="color:#3c4043;font-size:15px;">Good news — we finished pulling your '
            "brokerage data. Your positions, trades, and P&amp;L are now in your Overview.</p>"
            f'<p style="margin:24px 0;"><a href="{dashboard_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Open Overview</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body)


# ---------------------------------------------------------------------------
# High-level helpers — lifecycle / product-marketing (opt-out)
# Callers MUST check the recipient's opt-in flag before calling these.
# ---------------------------------------------------------------------------


def _digest_week_heading(summary) -> str:
    label = str(summary.get("week_label") or "this past week")
    if label.lower().startswith("week of "):
        return "Week of " + label[8:]
    return label[:1].upper() + label[1:] if label else "This past week"


def _digest_kind_pill(trades) -> str:
    kinds = {str(t.get("kind") or "") for t in trades or []}
    has_opt = "option" in kinds
    has_stk = "equity" in kinds
    if has_opt and has_stk:
        return "Options & stocks"
    if has_stk:
        return "Stocks"
    if has_opt:
        return "Options"
    return ""


def _digest_count_phrase(n, singular, plural=None) -> str:
    word = singular if n == 1 else (plural or f"{singular}s")
    return f"{n} {word}"


def _digest_win_loss_phrase(wins, losses) -> str:
    parts = []
    if wins:
        parts.append(_digest_count_phrase(wins, "win"))
    if losses:
        parts.append(_digest_count_phrase(losses, "loss", "losses"))
    return ", ".join(parts)


def _digest_week_subtitle(trades, wins, losses) -> str:
    n = len(trades)
    kinds = {str(t.get("kind") or "") for t in trades}
    if kinds == {"option"}:
        noun = "options trade" if n == 1 else "options trades"
        head = f"{n} {noun} closed this week"
    elif kinds == {"equity"}:
        noun = "stock trade" if n == 1 else "stock trades"
        head = f"{n} {noun} closed this week"
    else:
        head = f"{n} trade{'s' if n != 1 else ''} closed this week"
    wl = _digest_win_loss_phrase(wins, losses)
    return f"{head} · {wl}" if wl else head


def _digest_sale_pill(trades) -> str:
    n = len(trades)
    if all(str(t.get("kind") or "") == "equity" for t in trades):
        return "1 sale" if n == 1 else f"{n} sales"
    return "1 close" if n == 1 else f"{n} closes"


def _digest_buckets(summary):
    from app.weekly_digest import split_week_and_earlier_trades

    trades = list(summary.get("trades") or [])
    week_start = summary.get("week_start")
    if trades:
        week_trades, earlier_trades = split_week_and_earlier_trades(trades, week_start)
        week_pnl = round(sum(float(t["pnl"]) for t in week_trades), 2)
        earlier_pnl = round(sum(float(t["pnl"]) for t in earlier_trades), 2)
        week_wins = sum(1 for t in week_trades if float(t["pnl"]) > 0)
        week_losses = sum(1 for t in week_trades if float(t["pnl"]) < 0)
        return week_trades, earlier_trades, week_pnl, earlier_pnl, week_wins, week_losses
    # Incomplete summaries (admin preview mocks) still render one card.
    closed = summary.get("trades_closed")
    if closed:
        fake = [{
            "symbol": summary.get("worst_symbol") or summary.get("best_symbol") or "",
            "label": summary.get("worst_label") or summary.get("best_label") or "",
            "pnl": float(summary.get("total_return") or 0),
            "kind": "option",
            "open_date": week_start or "",
            "close_date": "",
        }]
        return (
            fake,
            [],
            float(summary.get("total_return") or 0),
            0.0,
            int(summary.get("num_winners") or 0),
            int(summary.get("num_losers") or 0),
        )
    return [], [], 0.0, 0.0, 0, 0


def _digest_best_worst_labels(summary, week_trades):
    if summary.get("week_best_label") or summary.get("week_worst_label"):
        return summary.get("week_best_label"), summary.get("week_worst_label")
    if week_trades and summary.get("trades"):
        from app.weekly_digest import _best_worst
        best, worst = _best_worst(week_trades)
        return (
            None if best is None else best.get("label"),
            None if worst is None else worst.get("label"),
        )
    best = summary.get("best_label")
    worst = summary.get("worst_label")
    if not best and summary.get("best_symbol"):
        best = f"{summary.get('best_symbol')} {_money(summary.get('best_pnl'))}"
    if not worst and summary.get("worst_symbol"):
        worst = f"{summary.get('worst_symbol')} {_money(summary.get('worst_pnl'))}"
    return best, worst


def _digest_kv_row(label, value_html, *, last=False) -> str:
    border = "" if last else f"border-bottom:1px solid {_DIGEST_LINE};"
    return (
        f'<tr><td style="padding:10px 0;{border}font-family:{_DIGEST_UI};'
        f'font-size:13px;color:{_DIGEST_MUTED};vertical-align:top;">{_html(label)}</td>'
        f'<td align="right" style="padding:10px 0;{border}font-family:{_DIGEST_UI};'
        f'font-size:13px;font-weight:600;color:{_DIGEST_INK};vertical-align:top;'
        f'word-break:break-word;">{value_html}</td></tr>'
    )


def _digest_blue_pill(text) -> str:
    if not text:
        return ""
    return (
        f'<span style="display:inline-block;border:1px solid #3b5490;'
        f'background:rgba(91,140,255,0.14);color:{_DIGEST_BLUE};'
        f'border-radius:999px;font-family:{_DIGEST_UI};font-size:11.5px;'
        f'font-weight:650;padding:3px 8px;white-space:nowrap;">{_html(text)}</span>'
    )


def _verdict_pill(delta) -> tuple:
    try:
        n = round(float(delta or 0), 2)
    except (TypeError, ValueError):
        n = 0.0
    money = f"${abs(n):,.2f}"
    if n > 0:
        return (
            _DIGEST_GAIN,
            f"border:1px solid #2a6b58;background:rgba(40,192,138,0.12);color:{_DIGEST_GAIN};",
            f"Beat holding by {money}",
        )
    if n < 0:
        return (
            _DIGEST_AMBER,
            f"border:1px solid #6e5630;background:rgba(255,180,84,0.12);color:{_DIGEST_AMBER};",
            f"Gave up {money} vs holding",
        )
    return (
        _DIGEST_BLUE,
        f"border:1px solid #3b5490;background:rgba(91,140,255,0.14);color:{_DIGEST_MUTED};",
        "Even with holding",
    )


def build_weekly_summary_email(
    *,
    username: str,
    summary: Mapping,
    dashboard_url: str,
    unsubscribe_url: str,
) -> tuple:
    """Subject, plain body, and HTML for the weekly recap. Does not send.

    ``summary`` keys (all optional; missing → omitted from the email):
      week_label, week_start, total_return (realized closed trades;
      dividends are not included), dividends, trades_closed,
      num_winners, num_losers, trades (grouped closed trades with
      open_date / kind / pnl), verdicts.
    """
    from app.weekly_digest import digest_short_date

    week = summary.get("week_label") or "this past week"
    subject = f"Your HappyTrader week: {week}"
    week_heading = _digest_week_heading(summary)
    week_trades, earlier_trades, week_pnl, earlier_pnl, week_wins, week_losses = (
        _digest_buckets(summary)
    )
    try:
        dividends = round(float(summary.get("dividends") or 0), 2)
    except (TypeError, ValueError):
        dividends = 0.0
    show_week = bool(week_trades)
    show_earlier = bool(earlier_trades)
    show_combined = show_week and show_earlier
    combined = round(week_pnl + earlier_pnl, 2) if (show_week or show_earlier) else round(
        float(summary.get("total_return") or 0), 2
    )
    best_text, worst_text = _digest_best_worst_labels(summary, week_trades)
    week_start = summary.get("week_start")
    earlier_sorted = sorted(
        earlier_trades, key=lambda t: abs(float(t.get("pnl") or 0)), reverse=True,
    )
    earlier_shown = earlier_sorted[:5]
    earlier_more = max(0, len(earlier_sorted) - 5)
    verdicts = list(summary.get("verdicts") or [])

    lines = [
        f"Hi {username},",
        "",
        week_heading,
        "Your week in review",
        "Here's how your week went.",
        "",
    ]
    if show_week:
        pill = _digest_kind_pill(week_trades)
        lines.append(f"This week's trading{f' ({pill})' if pill else ''}")
        lines.append(f"  {_digest_signed_money(week_pnl)}")
        lines.append(f"  {_digest_week_subtitle(week_trades, week_wins, week_losses)}")
        if best_text:
            lines.append(f"  Best trade:   {best_text}")
        if worst_text:
            lines.append(f"  Worst trade:  {worst_text}")
        if dividends:
            lines.append(f"  Dividends:    {_digest_signed_money(dividends)}")
        lines.append("")
    if show_earlier:
        lines.append(
            f"Long-term positions closed ({_digest_sale_pill(earlier_trades)})"
        )
        if len(earlier_trades) == 1:
            sale = earlier_trades[0]
            opened = digest_short_date(sale.get("open_date"), week_start)
            sold = digest_short_date(sale.get("close_date"), week_start)
            lines.append(
                f"  {sale.get('symbol')}  {_digest_signed_money(sale.get('pnl'))}"
            )
            note = "lifetime realized P&L since open, not just this week's move."
            if opened and sold:
                lines.append(f"  Opened {opened} · sold {sold} · {note}")
            else:
                lines.append(f"  {note[0].upper() + note[1:]}")
        else:
            for sale in earlier_shown:
                opened = digest_short_date(sale.get("open_date"), week_start)
                opened_bit = f"  Opened {opened}" if opened else ""
                lines.append(
                    f"  {sale.get('symbol')}{opened_bit}  "
                    f"{_digest_signed_money(sale.get('pnl'))}"
                )
            if earlier_more:
                lines.append(f"  + {earlier_more} more")
            lines.append(
                f"  Subtotal: {_digest_signed_money(earlier_pnl)}"
            )
            lines.append(
                "  Lifetime realized P&L since open, not just this week's move."
            )
        if dividends and not show_week:
            lines.append(f"  Dividends:    {_digest_signed_money(dividends)}")
        lines.append("")
    if show_combined:
        wins = int(summary.get("num_winners") or 0)
        losses = int(summary.get("num_losers") or 0)
        closed = int(summary.get("trades_closed") or (len(week_trades) + len(earlier_trades)))
        week_kinds = {str(t.get("kind") or "") for t in week_trades}
        earlier_kinds = {str(t.get("kind") or "") for t in earlier_trades}
        if week_kinds == {"option"} and earlier_kinds == {"equity"}:
            combo_sub = "Options + long-term stock sales"
        else:
            combo_sub = f"{closed} trades closed ({wins}W / {losses}L)"
        lines.append("Combined realized P&L (closed)")
        lines.append(f"  {combo_sub}")
        lines.append(f"  {_digest_signed_money(combined)}")
        lines.append("")
    if dividends and not show_week and not show_earlier:
        lines.append(f"Dividends: {_digest_signed_money(dividends)}")
        lines.append("")
    if verdicts:
        lines += [
            "Verdicts that landed this week",
            "Early closes, graded against the expiry outcome.",
        ]
        for v in verdicts[:5]:
            _tone, _style, pill = _verdict_pill(v.get("delta"))
            lines.append(f"  • {v.get('symbol')}: {v.get('sentence')} [{pill}]")
        lines.append("")
    lines += [f"See the full breakdown: {dashboard_url}", "", "— HappyTrader", ""]
    body = "\n".join(lines)

    intro = (
        f'<p style="margin:0 0 4px;font-family:{_DIGEST_UI};font-size:13px;'
        f'color:{_DIGEST_MUTED};">{_html(week_heading)}</p>'
        f'<p style="margin:0 0 8px;font-family:{_DIGEST_UI};font-size:22px;'
        f'font-weight:650;color:{_DIGEST_INK};">Your week in review</p>'
        f'<p style="margin:0 0 16px;font-family:{_DIGEST_UI};font-size:15px;'
        f'color:{_DIGEST_MUTED};">Hi {_html(username)}, here\'s how your week went.</p>'
    )

    cards = []
    if show_week:
        kv = []
        rows_spec = []
        if best_text:
            rows_spec.append(("Best trade", _html(best_text)))
        if worst_text:
            rows_spec.append(("Worst trade", _html(worst_text)))
        if dividends:
            rows_spec.append((
                "Dividends",
                _digest_mono(_html(_digest_signed_money(dividends)), size="13px", color=_DIGEST_GAIN),
            ))
        for i, (lab, val) in enumerate(rows_spec):
            kv.append(_digest_kv_row(lab, val, last=(i == len(rows_spec) - 1)))
        kv_html = (
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'style="margin-top:12px;">{"".join(kv)}</table>'
            if kv else ""
        )
        cards.append(
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'bgcolor="{_DIGEST_TILE}" style="background:{_DIGEST_TILE};'
            f'border:1px solid {_DIGEST_LINE};border-radius:12px;margin:0 0 12px;">'
            f'<tr><td style="padding:16px;">'
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
            f'<td style="font-family:{_DIGEST_UI};font-size:14px;font-weight:650;'
            f'color:{_DIGEST_INK};">This week\'s trading</td>'
            f'<td align="right">{_digest_blue_pill(_digest_kind_pill(week_trades))}</td>'
            f'</tr></table>'
            f'<p style="margin:12px 0 4px;">'
            f'{_digest_mono(_html(_digest_signed_money(week_pnl)), size="36px", color=_digest_pnl_color(week_pnl), weight="650")}'
            f'</p>'
            f'<p style="margin:0;font-family:{_DIGEST_UI};font-size:13px;color:{_DIGEST_MUTED};">'
            f'{_html(_digest_week_subtitle(week_trades, week_wins, week_losses))}</p>'
            f'{kv_html}'
            f'</td></tr></table>'
        )

    if show_earlier:
        sale_rows = []
        if len(earlier_trades) == 1:
            sale = earlier_trades[0]
            opened = digest_short_date(sale.get("open_date"), week_start)
            sold = digest_short_date(sale.get("close_date"), week_start)
            sale_rows.append(
                f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0">'
                f'<tr><td style="font-family:{_DIGEST_UI};font-size:15px;color:{_DIGEST_INK};">'
                f'{_html(sale.get("symbol"))}</td>'
                f'<td align="right">{_digest_mono(_html(_digest_signed_money(sale.get("pnl"))), size="20px", color=_digest_pnl_color(sale.get("pnl")))}</td>'
                f'</tr></table>'
            )
            bits = []
            if opened:
                bits.append(
                    f'<span style="white-space:nowrap;">Opened {_html(opened)}</span>'
                )
            if sold:
                bits.append(
                    f'<span style="white-space:nowrap;">sold {_html(sold)}</span>'
                )
            bits.append(
                "lifetime realized P&amp;L since open, not just this week's move."
            )
            sale_rows.append(
                f'<p style="margin:8px 0 0;font-family:{_DIGEST_UI};font-size:12.5px;'
                f'line-height:1.5;color:{_DIGEST_MUTED};">{" · ".join(bits)}</p>'
            )
        else:
            for i, sale in enumerate(earlier_shown):
                opened = digest_short_date(sale.get("open_date"), week_start)
                border = "" if i == len(earlier_shown) - 1 and not earlier_more else (
                    f"border-bottom:1px solid {_DIGEST_LINE};"
                )
                left = _html(sale.get("symbol"))
                if opened:
                    left += (
                        f'<div style="font-size:12px;color:{_DIGEST_MUTED};">'
                        f'<span style="white-space:nowrap;">Opened {_html(opened)}</span></div>'
                    )
                sale_rows.append(
                    f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0">'
                    f'<tr><td style="padding:8px 0;{border}font-family:{_DIGEST_UI};'
                    f'font-size:14px;color:{_DIGEST_INK};">{left}</td>'
                    f'<td align="right" style="padding:8px 0;{border}">'
                    f'{_digest_mono(_html(_digest_signed_money(sale.get("pnl"))), size="14px", color=_digest_pnl_color(sale.get("pnl")))}'
                    f'</td></tr></table>'
                )
            if earlier_more:
                sale_rows.append(
                    f'<p style="margin:8px 0 0;font-family:{_DIGEST_UI};font-size:12.5px;'
                    f'color:{_DIGEST_MUTED};">+ {earlier_more} more</p>'
                )
            sale_rows.append(
                f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
                f'style="margin-top:8px;border-top:1px solid {_DIGEST_LINE};">'
                f'<tr><td style="padding:10px 0 0;font-family:{_DIGEST_UI};font-size:13px;'
                f'color:{_DIGEST_MUTED};">Subtotal</td>'
                f'<td align="right" style="padding:10px 0 0;">'
                f'{_digest_mono(_html(_digest_signed_money(earlier_pnl)), size="14px", color=_digest_pnl_color(earlier_pnl))}'
                f'</td></tr></table>'
            )
            sale_rows.append(
                f'<p style="margin:8px 0 0;font-family:{_DIGEST_UI};font-size:12.5px;'
                f'line-height:1.5;color:{_DIGEST_MUTED};">'
                "Lifetime realized P&amp;L since open, not just this week's move.</p>"
            )
        if dividends and not show_week:
            sale_rows.append(
                f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
                f'style="margin-top:8px;border-top:1px solid {_DIGEST_LINE};">'
                f'<tr><td style="padding:10px 0 0;font-family:{_DIGEST_UI};font-size:13px;'
                f'color:{_DIGEST_MUTED};">Dividends</td>'
                f'<td align="right" style="padding:10px 0 0;">'
                f'{_digest_mono(_html(_digest_signed_money(dividends)), size="13px", color=_DIGEST_GAIN)}'
                f'</td></tr></table>'
            )
        cards.append(
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'bgcolor="{_DIGEST_CARD}" style="background:{_DIGEST_CARD};'
            f'border:1px solid {_DIGEST_LINE};border-radius:12px;margin:0 0 12px;">'
            f'<tr><td style="padding:16px;">'
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
            f'<td style="font-family:{_DIGEST_UI};font-size:14px;font-weight:650;'
            f'color:{_DIGEST_INK};">Long-term positions closed</td>'
            f'<td align="right">{_digest_blue_pill(_digest_sale_pill(earlier_trades))}</td>'
            f'</tr></table>'
            f'<div style="margin-top:12px;">{"".join(sale_rows)}</div>'
            f'</td></tr></table>'
        )

    if show_combined:
        wins = int(summary.get("num_winners") or 0)
        losses = int(summary.get("num_losers") or 0)
        closed = int(summary.get("trades_closed") or (len(week_trades) + len(earlier_trades)))
        week_kinds = {str(t.get("kind") or "") for t in week_trades}
        earlier_kinds = {str(t.get("kind") or "") for t in earlier_trades}
        if week_kinds == {"option"} and earlier_kinds == {"equity"}:
            combo_sub = "Options + long-term stock sales"
        else:
            combo_sub = f"{closed} trades closed ({wins}W / {losses}L)"
        cards.append(
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'bgcolor="{_DIGEST_TILE}" style="background:{_DIGEST_TILE};'
            f'border:1px solid {_DIGEST_LINE};border-radius:12px;margin:0 0 12px;">'
            f'<tr><td style="padding:14px 16px;">'
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
            f'<td style="vertical-align:middle;">'
            f'<div style="font-family:{_DIGEST_UI};font-size:14px;font-weight:700;'
            f'color:{_DIGEST_INK};">Combined realized P&amp;L (closed)</div>'
            f'<div style="font-family:{_DIGEST_UI};font-size:12.5px;color:{_DIGEST_MUTED};'
            f'margin-top:2px;">{_html(combo_sub)}</div></td>'
            f'<td align="right" style="vertical-align:middle;">'
            f'{_digest_mono(_html(_digest_signed_money(combined)), size="18px", color=_digest_pnl_color(combined))}'
            f'</td></tr></table></td></tr></table>'
        )

    if dividends and not show_week and not show_earlier:
        cards.append(
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
            f'bgcolor="{_DIGEST_TILE}" style="background:{_DIGEST_TILE};'
            f'border:1px solid {_DIGEST_LINE};border-radius:12px;margin:0 0 12px;">'
            f'<tr><td style="padding:14px 16px;">'
            f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>'
            f'<td style="font-family:{_DIGEST_UI};font-size:14px;color:{_DIGEST_MUTED};">Dividends</td>'
            f'<td align="right">{_digest_mono(_html(_digest_signed_money(dividends)), size="18px", color=_DIGEST_GAIN)}</td>'
            f'</tr></table></td></tr></table>'
        )

    verdicts_html = ""
    if verdicts:
        cards_html = []
        for v in verdicts[:5]:
            tone, pill_style, pill = _verdict_pill(v.get("delta"))
            cards_html.append(
                f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
                f'bgcolor="{_DIGEST_TILE}" style="background:{_DIGEST_TILE};'
                f'border:1px solid {_DIGEST_LINE};border-left:3px solid {tone};'
                f'border-radius:10px;margin:0 0 8px;">'
                f'<tr><td style="padding:12px 12px 10px;">'
                f'<p style="margin:0 0 8px;font-family:{_DIGEST_UI};font-size:13.5px;'
                f'line-height:1.5;color:{_DIGEST_INK};word-break:break-word;">'
                f'<strong>{_html(v.get("symbol"))}</strong>: {_html(v.get("sentence"))}</p>'
                f'<p style="margin:0;text-align:right;">'
                f'<span style="display:inline-block;{pill_style}border-radius:999px;'
                f'font-family:{_DIGEST_UI};font-size:11.5px;font-weight:650;'
                f'padding:3px 8px;">{_html(pill)}</span></p>'
                f'</td></tr></table>'
            )
        verdicts_html = (
            f'<p style="margin:8px 0 4px;font-family:{_DIGEST_UI};font-size:15px;'
            f'font-weight:650;color:{_DIGEST_INK};">Verdicts that landed this week</p>'
            f'<p style="margin:0 0 10px;font-family:{_DIGEST_UI};font-size:12.5px;'
            f'color:{_DIGEST_MUTED};">Early closes, graded against the expiry outcome.</p>'
            f'{"".join(cards_html)}'
        )

    cta = (
        f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        f'style="margin:16px 0 0;"><tr><td align="center" bgcolor="{_DIGEST_BLUE}" '
        f'style="background:{_DIGEST_BLUE};border-radius:10px;">'
        f'<a href="{_html(dashboard_url)}" style="display:block;padding:12px 16px;'
        f'font-family:{_DIGEST_UI};font-size:15px;font-weight:700;color:{_DIGEST_PAGE};'
        f'text-decoration:none;">See the full breakdown</a>'
        f'</td></tr></table>'
    )
    html_body = _wrap_weekly_html(
        inner_html=intro + "".join(cards) + verdicts_html + cta,
        unsubscribe_url=_html(unsubscribe_url),
    )
    return subject, body, html_body


def send_weekly_summary_email(
    *,
    to: str,
    username: str,
    summary: Mapping,
    dashboard_url: str,
    unsubscribe_url: str,
) -> None:
    """Send the weekly recap. The HTML is ``build_weekly_summary_email``."""
    subject, body, html_body = build_weekly_summary_email(
        username=username,
        summary=summary,
        dashboard_url=dashboard_url,
        unsubscribe_url=unsubscribe_url,
    )
    send_email(
        to=to, subject=subject, body=body, html_body=html_body,
        headers=_unsubscribe_headers(unsubscribe_url), category="lifecycle",
    )


def send_weekly_preview_email(
    *,
    to: str,
    username: str,
    preview: Mapping,
    dashboard_url: str,
    unsubscribe_url: str,
) -> None:
    """Look-ahead email: what's on the calendar for the coming weeks.

    ``preview`` keys (all optional, each a list of short strings):
      earnings, expirations, ex_dividends.
    """
    subject = "Your HappyTrader week ahead"
    earnings = list(preview.get("earnings") or [])
    expirations = list(preview.get("expirations") or [])
    ex_divs = list(preview.get("ex_dividends") or [])

    def _txt_block(title, items):
        if not items:
            return []
        return [f"{title}:"] + [f"  • {it}" for it in items] + [""]

    lines = [f"Hi {username},", "", "Here's what's on your radar:", ""]
    lines += _txt_block("Upcoming earnings (≤14d)", earnings)
    lines += _txt_block("Options expiring (≤14d)", expirations)
    lines += _txt_block("Projected ex-dividends (≤30d)", ex_divs)
    if not (earnings or expirations or ex_divs):
        lines += ["Nothing major on the calendar — a quiet stretch ahead.", ""]
    lines += [f"Open Overview: {dashboard_url}", "", "— HappyTrader", ""]
    body = "\n".join(lines)

    def _html_block(title, items):
        if not items:
            return ""
        lis = "".join(f'<li style="margin:2px 0;color:#1a1a2e;font-size:14px;">{it}</li>' for it in items)
        return (
            f'<p style="margin:16px 0 4px;color:#9aa0a6;font-size:13px;font-weight:600;'
            f'text-transform:uppercase;letter-spacing:.04em;">{title}</p>'
            f'<ul style="margin:0;padding-left:18px;">{lis}</ul>'
        )

    blocks = (
        _html_block("Upcoming earnings (≤14d)", earnings)
        + _html_block("Options expiring (≤14d)", expirations)
        + _html_block("Projected ex-dividends (≤30d)", ex_divs)
    )
    if not blocks:
        blocks = '<p style="color:#3c4043;font-size:15px;">Nothing major on the calendar — a quiet stretch ahead.</p>'
    html_body = _wrap_html(
        title="Your week ahead",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username}, here\'s what\'s on your radar.</p>'
            f"{blocks}"
            f'<p style="margin:20px 0 0;"><a href="{dashboard_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Open Overview</a></p>'
        ),
        unsubscribe_url=unsubscribe_url,
    )
    send_email(
        to=to, subject=subject, body=body, html_body=html_body,
        headers=_unsubscribe_headers(unsubscribe_url), category="lifecycle",
    )


# ---------------------------------------------------------------------------
# Reverse-trial lifecycle (see app/plan.py + app/plan_lifecycle_cli.py).
# All four are TRANSACTIONAL account-state notices — always sent, no opt-out —
# and keep the register factual: state the dates and what changes, never
# pressure copy.
# ---------------------------------------------------------------------------


def send_trial_week_left_email(
    *,
    to: str,
    username: str,
    days_left: int,
    frozen_on: str,
    pricing_url: str,
) -> None:
    """Day ~23: one week of full access left."""
    days = max(1, int(days_left or 0))
    day_phrase = f"{days} day" + ("s" if days != 1 else "")
    subject = f"{day_phrase} of full access left on your trial"
    body = (
        f"Hi {username},\n\n"
        f"Your HappyTrader trial has {day_phrase} left. On {frozen_on} your "
        "mirror freezes: every page stays readable, but daily syncs stop and "
        "no new trades, marks, or verdicts are recorded.\n\n"
        f"To keep it updating, see plans here: {pricing_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="One week of full access left",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            f'<p style="color:#3c4043;font-size:15px;">Your trial has <strong>{day_phrase}</strong> left. '
            f"On <strong>{frozen_on}</strong> your mirror freezes: every page stays readable, but daily "
            "syncs stop and no new trades, marks, or verdicts are recorded.</p>"
            f'<p style="margin:24px 0;"><a href="{pricing_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Keep my mirror updating</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body, category="lifecycle")


def send_trial_frozen_email(
    *,
    to: str,
    username: str,
    disconnect_on: str,
    pricing_url: str,
) -> None:
    """Day 30: the mirror froze today."""
    subject = "Your mirror is now frozen — your data is safe"
    body = (
        f"Hi {username},\n\n"
        "Your HappyTrader trial ended today, so your mirror stopped updating. "
        "Everything you built stays readable — positions, reviews, your "
        "trading profile — it just no longer moves with the market.\n\n"
        f"Your broker connection stays in place until {disconnect_on}; "
        "subscribe before then and syncing resumes instantly with no gap to "
        "repair.\n\n"
        f"See plans: {pricing_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Your mirror is now frozen",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            '<p style="color:#3c4043;font-size:15px;">Your trial ended today, so your mirror '
            "stopped updating. Everything you built stays readable — positions, reviews, your "
            "trading profile — it just no longer moves with the market.</p>"
            f'<p style="color:#3c4043;font-size:15px;">Your broker connection stays in place until '
            f"<strong>{disconnect_on}</strong>; subscribe before then and syncing resumes instantly "
            "with no gap to repair.</p>"
            f'<p style="margin:24px 0;"><a href="{pricing_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Resume my mirror</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body, category="lifecycle")


def send_disconnect_warning_email(
    *,
    to: str,
    username: str,
    disconnect_on: str,
    pricing_url: str,
) -> None:
    """Day ~53: broker connection removed in 7 days."""
    subject = f"Your broker connection will be removed on {disconnect_on}"
    body = (
        f"Hi {username},\n\n"
        f"Your mirror has been frozen since your trial ended. On {disconnect_on} "
        "we'll remove your broker connection entirely. Your data and history "
        "stay safe either way — but after that date, resuming means "
        "reconnecting your broker, and the days in between are a permanent "
        "gap in your daily record.\n\n"
        f"Subscribe before then and syncing resumes instantly: {pricing_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Broker connection removal in 7 days",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            f'<p style="color:#3c4043;font-size:15px;">On <strong>{disconnect_on}</strong> we\'ll remove '
            "your broker connection entirely. Your data and history stay safe either way — but after "
            "that date, resuming means reconnecting your broker, and the days in between are a "
            "permanent gap in your daily record.</p>"
            f'<p style="margin:24px 0;"><a href="{pricing_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Resume before the removal</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body, category="lifecycle")


def send_disconnected_email(
    *,
    to: str,
    username: str,
    pricing_url: str,
) -> None:
    """Day 60: the disconnect happened."""
    subject = "Your broker connection was removed — your history is preserved"
    body = (
        f"Hi {username},\n\n"
        "As scheduled, we removed your broker connection today. Your complete "
        "history — every trade, review, and profile insight — is preserved "
        "and stays readable whenever you sign in.\n\n"
        "If you come back: subscribe, reconnect your broker in a minute, and "
        "your mirror picks up where it left off (with a gap for the days it "
        "was offline).\n\n"
        f"See plans: {pricing_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="Broker connection removed",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            '<p style="color:#3c4043;font-size:15px;">As scheduled, we removed your broker connection '
            "today. Your complete history — every trade, review, and profile insight — is preserved "
            "and stays readable whenever you sign in.</p>"
            '<p style="color:#3c4043;font-size:15px;">If you come back: subscribe, reconnect your '
            "broker in a minute, and your mirror picks up where it left off (with a gap for the days "
            "it was offline).</p>"
            f'<p style="margin:24px 0;"><a href="{pricing_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">See plans</a></p>'
        ),
    )
    send_email(to=to, subject=subject, body=body, html_body=html_body, category="lifecycle")


def send_reengagement_email(
    *,
    to: str,
    username: str,
    days_away: int,
    dashboard_url: str,
    unsubscribe_url: str,
) -> None:
    """Gentle nudge for a user who hasn't logged in for a while."""
    subject = "Your trades are still moving — see what changed"
    body = (
        f"Hi {username},\n\n"
        f"It's been about {days_away} days since you last checked in. Your "
        "positions kept moving while you were away — opens, closes, dividends, "
        "and expirations are all waiting in your Overview.\n\n"
        f"Pick up where you left off: {dashboard_url}\n\n"
        "— HappyTrader\n"
    )
    html_body = _wrap_html(
        title="See what changed while you were away",
        inner_html=(
            f'<p style="color:#3c4043;font-size:15px;">Hi {username},</p>'
            f'<p style="color:#3c4043;font-size:15px;">It\'s been about <strong>{days_away} days</strong> '
            "since you last checked in. Your positions kept moving while you were away — opens, "
            "closes, dividends, and expirations are all waiting in your Overview.</p>"
            f'<p style="margin:24px 0;"><a href="{dashboard_url}" '
            f'style="background:{_ACCENT};color:#fff;text-decoration:none;padding:12px 22px;'
            'border-radius:8px;font-weight:600;display:inline-block;">Pick up where you left off</a></p>'
        ),
        unsubscribe_url=unsubscribe_url,
    )
    send_email(
        to=to, subject=subject, body=body, html_body=html_body,
        headers=_unsubscribe_headers(unsubscribe_url), category="lifecycle",
    )
