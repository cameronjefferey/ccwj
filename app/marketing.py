"""Marketing, static, onboarding, and health-check routes.

Everything here is either logged-out surface (landing, pricing, FAQ,
privacy/terms, sitemap/robots, feature pages), lightweight infra
(healthz probes, ping), or the pre-data onboarding flow (get-started,
feedback, onboarding survey, Pro waitlist). Get-started asks whether
any linked tenant already has positions or an account balance.

Extracted verbatim from app/routes.py (routes.py refactor, Aug 2026).
Routes register on import via @app.route — endpoint names unchanged.
"""

from flask import (
    abort, flash, g, make_response, redirect, render_template, request, Response, url_for,
)
from flask_login import login_required, current_user

from app import app
from app.extensions import limiter
from app.models import get_tenant_ids_for_user
from app.learn_catalog import sitemap_paths as _learn_sitemap_paths
from app.learn_replay import sitemap_paths as _replay_sitemap_paths


# ------------------------------------------------------------------
# Feature pages for marketing (logged-out)
# ------------------------------------------------------------------
FEATURES = {
    "strategy-auto-detection": {
        "title": "Strategy auto-detection",
        "subtitle": "Every position classified automatically—no manual tagging.",
        "demo_partial": "features/_demo_strategy.html",
        "value_bullets": [
            "Covered Calls, Cash-Secured Puts, Wheels, spreads, and Buy and Hold—all identified from your trade data.",
            "See exactly which strategies drive your returns and which drain performance.",
            "Stop guessing. Know whether the Wheel is outperforming CSPs for your portfolio.",
        ],
    },
    "ai-trading-insights": {
        "title": "AI trading insights",
        "subtitle": "Personalized analysis of your trading style and performance.",
        "demo_partial": "features/_demo_insights.html",
        "value_bullets": [
            "Get a data-driven overview: what's working, what's leaking, and why.",
            "Observations grounded in your actual trades—not generic advice.",
            "The 'wow' moment when the app shows it truly understands your trading.",
        ],
    },
    "performance-charts": {
        "title": "Performance charts",
        "subtitle": "Cumulative P&L over time, broken down by equity, options, and dividends.",
        "demo_partial": "features/_demo_charts.html",
        "value_bullets": [
            "Visualize your progress. See how each strategy contributes over time.",
            "Portfolio-wide and per-account charts so nothing stays hidden.",
            "The full picture—not just today's balance, but the journey.",
        ],
    },
    "position-detail": {
        "title": "Position detail",
        "subtitle": "Drill into any symbol: trades, strategies, and cumulative P&L.",
        "demo_partial": "features/_demo_position.html",
        "value_bullets": [
            "Click any symbol to see its full story: every trade, every strategy, every dollar.",
            "Understand why a position performed the way it did—before your next move.",
            "Trade history, current positions, and charts in one place.",
        ],
    },
    "multi-account": {
        "title": "Multi-account",
        "subtitle": "Track every brokerage account in one place.",
        "demo_partial": "features/_demo_multiaccount.html",
        "value_bullets": [
            "IRA, taxable, joint—see portfolio-wide metrics and per-account breakdowns.",
            "Filter by account on every view: positions, tax center, performance.",
            "One dashboard. All your accounts.",
        ],
    },
}


@app.route("/features/<slug>")
def feature_detail(slug):
    """Feature detail page with demo and value prop."""
    if slug == "ai-trading-insights" and not app.config.get("INSIGHTS_ENABLED", True):
        abort(404)
    feature = FEATURES.get(slug)
    if not feature:
        abort(404)
    return render_template(
        "features/detail.html",
        title=feature["title"],
        feature=feature,
        all_features=FEATURES,
        current_slug=slug,
    )


@app.route("/pricing")
def pricing():
    """Plans page: reverse trial, the frozen free tier, and Pro checkout.

    ``subscription`` lets the Pro card show "Manage subscription" instead of a
    second Subscribe button for someone who already pays.
    """
    subscription = None
    try:
        if current_user.is_authenticated:
            from app.billing import stripe_enabled, subscription_summary

            if stripe_enabled():
                subscription = subscription_summary(current_user.id)
    except Exception:
        subscription = None

    trial_card = None
    try:
        if current_user.is_authenticated:
            from app.plan import trial_card_context

            trial_card = trial_card_context(current_user.id)
    except Exception:
        trial_card = None

    from app.plan import pricing_story

    subscribe_offer = None
    try:
        if current_user.is_authenticated:
            from app.early_broker import subscribe_offer_for_user

            prior_status = (subscription or {}).get("status") if subscription else None
            subscribe_offer = subscribe_offer_for_user(
                current_user.id, prior_subscription_status=prior_status,
            )
    except Exception:
        subscribe_offer = None

    return render_template(
        "pricing.html",
        title="Pricing",
        subscription=subscription,
        trial_card=trial_card,
        pricing_story=pricing_story(trial_card),
        subscribe_offer=subscribe_offer,
    )


@app.route("/pro/waitlist", methods=["POST"])
def pro_waitlist():
    """Add an email (or current user) to the Pro tier waitlist."""
    from app.models import add_pro_waitlist_entry
    from app.utils import demo_block_writes

    # Demo: every visitor would be 'demo' on the waitlist, which is noise
    # and would confuse outreach later.
    blocked = demo_block_writes("joining the Pro waitlist")
    if blocked:
        return blocked

    email = (request.form.get("email") or "").strip().lower()
    user_id = current_user.id if current_user.is_authenticated else None

    if not user_id and not email:
        flash("Enter an email address so we can notify you.", "warning")
        return redirect(url_for("pricing"))

    if not user_id:
        # Light email validation
        if "@" not in email or "." not in email or len(email) > 320:
            flash("That email doesn't look right. Try again?", "warning")
            return redirect(url_for("pricing"))

    try:
        add_pro_waitlist_entry(user_id=user_id, email=email or None)
        flash("You're on the waitlist. We'll be in touch when Pro is ready.", "success")
    except Exception as exc:
        app.logger.exception("Pro waitlist signup failed: %s", exc)
        flash("Couldn't add you to the waitlist right now. Try again in a moment.", "danger")

    return redirect(url_for("pricing"))


# ------------------------------------------------------------------
# Beta feedback inbox
# ------------------------------------------------------------------


def compose_feedback_body(
    notes: str,
    *,
    topic: str = "",
    broker: str = "",
    username: str = "",
    offer_samples: bool | None = None,
) -> str:
    """Join a structured request (topic + broker) with free-text notes.

    The upload-page "request this brokerage's CSV export" form sends
    ``topic`` / ``broker`` so the admin inbox gets a labeled request even
    when the user leaves the notes blank. The footer Send-Feedback modal
    never sends those fields, so this is a no-op and returns ``notes``.
    ``offer_samples`` is the upload-page checkbox (willing to send the first
    real export files so we can write a parser); ignored for footer feedback.
    """
    notes = (notes or "").strip()
    topic = (topic or "").strip()
    broker = (broker or "").strip()
    username = (username or "").strip()
    if not topic and not broker:
        return notes
    parts = []
    if topic:
        parts.append(topic)
    if broker:
        parts.append(f"Broker: {broker}")
    if username:
        parts.append(f"HappyTrader user: {username}")
    if offer_samples is not None:
        parts.append(
            "Willing to provide sample CSVs: yes"
            if offer_samples
            else "Willing to provide sample CSVs: no"
        )
    if notes:
        parts.extend(["", "Additional notes:", notes])
    return "\n".join(parts).strip()


@app.route("/feedback", methods=["POST"])
@limiter.limit("5 per minute; 30 per hour")
def submit_feedback():
    """
    Footer Send-Feedback button posts here.

    Anonymous users CAN submit (we capture their IP for spam triage) so
    a tester who hits a 500 on a logged-out page can still report it.
    Demo user is allowed — feedback from the demo seat is signal, not
    noise. We hard-cap the body at 4 KB in the model layer.

    Returns JSON for XHR clients (the modal uses fetch) and redirects
    for plain form submits so the route degrades gracefully without JS.
    """
    from app.models import save_feedback

    notes = (request.form.get("body") or request.form.get("message") or "").strip()
    topic = (request.form.get("topic") or "").strip()
    broker = (request.form.get("broker") or "").strip()
    page_path = (request.form.get("page_path") or request.referrer or "")[:512]

    user_id = current_user.id if current_user.is_authenticated else None
    username = current_user.username if current_user.is_authenticated else None

    offer_samples = None
    if topic or broker:
        offer_samples = (request.form.get("offer_samples") or "").strip().lower() in (
            "1", "on", "true", "yes",
        )

    body = compose_feedback_body(
        notes,
        topic=topic,
        broker=broker,
        username=username or "",
        offer_samples=offer_samples,
    )

    wants_json = (
        request.accept_mimetypes.best == "application/json"
        or request.headers.get("X-Requested-With", "") == "XMLHttpRequest"
    )

    if not body:
        if wants_json:
            return {"ok": False, "error": "Tell us what's up — the message can't be empty."}, 400
        flash("Tell us what's up — the message can't be empty.", "warning")
        return redirect(request.referrer or url_for("index"))

    new_id = save_feedback(
        user_id=user_id,
        username=username,
        body=body,
        page_path=page_path or None,
        user_agent=(request.headers.get("User-Agent") or "")[:512] or None,
        ip_address=request.remote_addr,
    )

    if new_id is None:
        if wants_json:
            return {"ok": False, "error": "We couldn't save that just now. Try again in a minute."}, 500
        flash("We couldn't save that just now. Try again in a minute.", "danger")
        return redirect(request.referrer or url_for("index"))

    try:
        from app.ops_notify import notify_event
        snippet = " ".join((body or "").split())[:180]
        notify_event(
            "feedback",
            username=username,
            who=f"@{username}" if username else "someone",
            snippet=snippet,
        )
    except Exception:
        pass

    if wants_json:
        return {"ok": True, "id": new_id}
    flash("Thanks — feedback received. We read every message.", "success")
    return redirect(request.referrer or url_for("index"))


# ------------------------------------------------------------------
# Onboarding survey (multi-section wizard during first sync wait)
# ------------------------------------------------------------------
#
# Posted by the wizard on /sync/processing. Every question is optional:
# whatever was answered is packaged into a single JSONB blob via
# save_onboarding_response, and the route returns JSON. A blank submit
# still saves (empty object) so the survey does not come back. The
# form-side JS swaps to a thank-you note on success and clears the
# "hold redirect" flag so the sync poll on the same page can take
# the user to Daily Review.

# Answer keys the wizard may post. None are required. Free-text "_other"
# siblings are saved only when present. The list lives next to the route
# (not in models.py) on purpose: the form's contract is a request-layer
# concern, while the storage shape is a single JSONB blob — see AGENTS.md
# note on JSONB-flexibility for this table.
_ONBOARDING_ANSWER_KEYS: tuple[str, ...] = (
    "why_here",
    "brokers",
    "trading_years",
    "primary_style",
    "trade_frequency",
    "position_count",
    "best_at",
    "worst_at",
    "help_most",
    "one_thing",
)

# Every survey question is multiple-select. The form posts
# ``name="<key>[]"``. The weekly-email toggle and the free-text
# ``one_thing`` line are not in this set.
_ONBOARDING_MULTI_KEYS: frozenset[str] = frozenset({
    "why_here",
    "brokers",
    "trading_years",
    "primary_style",
    "trade_frequency",
    "position_count",
    "best_at",
    "worst_at",
    "help_most",
})

# Optional adjunct keys — saved only when present and non-empty.
_ONBOARDING_OPTIONAL_KEYS: tuple[str, ...] = (
    "why_here_other",
    "brokers_other",
    "best_at_other",
    "worst_at_other",
    "help_most_other",
)

_ONBOARDING_MAX_FIELD_LEN = 1000


@app.route("/dev/onboarding")
def dev_onboarding_preview():
    """Click through the first-sync survey without signing up or syncing.

    Local Flask only (``app.debug``). Answers are not saved. 404 everywhere
    else so this never ships as a public page.
    """
    if not app.debug:
        abort(404)
    return render_template(
        "sync_processing.html",
        title="Onboarding preview",
        expected_minutes=25,
        head_sha=None,
        done_url=url_for("dev_onboarding_preview"),
        show_onboarding=True,
        connecting=False,
        early_broker=None,
        onboarding_preview=True,
    )


@app.route("/onboarding/why-here", methods=["POST"])
@login_required
@limiter.limit("10 per minute; 60 per hour")
def submit_onboarding_why_here():
    """Save the wizard's full answer set for the current user (upsert)."""
    from app.models import save_onboarding_response

    wants_json = (
        request.accept_mimetypes.best == "application/json"
        or request.headers.get("X-Requested-With", "") == "XMLHttpRequest"
    )

    answers: dict[str, object] = {}
    skipped = (request.form.get("skipped") or "").strip() == "1"
    if skipped:
        # A skip is a finished survey. It must not also flip the weekly
        # email toggle, which is absent from this short post.
        answers = {"skipped": True}
        ok = save_onboarding_response(user_id=current_user.id, answers=answers)
        if not ok:
            msg = "We couldn't save that just now. Try again in a minute."
            if wants_json:
                return {"ok": False, "error": msg}, 500
            flash(msg, "danger")
            return redirect(request.referrer or url_for("index"))
        if wants_json:
            return {"ok": True}
        return redirect(request.referrer or url_for("weekly_review"))

    # Checkbox groups and the free-text line. Every question is optional
    # — a missing key is simply omitted. Multi-selects post as
    # ``name="<key>[]"``; also accept the bare name.
    for key in _ONBOARDING_ANSWER_KEYS:
        if key in _ONBOARDING_MULTI_KEYS:
            vals = request.form.getlist(f"{key}[]") or request.form.getlist(key)
            cleaned = [v.strip()[:_ONBOARDING_MAX_FIELD_LEN] for v in vals if v and v.strip()]
            if cleaned:
                answers[key] = cleaned
        else:
            v = (request.form.get(key) or "").strip()
            if v:
                answers[key] = v[:_ONBOARDING_MAX_FIELD_LEN]

    # Free-text adjuncts (the "Something else: ___" boxes).
    for key in _ONBOARDING_OPTIONAL_KEYS:
        v = (request.form.get(key) or "").strip()
        if v:
            answers[key] = v[:_ONBOARDING_MAX_FIELD_LEN]

    ok = save_onboarding_response(user_id=current_user.id, answers=answers)
    if not ok:
        msg = "We couldn't save that just now. Try again in a minute."
        if wants_json:
            return {"ok": False, "error": msg}, 500
        flash(msg, "danger")
        return redirect(request.referrer or url_for("index"))

    # Weekly summary email opt-out toggle from the onboarding wizard.
    # The checkbox ships checked (opt-out): present => opted in, absent =>
    # the user turned it off before finishing. Mirrors the Weekly summary
    # control on the profile notifications tab (digest_email).
    try:
        from app.models import update_user_profile

        update_user_profile(
            current_user.id,
            digest_email=(request.form.get("digest_email") == "on"),
        )
    except Exception as exc:  # pragma: no cover - best-effort, non-blocking
        app.logger.warning("onboarding digest_email opt-in save failed: %s", exc)

    if wants_json:
        return {"ok": True}
    flash("Thanks — saved.", "success")
    return redirect(request.referrer or url_for("index"))


@app.route("/faq")
def faq():
    """FAQ page for marketing."""
    return render_template("faq.html", title="FAQ")


@app.route("/privacy")
def privacy():
    """Plain-English privacy policy."""
    return render_template("privacy.html", title="Privacy")


@app.route("/terms")
def terms():
    """Plain-English terms of service."""
    return render_template("terms.html", title="Terms")


@app.route("/contact")
def contact():
    """Contact / support page."""
    return render_template("contact.html", title="Contact")


@app.route("/docs")
@app.route("/docs/")
def docs_redirect():
    """No public docs site. FAQ is the help surface visitors already have."""
    return redirect(url_for("faq"), code=301)


@app.route("/blog")
@app.route("/blog/")
def blog_redirect():
    """No public blog. Send the bookmark to the landing page.

    ``url_for('index')`` builds ``/index`` (the alias registered first).
    ``/`` is the canonical home URL.
    """
    return redirect("/", code=301)


@app.route("/sitemap.xml")
def sitemap():
    """Simple sitemap for SEO."""
    base = request.url_root.rstrip("/")
    pages = [
        ("", "daily", "1.0"),
        ("/pricing", "monthly", "0.8"),
        ("/faq", "monthly", "0.7"),
    ]
    for slug in FEATURES:
        if slug == "ai-trading-insights" and not app.config.get("INSIGHTS_ENABLED", True):
            continue
        pages.append((f"/features/{slug}", "monthly", "0.7"))
    pages.extend(_learn_sitemap_paths())
    pages.extend(_replay_sitemap_paths())
    xml = '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    for path, freq, prio in pages:
        xml += f"  <url><loc>{base}{path}</loc><changefreq>{freq}</changefreq><priority>{prio}</priority></url>\n"
    xml += "</urlset>"
    return Response(xml, mimetype="application/xml")


@app.route("/favicon.ico")
def favicon():
    """Browsers request /favicon.ico even when an SVG icon is linked."""
    return app.send_static_file("favicon.ico")


@app.route("/sw.js")
def service_worker():
    """Serve the service worker from the ORIGIN ROOT so its scope covers the
    whole app (a worker served under /static/ could only control /static/).
    no-cache so a deploy's new worker version is picked up on next visit."""
    resp = app.send_static_file("sw.js")
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.route("/offline")
def offline():
    """Offline fallback for the PWA — precached by the service worker at
    install and served on navigation when the network is unreachable."""
    return render_template("offline.html")


# AI crawler/training user-agents (Sep 2026). Compliance is voluntary/
# best-effort on the crawler's side — this does NOT stop a human from
# screenshotting a public page and pasting it into an AI chat (nothing
# server-side can). It DOES stop these specific bots' own automated
# fetches, which is the actual attack surface robots.txt can address.
# Keep the generic "User-agent: *" block below unchanged for normal
# search engines (Google, Bing) — this is an ADDITIONAL block, not a
# replacement.
_AI_CRAWLER_USER_AGENTS = (
    "GPTBot",              # OpenAI
    "ChatGPT-User",        # OpenAI (on-demand browsing)
    "OAI-SearchBot",       # OpenAI search
    "ClaudeBot",           # Anthropic
    "Claude-Web",          # Anthropic (legacy)
    "anthropic-ai",        # Anthropic
    "CCBot",               # Common Crawl (feeds many LLM training sets)
    "Google-Extended",     # Google Gemini training (separate from Googlebot)
    "PerplexityBot",       # Perplexity
    "Bytespider",          # ByteDance/TikTok
    "Amazonbot",           # Amazon
    "Applebot-Extended",   # Apple Intelligence training (separate from Applebot)
    "Meta-ExternalAgent",  # Meta AI
    "Diffbot",             # scraping-as-a-service, commonly resold to AI pipelines
)


@app.route("/robots.txt")
def robots():
    """Basic robots.txt for crawlers, plus explicit AI-crawler disallows."""
    base = request.url_root.rstrip("/")
    ai_blocks = "".join(
        f"User-agent: {ua}\nDisallow: /\n" for ua in _AI_CRAWLER_USER_AGENTS
    )
    return Response(
        f"User-agent: *\nAllow: /\nDisallow: /positions\nDisallow: /upload\nDisallow: /insights\nDisallow: /settings\nDisallow: /accounts\nDisallow: /symbols\nDisallow: /position/\nSitemap: {base}/sitemap.xml\n\n"
        f"{ai_blocks}",
        mimetype="text/plain",
    )


@app.route("/")
@app.route("/index")
def index():
    """Public landing page, or redirect to weekly review (home) if logged in."""
    if current_user.is_authenticated:
        return redirect(url_for("weekly_review"))
    from app.marketing_videos import (
        catch_stories,
        hero_video,
        resolve_learn_url,
        story_steps,
        trade_stories,
    )

    return render_template(
        "landing.html",
        title="Home",
        hero_video=hero_video(),
        story_steps=story_steps(),
        trade_stories=trade_stories(),
        catch_stories=catch_stories(),
        learn_url=resolve_learn_url(),
    )


@app.route("/start")
@limiter.limit("120 per minute; 3000 per hour")
def campaign_start():
    """Reddit (and any other) campaign landing page. Not the homepage.

    Logged-in visitors go to Overview so a return click does not replay
    the pitch. Anonymous visits are logged once per ad, not per refresh.
    """
    if current_user.is_authenticated:
        return redirect(url_for("weekly_review"))
    from app.campaign import CTA_PLACES, attach_cookie, begin_visit, utm_query

    g.campaign_pixel_event = "PageVisit"
    attr = begin_visit()
    resp = make_response(render_template(
        "start.html",
        title="Your broker shows the number",
        utm_query=utm_query(request.args),
        cta_places=CTA_PLACES,
    ))
    return attach_cookie(resp, attr)


@app.route("/start/go/<dest>")
@app.route("/start/go/<dest>/<place>")
@limiter.limit("60 per minute; 600 per hour")
def campaign_go(dest, place=None):
    """Count a Sign up or Demo click, then send them on.

    ``place`` is which button on /start (hero, chart, profile, …).
    """
    from app.campaign import CLICK_EVENTS, CTA_PLACES, attach_cookie, log_click

    event = CLICK_EVENTS.get(dest)
    if event is None or (place is not None and place not in CTA_PLACES):
        abort(404)
    if dest == "signup" and not app.config.get("SIGNUP_ENABLED", True):
        abort(404)
    attr = log_click(event, place=place)
    target = url_for("signup") if dest == "signup" else url_for("demo_start")
    return attach_cookie(redirect(target), attr)


@app.route("/version")
def version():
    """Deploy identity. Does not touch Postgres or BigQuery.

    ``/healthz`` stays the plain-text probe Render already calls. This
    route is the one a person can curl to see which commit is serving.
    """
    from flask import jsonify

    from app.build_info import BOOTED_AT, deploy_commit

    response = jsonify({
        "commit": deploy_commit(),
        "booted_at": BOOTED_AT,
    })
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route("/healthz")
def healthz():
    """Liveness probe — does NOT touch DB or BigQuery so it stays green even
    if Postgres is briefly unreachable. Render uses this to know the worker
    process itself is alive.

    The body also reports whether Sentry is wired (a boolean, not the DSN)
    so error-monitoring coverage is verifiable from the outside — Render's
    MCP/API can't read env vars, and a missing SENTRY_DSN otherwise fails
    silent (the init is env-gated in app/__init__.py).
    """
    import os as _os
    sentry_on = "on" if (_os.environ.get("SENTRY_DSN", "").strip()) else "off"
    return (
        f"ok sentry={sentry_on}",
        200,
        {"Content-Type": "text/plain", "Cache-Control": "no-store"},
    )


@app.route("/healthz/db")
def healthz_db():
    """Readiness probe — confirms Postgres pool can hand out a connection
    in well under gunicorn's request timeout. Returns 503 fast on failure
    rather than hanging the request."""
    from app.db import get_conn
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return ("ok", 200, {"Content-Type": "text/plain", "Cache-Control": "no-store"})
    except Exception as exc:
        app.logger.warning("healthz/db failed: %s", exc)
        return (f"db_unavailable: {exc.__class__.__name__}", 503,
                {"Content-Type": "text/plain", "Cache-Control": "no-store"})


def onboarding_warehouse_ready(tenant_ids) -> bool:
    """True when any linked tenant has positions or an account balance.

    Cash-only accounts never appear in ``positions_summary``. Same rule
    as the data-ready email: a balance row is enough to leave the
    still-syncing screen.
    """
    ids = [t for t in (tenant_ids or []) if t]
    if not ids:
        return False
    try:
        from app.cache_ops import warehouse_tenants_present
        return bool(warehouse_tenants_present(ids))
    except Exception as exc:
        app.logger.warning("get_started warehouse check failed: %s", exc)
        return False


@app.route("/get-started/paper", methods=["POST"])
@login_required
def get_started_paper():
    """Choosing the paper route stores Simple view, then opens Practice.

    A Simple or Full click in Settings is left as the user set it.
    """
    from app.paper_accounts import apply_learning_view

    try:
        apply_learning_view(current_user.id)
    except Exception as exc:
        app.logger.warning("paper route did not store simple view: %s", exc)
    return redirect(url_for("paper_practice"))


@app.route("/get-started")
@login_required
def get_started():
    """Broker-first onboarding.

    No SnapTrade brokerage yet: Connect brokerage is the primary action,
    skip-to-overview is secondary, and CSV is a quiet link for older
    history. Already connected, with warehouse rows: the former
    /first-look profile, plus Connect another account. Connected but
    still waiting on data: a manage path with Connect another account
    prominent. /first-look 301s here.
    """
    from app.utils import is_demo_user
    # The public demo already has a mirror. Get started is the
    # first-run connect screen, and a demo session has no SnapTrade
    # user of its own, so that screen used to ask the visitor to
    # connect a brokerage.
    if is_demo_user():
        return redirect(url_for("weekly_review"))

    tenant_ids = get_tenant_ids_for_user(current_user.id) or []
    has_uploaded = len(tenant_ids) > 0

    # Positions OR account balances. A cash-only account never appears in
    # positions_summary; the data-ready email already treats a balance row
    # as "Overview can show this." A BQ miss stays False so the page keeps
    # the still-syncing copy instead of claiming the account is ready.
    has_data = onboarding_warehouse_ready(tenant_ids)

    snaptrade_enabled = False
    snaptrade_connected = False
    snaptrade_full_history_days = 1825
    snaptrade_routine_days = 60
    try:
        from app.snaptrade import (
            snaptrade_enabled as _snaptrade_enabled_fn,
            _routine_lookback_days,
            SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS,
        )
        from app.models import get_snaptrade_accounts as _get_snaptrade_accounts

        snaptrade_enabled = bool(_snaptrade_enabled_fn())
        snaptrade_full_history_days = int(SNAPTRADE_FULL_HISTORY_LOOKBACK_DAYS)
        snaptrade_routine_days = int(_routine_lookback_days())
        snaptrade_connected = bool(_get_snaptrade_accounts(current_user.id))
    except Exception as exc:
        app.logger.warning(
            "get_started snaptrade enable check failed for user_id=%s: %s",
            current_user.id, exc,
        )

    # A later visit with warehouse rows still gets the trading profile.
    # The page the survey (or a first CSV) just opened is not that
    # profile: it has to say the data is in and offer Overview.
    # No brokerage yet — including CSV-only — stays on the broker-first
    # empty state instead of that dense profile.
    from_sync = (request.args.get("from_sync") or "").strip() == "1"
    from_upload = (request.args.get("from_upload") or "").strip() == "1"
    from_pipeline = from_sync or from_upload
    if snaptrade_connected and has_data and not from_pipeline:
        from app.first_look import render_first_look_view
        rendered = render_first_look_view()
        if rendered is not None:
            return rendered

    from app.early_broker import early_broker_notice_for_user
    # No brokerage yet: the first screen is a choice. path=broker is the
    # existing read-only connect step, after they pick "see how I trade."
    show_start_choice = (request.args.get("path") or "") != "broker"
    return render_template(
        "get_started.html",
        title="Get Started",
        has_uploaded=has_uploaded,
        has_data=has_data,
        snaptrade_enabled=snaptrade_enabled,
        snaptrade_connected=snaptrade_connected,
        from_upload=from_upload,
        show_start_choice=show_start_choice,
        snaptrade_full_history_days=snaptrade_full_history_days,
        snaptrade_routine_days=snaptrade_routine_days,
        early_broker=early_broker_notice_for_user(current_user.id),
    )


@app.route("/ping")
@limiter.exempt
def ping():
    return "Flask app is alive"
