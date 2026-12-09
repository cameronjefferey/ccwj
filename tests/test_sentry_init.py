"""Production calls sentry_sdk.init when SENTRY_DSN is set.

CI does not set that variable, so a sentry-sdk release can remove an
option and stay green here while Render crashes at import. This test
inits with the same kwargs as app/__init__.py.
"""

import sentry_sdk
from sentry_sdk.integrations.flask import FlaskIntegration

from app import _scrub_sentry_event, _sentry_traces_sample_rate


def test_sentry_init_accepts_app_kwargs():
    sentry_sdk.init(
        dsn="https://public@example.invalid/1",
        integrations=[FlaskIntegration()],
        send_default_pii=False,
        traces_sample_rate=_sentry_traces_sample_rate(),
        before_send=_scrub_sentry_event,
    )
    try:
        client = sentry_sdk.get_client()
        assert client.options["send_default_pii"] is False
    finally:
        sentry_sdk.get_client().close()
