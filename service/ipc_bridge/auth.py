"""Single static Bearer token authentication for the IPC bridge HTTP surface."""
import json
import secrets
import threading
import time
import uuid


MIN_TOKEN_LENGTH = 32
UNAUTHORIZED_BODY = json.dumps(
    {"error": {"code": "UNAUTHORIZED", "message": "Invalid or missing authentication token"}},
    separators=(",", ":"),
).encode("utf-8")
UNAUTHORIZED_HEADERS = (
    (b"content-type", b"application/json; charset=utf-8"),
    (b"www-authenticate", b"Bearer"),
    (b"content-length", str(len(UNAUTHORIZED_BODY)).encode("ascii")),
)
_BEARER_PREFIX = b"Bearer "


def validate_token(token, env_name="QMT_BRIDGE_TOKEN"):
    """Validate a static Bearer token without exposing its value in error messages."""
    if not isinstance(token, str) or not token:
        raise ValueError("{} must be a non-empty string".format(env_name))
    if any(ch.isspace() for ch in token):
        raise ValueError("{} must not contain whitespace".format(env_name))
    if not all(0x21 <= ord(ch) <= 0x7E for ch in token):
        raise ValueError("{} must contain only printable ASCII characters".format(env_name))
    if len(token) < MIN_TOKEN_LENGTH:
        raise ValueError(
            "{} must be at least {} characters".format(env_name, MIN_TOKEN_LENGTH)
        )
    return token


def validate_optional_token(token, env_name="QMT_BRIDGE_METRICS_TOKEN"):
    """Validate an optional static Bearer token; None or empty string means disabled."""
    if token is None or token == "":
        return None
    return validate_token(token, env_name=env_name)


class BearerAuthMiddleware:
    """Pure ASGI middleware enforcing static Bearer token auth on all HTTP requests."""

    def __init__(self, app, token, host=None, log_burst=10, log_window_seconds=60.0,
                 clock=time.monotonic, metrics_token=None, metrics=None):
        validate_token(token)
        validated_metrics = validate_optional_token(
            metrics_token, env_name="QMT_BRIDGE_METRICS_TOKEN"
        )
        self.app = app
        self._expected_bytes = token.encode("ascii")
        self._metrics_bytes = (
            validated_metrics.encode("ascii") if validated_metrics is not None else None
        )
        self._host = host
        self._metrics = metrics
        self._log_burst = log_burst
        self._log_window_seconds = log_window_seconds
        self._clock = clock
        self._log_lock = threading.Lock()
        self._window_start = None
        self._emitted_in_window = 0
        self._suppressed = 0

    def _authorize(self, scope):
        auth_values = [
            value
            for name, value in scope.get("headers", ())
            if isinstance(name, (bytes, bytearray)) and bytes(name).lower() == b"authorization"
        ]
        if not auth_values:
            return False, "missing_header"
        if len(auth_values) > 1:
            return False, "duplicate_header"
        raw_value = auth_values[0]
        if not isinstance(raw_value, (bytes, bytearray)):
            return False, "malformed_header"
        raw_bytes = bytes(raw_value)
        if not raw_bytes.startswith(_BEARER_PREFIX):
            return False, "malformed_header"
        provided = raw_bytes[len(_BEARER_PREFIX):]
        if not provided:
            return False, "malformed_header"
        primary_match = secrets.compare_digest(provided, self._expected_bytes)
        metrics_match = (
            self._metrics_bytes is not None
            and secrets.compare_digest(provided, self._metrics_bytes)
        )
        if primary_match:
            return True, None
        if metrics_match:
            raw_path = scope.get("raw_path")
            if (
                scope.get("method") == "GET"
                and scope.get("path") == "/metrics"
                and raw_path in (None, b"/metrics")
            ):
                return True, None
            return False, "insufficient_scope"
        return False, "invalid_token"

    def _is_authorized(self, scope):
        allowed, _reason = self._authorize(scope)
        return allowed

    def _record_failure_metric(self, reason):
        metrics = self._metrics if self._metrics is not None else getattr(self._host, "metrics", None)
        record_fn = getattr(metrics, "record_auth_failure", None)
        if callable(record_fn):
            try:
                record_fn(reason)
            except Exception:
                pass

    def _acquire_log_slot(self):
        if self._log_burst <= 0:
            return False, 0
        now = self._clock()
        with self._log_lock:
            if self._window_start is None or (now - self._window_start) >= self._log_window_seconds:
                suppressed = self._suppressed
                self._window_start = now
                self._emitted_in_window = 1
                self._suppressed = 0
                return True, suppressed
            if self._emitted_in_window < self._log_burst:
                suppressed = self._suppressed
                self._emitted_in_window += 1
                self._suppressed = 0
                return True, suppressed
            self._suppressed += 1
            return False, 0

    def _log_failure(self, scope, reason="invalid_token"):
        log_fn = getattr(self._host, "log", None)
        if not callable(log_fn):
            return
        allowed, suppressed = self._acquire_log_slot()
        if not allowed:
            return
        client = scope.get("client")
        client_ip = client[0] if isinstance(client, (tuple, list)) and client else None
        fields = {
            "request_id": uuid.uuid4().hex,
            "client_ip": client_ip,
            "method": scope.get("method", ""),
            "path": scope.get("path", ""),
            "status": 401,
            "reason": reason,
        }
        if suppressed:
            fields["suppressed"] = suppressed
        log_fn("WARNING", "Authentication failed", **fields)

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        allowed, reason = self._authorize(scope)
        if allowed:
            await self.app(scope, receive, send)
            return
        self._record_failure_metric(reason)
        self._log_failure(scope, reason=reason)
        await send({
            "type": "http.response.start",
            "status": 401,
            "headers": list(UNAUTHORIZED_HEADERS),
        })
        await send({
            "type": "http.response.body",
            "body": b"" if scope.get("method") == "HEAD" else UNAUTHORIZED_BODY,
        })
