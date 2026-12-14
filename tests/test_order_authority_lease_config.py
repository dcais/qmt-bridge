"""Unit tests for configurable local authority lease and PG check interval."""
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from dotenv import dotenv_values
from prometheus_client.parser import text_string_to_metric_families
import pytest

from service.ipc_bridge.app import BridgeHost
from service.ipc_bridge.config import Config
from service.ipc_bridge.ipc_protocol.order_common import OrderError
from service.ipc_bridge.metrics import BridgeMetrics
from service.ipc_bridge.order.background import (
    DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS,
    DEFAULT_AUTHORITY_LEASE_SECONDS,
    MAX_AUTHORITY_LEASE_SECONDS,
    OrderBackground,
)
from service.ipc_bridge.order.runtime import OrderRuntime


ROOT = Path(__file__).resolve().parents[1]
TEST_TOKEN = "test-authority-lease-token-0123456789abcdef012345"


def _parse_metrics(text):
    parsed = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            parsed[(sample.name, tuple(sorted(sample.labels.items())))] = sample.value
    return parsed


def _metric_value(parsed, name, **labels):
    return parsed.get((name, tuple(sorted(labels.items()))))


class _FakeClock:
    def __init__(self, start=100.0):
        self.now = float(start)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += float(seconds)
        return self.now


class _StubAdapter:
    execution_ready = True


def _make_runtime(repo, *, clock=None, settings=None, on_authority_lost=None, metrics=None):
    return OrderRuntime(
        {},
        None,
        "66027616",
        repository=repo,
        local_lock=Mock(),
        clock=clock,
        settings=settings,
        adapter=_StubAdapter(),
        on_authority_lost=on_authority_lost,
        metrics=metrics,
    )


def test_default_authority_lease_config_across_config_host_and_runtime(tmp_path):
    assert DEFAULT_AUTHORITY_LEASE_SECONDS == 10.0
    assert DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS == 1.0

    cfg_default = Config()
    assert cfg_default.authority_lease_seconds == 10.0
    assert cfg_default.authority_check_interval_seconds == 1.0

    cfg_env = Config.from_env({"QMT_BRIDGE_TOKEN": TEST_TOKEN})
    assert cfg_env.authority_lease_seconds == 10.0
    assert cfg_env.authority_check_interval_seconds == 1.0

    host = BridgeHost(Config(token=TEST_TOKEN, log_directory=str(tmp_path)))
    assert host.order.runtime.settings["authority_lease_seconds"] == 10.0
    assert host.order.runtime.settings["authority_check_interval_seconds"] == 1.0

    # /health schedule_settings contract keeps its existing 5 integer keys untouched.
    health = host.health()
    assert set(health["schedule_settings"]) == {
        "submit_batch_size",
        "cancel_batch_size",
        "reconcile_batch_size",
        "schedule_budget_ms",
        "reconcile_interval_seconds",
    }

    rt = _make_runtime(Mock())
    assert rt.settings["authority_lease_seconds"] == 10.0
    assert rt.settings["authority_check_interval_seconds"] == 1.0


@pytest.mark.parametrize(
    "rel_path",
    [
        ".env.example",
        "service/ipc_bridge/.env.staging.example",
        "service/ipc_bridge/.env.prd.example",
    ],
)
def test_env_examples_declare_valid_default_authority_lease_values(rel_path):
    values = dict(dotenv_values(ROOT / rel_path))
    assert values.get("QMT_BRIDGE_AUTHORITY_LEASE_SECONDS") == "10"
    assert values.get("QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS") == "1"
    values["QMT_BRIDGE_TOKEN"] = TEST_TOKEN
    values["QMT_BRIDGE_ACCOUNT_ID"] = values.get("QMT_BRIDGE_ACCOUNT_ID") or "66027616"
    values["QMT_BRIDGE_HOST"] = values.get("QMT_BRIDGE_HOST") or "127.0.0.1"
    cfg = Config.from_env(values)
    assert cfg.authority_lease_seconds == 10.0
    assert cfg.authority_check_interval_seconds == 1.0


@pytest.mark.parametrize(
    "lease_raw,interval_raw,expected_lease,expected_interval",
    [
        ("3.0", "0.5", 3.0, 0.5),
        ("10.0", "1.0", 10.0, 1.0),
        ("2", "1", 2.0, 1.0),
        ("0.6", "0.3", 0.6, 0.3),
        ("300", "150", 300.0, 150.0),
        ("0.75", "0.15", 0.75, 0.15),
    ],
)
def test_custom_valid_config_propagates_to_bridge_host_and_runtime(
    tmp_path, lease_raw, interval_raw, expected_lease, expected_interval
):
    cfg = Config.from_env(
        {
            "QMT_BRIDGE_TOKEN": TEST_TOKEN,
            "QMT_BRIDGE_LOG_DIRECTORY": str(tmp_path),
            "QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": lease_raw,
            "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": interval_raw,
        }
    )
    assert cfg.authority_lease_seconds == expected_lease
    assert cfg.authority_check_interval_seconds == expected_interval
    assert type(cfg.authority_lease_seconds) is float
    assert type(cfg.authority_check_interval_seconds) is float

    host = BridgeHost(cfg)
    assert host.order.runtime.settings["authority_lease_seconds"] == expected_lease
    assert host.order.runtime.settings["authority_check_interval_seconds"] == expected_interval

    cfg_int = Config(
        token=TEST_TOKEN,
        authority_lease_seconds=int(expected_lease) if expected_lease >= 2 else expected_lease,
        authority_check_interval_seconds=int(expected_interval) if expected_interval >= 1 else expected_interval,
    )
    assert type(cfg_int.authority_lease_seconds) is float
    assert type(cfg_int.authority_check_interval_seconds) is float


@pytest.mark.parametrize(
    "env_override",
    [
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "-0.0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "-1"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "-10.5"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "NaN"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "nan"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "inf"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "-inf"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "Infinity"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "1e309"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "abc"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": ""},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": " 10 "},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "1_0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "true"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "false"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "300.01"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "10000"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": True},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": None},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": 10.0},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "0"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "-0.5"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "NaN"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "inf"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "-inf"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "not-a-number"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": ""},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": " 1 "},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "300.1"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": False},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": None},
        # Safety invariant: lease >= 2 * check_interval
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "1.0", "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "1.0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "1.5", "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "1.0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "0.5", "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "1.0"},
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "2.99", "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "1.5"},
        # Partial overrides violating against default counterpart (10.0 / 1.0)
        {"QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "1.99"},
        {"QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "5.01"},
    ],
)
def test_config_from_env_rejects_invalid_authority_lease_settings(env_override):
    with pytest.raises(ValueError):
        Config.from_env({"QMT_BRIDGE_TOKEN": TEST_TOKEN, **env_override})


@pytest.mark.parametrize(
    "lease,interval",
    [
        (0, 1.0),
        (-1.0, 1.0),
        (float("nan"), 1.0),
        (float("inf"), 1.0),
        (float("-inf"), 1.0),
        (True, 1.0),
        (False, 1.0),
        ("10", 1.0),
        (None, 1.0),
        (MAX_AUTHORITY_LEASE_SECONDS + 0.1, 1.0),
        (10.0, 0),
        (10.0, -0.1),
        (10.0, float("nan")),
        (10.0, float("inf")),
        (10.0, True),
        (10.0, "1"),
        (10.0, None),
        (1.0, 1.0),
        (1.5, 1.0),
        (0.5, 1.0),
        (5.0, 3.0),
    ],
)
def test_direct_config_runtime_and_background_reject_invalid_settings(lease, interval):
    with pytest.raises(ValueError):
        Config(
            token=TEST_TOKEN,
            authority_lease_seconds=lease,
            authority_check_interval_seconds=interval,
        )

    bad_settings = {
        "authority_lease_seconds": lease,
        "authority_check_interval_seconds": interval,
    }
    with pytest.raises(ValueError):
        _make_runtime(Mock(), settings=bad_settings)

    with pytest.raises(ValueError):
        OrderBackground(SimpleNamespace(settings=bad_settings))


def test_mutated_invalid_settings_fail_closed_in_authority_loop():
    lost = []
    repo = Mock()
    runtime = _make_runtime(repo, on_authority_lost=lost.append)
    runtime.settings["authority_lease_seconds"] = 1.0
    runtime.settings["authority_check_interval_seconds"] = 1.0
    runtime.background.schema_ready.set()

    with pytest.raises(ValueError):
        runtime.background._authority()

    assert runtime.background.grant is None
    assert runtime.background.authority_error == "INVALID_AUTHORITY_CONFIG"
    assert runtime.last_error == "INVALID_AUTHORITY_CONFIG"
    assert runtime.background.authority_done.is_set()
    assert lost == ["INVALID_AUTHORITY_CONFIG"]
    repo.acquire_executor.assert_not_called()
    repo.check_executor.assert_not_called()
    repo.close.assert_called_once()


def test_custom_lease_computes_deadline_from_began_uses_check_interval_and_updates_metrics(tmp_path):
    clock = _FakeClock(start=100.0)
    waits = []
    snapshots = []

    cfg = Config.from_env(
        {
            "QMT_BRIDGE_TOKEN": TEST_TOKEN,
            "QMT_BRIDGE_LOG_DIRECTORY": str(tmp_path),
            "QMT_BRIDGE_AUTHORITY_LEASE_SECONDS": "3.0",
            "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS": "0.5",
        }
    )
    host = BridgeHost(cfg)
    rt = host.order.runtime
    bg = rt.background
    rt.clock = clock
    rt.last_tick = clock()
    rt.recovery_complete = True
    bg.db_ready = True
    bg.sample = {"ready": True}

    calls = [0]

    class _Repo:
        def acquire_executor(self, instance_id, host_id):
            return {"epoch": 9}

        def check_executor(self):
            calls[0] += 1
            if calls[0] == 1:
                # Slow SQL takes 0.4s: deadline must still be began (100.0) + 3.0 = 103.0,
                # NOT completion (100.4) + 3.0 = 103.4.
                clock.advance(0.4)
                return True
            # Second check blocks longer than lease (3.5s) -> newly written grant is already expired.
            clock.advance(3.5)
            return True

        def close(self):
            pass

    rt.repo = _Repo()
    bg.schema_ready.set()

    def spy_wait(timeout=None):
        waits.append(timeout)
        body, _ = host.metrics.render_prometheus()
        parsed = _parse_metrics(body.decode("utf-8"))
        snapshots.append(
            (
                bg.grant,
                clock(),
                bg.authorized(),
                rt.health()["authority_remaining_ms"],
                host.order.authorize_lease(),
                _metric_value(parsed, "qmt_bridge_authority_remaining_seconds"),
            )
        )
        if len(waits) == 1:
            clock.advance(timeout)
            return False
        bg.authority_stop.set()
        return True

    bg.authority_stop.wait = spy_wait
    bg._authority()

    assert waits == [0.5, 0.5]

    # Iteration 1: began=100.0, SQL took 0.4s -> clock=100.4, grant deadline=103.0, remaining=2.6s
    grant1, now1, auth1, rem_ms1, lease1, metric_rem1 = snapshots[0]
    assert grant1 == (rt.instance_id, 9, 103.0)
    assert now1 == pytest.approx(100.4)
    assert auth1 is True
    assert rem_ms1 == pytest.approx(2600.0)
    assert lease1 == {"authority": [rt.instance_id, 9], "remaining_seconds": pytest.approx(2.6)}
    assert metric_rem1 == pytest.approx(2.6)

    # Iteration 2: began=100.9, SQL took 3.5s -> clock=104.4, grant deadline=103.9 < 104.4 -> expired!
    grant2, now2, auth2, rem_ms2, lease2, metric_rem2 = snapshots[1]
    assert grant2 == (rt.instance_id, 9, pytest.approx(103.9))
    assert now2 == pytest.approx(104.4)
    assert auth2 is False
    assert rem_ms2 == 0
    assert lease2 is None
    assert metric_rem2 == 0.0


def test_default_10s_lease_survives_1_5s_slow_check_without_false_reject():
    clock = _FakeClock(start=200.0)
    metrics = BridgeMetrics()
    waits = []
    mid_check_authorized = []
    post_check_snapshots = []

    class _Repo:
        def __init__(self):
            self.calls = 0

        def acquire_executor(self, instance_id, host_id):
            return {"epoch": 3}

        def check_executor(self):
            self.calls += 1
            if self.calls == 1:
                clock.advance(0.01)
                return True
            # Simulate a 1.5s PG/GC stall on the second check (previously blew through 0.75s!).
            clock.advance(1.5)
            mid_check_authorized.append(rt.background.authorized())
            return True

        def close(self):
            pass

    repo = _Repo()
    rt = _make_runtime(repo, clock=clock, metrics=metrics)
    bg = rt.background
    rt.last_tick = clock()
    rt.recovery_complete = True
    bg.db_ready = True
    bg.sample = {"ready": True}
    bg.schema_ready.set()

    def spy_wait(timeout=None):
        waits.append(timeout)
        post_check_snapshots.append(
            (
                bg.grant,
                clock(),
                bg.authorized(),
                rt.health()["authority_remaining_ms"],
            )
        )
        if len(waits) == 1:
            clock.advance(timeout)
            return False
        bg.authority_stop.set()
        return True

    bg.authority_stop.wait = spy_wait
    bg._authority()

    assert waits == [1.0, 1.0]
    # Even at the end of a 1.5s stall (t=202.51), the prior 10s grant (until 210.0) is still valid.
    assert mid_check_authorized == [True]

    # After check #1: began=200.0, clock=200.01, grant_until=210.0, remaining=9.99s
    assert post_check_snapshots[0][0] == (rt.instance_id, 3, pytest.approx(210.0))
    assert post_check_snapshots[0][2] is True
    assert post_check_snapshots[0][3] == pytest.approx(9990.0)

    # After check #2: began=201.01, SQL took 1.5s -> clock=202.51, grant_until=211.01, remaining=8.5s
    assert post_check_snapshots[1][0] == (rt.instance_id, 3, pytest.approx(211.01))
    assert post_check_snapshots[1][2] is True
    assert post_check_snapshots[1][3] == pytest.approx(8500.0)

    # After stop, grant is cleared.
    assert bg.grant is None
    assert bg.authorized() is False


def test_real_lock_loss_and_exhausted_timeouts_still_revoke_immediately_under_default_10s_lease():
    # 1. Real lock loss immediately revokes grant and fires on_authority_lost.
    lost_lock = []
    clock = _FakeClock(start=300.0)

    class _LockLossRepo:
        def __init__(self):
            self.calls = 0

        def acquire_executor(self, instance_id, host_id):
            return {"epoch": 4}

        def check_executor(self):
            self.calls += 1
            if self.calls == 1:
                return True
            raise OrderError(503, "EXECUTOR_LOCK_LOST", "advisory lock lost")

        def close(self):
            pass

    rt_loss = _make_runtime(_LockLossRepo(), clock=clock, on_authority_lost=lost_lock.append)
    rt_loss.background.db_ready = True
    rt_loss.background.schema_ready.set()
    rt_loss.background.authority_stop.wait = lambda timeout=None: False
    rt_loss.background._authority()

    assert rt_loss.background.grant is None
    assert rt_loss.background.authorized() is False
    assert rt_loss.background.authority_error == "EXECUTOR_LOCK_LOST"
    assert lost_lock == ["EXECUTOR_LOCK_LOST"]

    # 2. Exhausted EXECUTOR_CHECK_TIMEOUT immediately clears grant on each timeout and fires on_authority_lost.
    lost_timeout = []
    backoff_waits = []
    grant_during_retry = []

    class _TimeoutRepo:
        def acquire_executor(self, instance_id, host_id):
            return {"epoch": 5}

        def check_executor(self):
            raise OrderError(503, "EXECUTOR_CHECK_TIMEOUT", "statement timeout")

        def close(self):
            pass

    rt_to = _make_runtime(
        _TimeoutRepo(),
        clock=_FakeClock(start=400.0),
        settings={"authority_check_max_timeouts": 2},
        on_authority_lost=lost_timeout.append,
    )
    rt_to.background.db_ready = True
    rt_to.background.schema_ready.set()

    def spy_backoff(timeout=None):
        backoff_waits.append(timeout)
        grant_during_retry.append(rt_to.background.grant)
        return False

    rt_to.background.authority_stop.wait = spy_backoff
    rt_to.background._authority()

    assert backoff_waits == [0.25, 0.5]
    assert grant_during_retry == [None, None]
    assert rt_to.background.grant is None
    assert rt_to.background.authorized() is False
    assert rt_to.background.authority_error == "EXECUTOR_LOCK_LOST"
    assert lost_timeout == ["EXECUTOR_LOCK_LOST"]
