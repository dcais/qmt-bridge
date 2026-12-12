"""Environment selection must not silently start the wrong deployment."""
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from service.ipc_bridge.__main__ import main
from service.ipc_bridge.config import Config


TEST_TOKEN = 'test-ipc-startup-token-0123456789abcdef012345'


def test_selected_environment_is_exclusive_and_process_values_win(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path('.env').write_text(
        'QMT_BRIDGE_ACCOUNT_ID=wrong-default\nQMT_BRIDGE_PORT=9999\n'
        f'QMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    for name, port in [('staging', 8888), ('prd', 8889)]:
        Path('.env.' + name).write_text(
            'QMT_BRIDGE_ID=' + name + '\nQMT_BRIDGE_ACCOUNT_ID=000123\n'
            'QMT_BRIDGE_PORT=' + str(port) + '\n'
            f'QMT_BRIDGE_TOKEN={TEST_TOKEN}-{name}\n')
        with patch.dict(os.environ, {}, clear=True), \
                patch('service.ipc_bridge.app.create_app') as create, \
                patch('uvicorn.run') as run:
            main(['--env-file', '.env.' + name])
            cfg = create.call_args.args[0]
            assert (cfg.bridge_id, cfg.account_id, cfg.port) == (name, '000123', port)
            assert run.call_args.kwargs['workers'] == 1
            os.environ['QMT_BRIDGE_PORT'] = '18999'
            main(['--env-file', '.env.' + name])
            assert create.call_args.args[0].port == 18999


def test_missing_explicit_environment_fails_before_start(tmp_path):
    with patch('uvicorn.run') as run, pytest.raises(SystemExit) as exc:
        main(['--env-file', str(tmp_path / '.env.missing')])
    assert exc.value.code == 2
    run.assert_not_called()


def test_default_environment_still_supported(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path('.env').write_text(f'QMT_BRIDGE_ID=default-file\nQMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    with patch.dict(os.environ, {}, clear=True), \
            patch('service.ipc_bridge.app.create_app') as create, patch('uvicorn.run'):
        main([])
        assert create.call_args.args[0].bridge_id == 'default-file'


def test_authority_termination_maps_distinct_exit_codes_for_main(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from service.ipc_bridge.app import (
        BridgeHost,
        EXIT_AUTHORITY_CONFLICT,
        EXIT_AUTHORITY_LOST,
    )
    from service.ipc_bridge.config import Config

    monkeypatch.chdir(tmp_path)
    Path('.env.staging').write_text(f'QMT_BRIDGE_ID=staging\nQMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    callbacks = []
    host = BridgeHost(Config(), on_authority_lost=lambda code, exit_code: callbacks.append((code, exit_code)))
    host._handle_authority_lost('EXECUTOR_LOCK_LOST')
    assert host.exit_code == EXIT_AUTHORITY_LOST
    host._handle_authority_lost('EXECUTOR_ALREADY_RUNNING')
    assert host.exit_code == EXIT_AUTHORITY_CONFLICT
    host._handle_authority_lost('EXECUTOR_HOST_MISMATCH')
    assert host.exit_code == EXIT_AUTHORITY_CONFLICT
    assert callbacks == [
        ('EXECUTOR_LOCK_LOST', 75),
        ('EXECUTOR_ALREADY_RUNNING', 78),
        ('EXECUTOR_HOST_MISMATCH', 78),
    ]

    for expected_code in (75, 78):
        fake_app = SimpleNamespace(state=SimpleNamespace(bridge=SimpleNamespace(exit_code=expected_code)))
        with patch.dict(os.environ, {}, clear=True), \
                patch('service.ipc_bridge.app.create_app', return_value=fake_app), \
                patch('uvicorn.run'), \
                pytest.raises(SystemExit) as exc:
            main(['--env-file', '.env.staging'])
        assert exc.value.code == expected_code


def test_timeout_keep_alive_defaults_to_10_and_passes_to_uvicorn(tmp_path, monkeypatch):
    assert Config().timeout_keep_alive == 10
    assert Config.from_env({'QMT_BRIDGE_TOKEN': TEST_TOKEN}).timeout_keep_alive == 10

    monkeypatch.chdir(tmp_path)
    Path('.env').write_text(f'QMT_BRIDGE_ID=default-file\nQMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    with patch.dict(os.environ, {}, clear=True), \
            patch('service.ipc_bridge.app.create_app') as create, \
            patch('uvicorn.run') as run:
        main([])
        assert create.call_args.args[0].timeout_keep_alive == 10
        assert run.call_args.kwargs['timeout_keep_alive'] == 10


def test_timeout_keep_alive_env_override_passes_to_uvicorn(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path('.env.staging').write_text(
        f'QMT_BRIDGE_ID=staging\nQMT_BRIDGE_TIMEOUT_KEEP_ALIVE=25\nQMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    with patch.dict(os.environ, {}, clear=True), \
            patch('service.ipc_bridge.app.create_app') as create, \
            patch('uvicorn.run') as run:
        main(['--env-file', '.env.staging'])
        assert create.call_args.args[0].timeout_keep_alive == 25
        assert run.call_args.kwargs['timeout_keep_alive'] == 25

        os.environ['QMT_BRIDGE_TIMEOUT_KEEP_ALIVE'] = '15'
        main(['--env-file', '.env.staging'])
        assert create.call_args.args[0].timeout_keep_alive == 15
        assert run.call_args.kwargs['timeout_keep_alive'] == 15


@pytest.mark.parametrize('raw', ['0', '-1', '-10', 'abc', '10.5', '', ' 10 ', '2147483648'])
def test_timeout_keep_alive_invalid_values_raise_value_error(tmp_path, monkeypatch, raw):
    with pytest.raises(ValueError, match='QMT_BRIDGE_TIMEOUT_KEEP_ALIVE'):
        Config.from_env({'QMT_BRIDGE_TOKEN': TEST_TOKEN, 'QMT_BRIDGE_TIMEOUT_KEEP_ALIVE': raw})

    monkeypatch.chdir(tmp_path)
    Path('.env').write_text(f'QMT_BRIDGE_ID=default-file\nQMT_BRIDGE_TOKEN={TEST_TOKEN}\n')
    with patch.dict(os.environ, {'QMT_BRIDGE_TIMEOUT_KEEP_ALIVE': raw}, clear=True), \
            patch('service.ipc_bridge.app.create_app') as create, \
            patch('uvicorn.run') as run, \
            pytest.raises(ValueError, match='QMT_BRIDGE_TIMEOUT_KEEP_ALIVE'):
        main([])
    create.assert_not_called()
    run.assert_not_called()
