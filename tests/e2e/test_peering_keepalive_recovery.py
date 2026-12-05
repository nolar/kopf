"""
Real-cluster test: a peered operator pauses safely through an API outage and recovers.
"""
import re
import subprocess
import textwrap
import time

import pytest

from kopf._cogs.clients.errors import APIServerError
from kopf._core.engines import peering
from kopf.testing import KopfRunner

pytestmark = pytest.mark.timeout(900)

OPERATOR = textwrap.dedent('''
    import kopf

    @kopf.on.create('kopfexamples', id='created')
    def created(name, logger, **_):
        logger.info(f"Handled {name}.")
''')


def kubectl(command: str, *, timeout: float = 60, stdin: str | None = None) -> str:
    return subprocess.run(
        f"kubectl {command}",
        shell=True,
        check=True,
        timeout=timeout,
        input=stdin,
        capture_output=True,
        text=True,
    ).stdout


def create_object(name: str) -> None:
    kubectl("apply -f -", stdin=textwrap.dedent(f"""
        apiVersion: kopf.dev/v1
        kind: KopfExample
        metadata:
          name: {name}
    """))


def count_messages(caplog, pattern: str) -> int:
    return len([message for message in caplog.messages if re.search(pattern, message)])


def wait_until(condition, *, timeout: float, what: str) -> None:
    started = time.perf_counter()
    while not condition():
        if time.perf_counter() - started > timeout:
            raise TimeoutError(f"Timed out waiting for: {what}")
        time.sleep(0.2)


@pytest.fixture()
def operator_file(tmp_path):
    path = tmp_path / 'operator.py'
    path.write_text(OPERATOR)
    return path


def test_peered_operator_pauses_before_expiry_and_recovers(
        k3d_cluster, with_crd, operator_file, settings, caplog, mocker):
    # The manifest contains CRDs and their objects. The first apply can create the CRDs but fail
    # to discover the new kinds for the objects in the same invocation; repeat after establishment.
    subprocess.run(
        "kubectl apply -f peering.yaml",
        shell=True,
        timeout=60,
        capture_output=True,
        text=True,
    )
    kubectl("wait --for=condition=established "
            "crd/clusterkopfpeerings.kopf.dev crd/kopfpeerings.kopf.dev --timeout=60s")
    kubectl("apply -f peering.yaml")
    settings.peering.lifetime = 10
    settings.networking.error_backoffs = [0.2, 0.5]
    settings.networking.connect_timeout = 1
    settings.networking.request_timeout = 5
    settings.watching.reconnect_backoff = 0.5
    settings.watching.server_timeout = 10
    settings.process.ultimate_exiting_timeout = None

    outage = False
    original_touch = peering.touch

    async def touch_with_outage(**kwargs):
        if outage and kwargs.get('lifetime') != 0:
            raise APIServerError("Injected peering outage.", status=503, headers={})
        return await original_touch(**kwargs)

    mocker.patch('kopf._core.engines.peering.touch', side_effect=touch_with_outage)
    mocker.patch('kopf._core.engines.peering.random.randint', return_value=50)

    with KopfRunner(
        ['run', '--all-namespaces', '--peering=default', '--verbose', str(operator_file)],
        timeout=500,
        settings=settings,
    ) as runner:
        wait_until(
            lambda: count_messages(caplog, 'Keep-alive .*: ok') > 0,
            timeout=60,
            what="the initial peering record",
        )
        create_object("before-outage")
        wait_until(
            lambda: count_messages(caplog, r"Handled before-outage\.") == 1,
            timeout=60,
            what="the handler before the outage",
        )

        pauses_before_outage = count_messages(
            caplog, r"Pausing the watch-stream .*keep-alive failed")
        recoveries_before_outage = count_messages(caplog, r"has recovered; resuming")
        outage = True
        wait_until(
            lambda: count_messages(
                caplog, r"Pausing the watch-stream .*keep-alive failed") > pauses_before_outage,
            timeout=30,
            what="the keep-alive safety pause",
        )
        create_object("during-pause")
        time.sleep(2)
        assert count_messages(caplog, r"Handled during-pause\.") == 0

        outage = False
        wait_until(
            lambda: count_messages(
                caplog, r"has recovered; resuming") > recoveries_before_outage,
            timeout=30,
            what="the keep-alive recovery",
        )
        wait_until(
            lambda: count_messages(caplog, r"Handled during-pause\.") == 1,
            timeout=60,
            what="the paused event after recovery",
        )

    assert runner.exception is None
    assert runner.exit_code == 0
    assert count_messages(caplog, r"Handled before-outage\.") == 1
    assert count_messages(caplog, r"Handled during-pause\.") == 1
