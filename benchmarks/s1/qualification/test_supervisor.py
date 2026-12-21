"""Fault-inject the two supervision failures without touching Docker."""
import importlib.util
import json
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("bounded", Path(__file__).with_name("run_bounded.py"))
bounded = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bounded)
image = "sha256:" + "a" * 64
name = "pgreact-s1-123456abcdef"

with tempfile.TemporaryDirectory(prefix="issue1168-logs-") as directory:
    path = Path(directory) / "full.log"
    first, second = Mock(), Mock()
    first.poll.return_value = None
    first.wait.return_value = 0
    with patch.object(bounded.subprocess, "Popen", side_effect=[first, second]) as popen:
        previous = bounded.capture_logs(name, path)
        assert bounded.capture_logs(name, path, previous) is previous
        assert popen.call_count == 1
        path.write_text("before restart\n")
        first.poll.return_value = 0
        following = bounded.capture_logs(name, path, previous)
        assert previous[1].closed and following[0] is second
        assert popen.call_count == 2 and path.read_text() == ""
        following[1].close()
    first.wait.return_value = 1
    try:
        bounded.capture_logs(name, path, previous)
    except RuntimeError as error:
        assert str(error) == "container log capture failed"
    else:
        raise AssertionError("failed log capture must fail supervision")

for replay_code in (0, 1):
    with tempfile.TemporaryDirectory(prefix="issue1168-log-replay-") as directory:
        path = Path(directory) / "full.log"
        path.write_text("partial log\n")
        follower = Mock()
        follower.wait.return_value = 1
        stream = path.open("a")
        replay = Mock()
        replay.wait.return_value = replay_code
        inspection = Mock(return_value=subprocess.CompletedProcess(
            ["docker", "inspect", "--format", "{{.State.Running}}", name], 0, "true\n", ""))

        def popen(args, stdout, **kwargs):
            assert args == ["docker", "logs", "--timestamps", name], args
            stdout.write("complete retained log\n")
            return replay

        with patch.object(bounded.subprocess, "Popen", side_effect=popen), \
             patch.object(bounded.subprocess, "run", inspection):
            try:
                bounded.finish_log_capture(name, path, follower, stream)
            except RuntimeError as error:
                assert replay_code == 1 and str(error) == "container log replay failed: 1"
                assert path.read_text() == "partial log\n"
            else:
                assert replay_code == 0
                assert path.read_text() == "complete retained log\n"
            inspection.assert_called_once()
            assert stream.closed
            assert not path.with_suffix(path.suffix + ".replay").exists()

with tempfile.TemporaryDirectory(prefix="issue1168-removed-log-") as directory:
    path = Path(directory) / "full.log"
    path.write_text("captured while running\n")
    follower = Mock()
    follower.wait.return_value = 1
    stream = path.open("a")
    inspection = subprocess.CompletedProcess(
        ["docker", "inspect", "--format", "{{.State.Running}}", name], 1, "",
        f"Error: No such object: {name}")
    with patch.object(bounded.subprocess, "run", return_value=inspection) as inspect, \
         patch.object(bounded.subprocess, "Popen") as popen:
        bounded.finish_log_capture(name, path, follower, stream, harness_finished=True)
        assert inspect.call_args.args[0] == ["docker", "inspect", "--format", "{{.State.Running}}", name]
        popen.assert_not_called()
    assert stream.closed
    assert path.read_text() == "captured while running\n"

with tempfile.TemporaryDirectory(prefix="issue1168-live-removed-log-") as directory:
    path = Path(directory) / "full.log"
    follower = Mock()
    follower.wait.return_value = 1
    stream = path.open("a")
    inspection = subprocess.CompletedProcess(
        ["docker", "inspect", "--format", "{{.State.Running}}", name], 1, "",
        f"Error: No such object: {name}")
    replay = Mock()
    replay.wait.return_value = 1

    def fail_replay(args, stdout, **kwargs):
        assert args == ["docker", "logs", "--timestamps", name], args
        stdout.write("replay unavailable\n")
        return replay

    with patch.object(bounded.subprocess, "run", return_value=inspection), \
         patch.object(bounded.subprocess, "Popen", side_effect=fail_replay) as popen:
        try:
            bounded.finish_log_capture(name, path, follower, stream)
        except RuntimeError as error:
            assert str(error) == "container log replay failed: 1"
        else:
            raise AssertionError("removed container logs are required while the harness is running")
        popen.assert_called_once()
    assert stream.closed

for failure in ("timeout", "daemon"):
    stopped = []

    class Process:
        def __init__(self, args, stdout, **kwargs):
            self.logs = args[1] == "logs"
            self.code = None
            stdout.write("retained full log\n" if self.logs else f"CONTAINER: {name}\n")
            stdout.flush()

        def poll(self):
            return self.code

        def wait(self, timeout):
            self.code = 0 if self.logs else 1
            return self.code

        def terminate(self):
            self.code = -15

        def kill(self):
            self.code = -9

    def run(args, **kwargs):
        if args[1] == "inspect":
            if args[-1] == "{{.Image}}":
                return subprocess.CompletedProcess(args, 0, image + "\n", "")
            if failure == "daemon":
                return subprocess.CompletedProcess(args, 1, "", "Cannot connect to the Docker daemon")
            return subprocess.CompletedProcess(args, 0, image + " true\n", "")
        if args[1] == "stop":
            stopped.append(args[-1])
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[1] == "exec":
            raise subprocess.TimeoutExpired(args, 15)
        raise AssertionError(args)

    with tempfile.TemporaryDirectory(prefix="issue1168-supervisor-") as directory:
        root = Path(directory)
        with patch.object(bounded, "__file__", str(root / "run_bounded.py")), \
             patch.object(bounded.subprocess, "Popen", Process), \
             patch.object(bounded.subprocess, "run", run):
            assert bounded.main(image, failure) == 1
        receipt = json.loads((root / failure / "bounded-run.json").read_text())
        assert stopped == [name], stopped
        assert receipt["stop_reason"] == "resource supervision failed", receipt
        assert receipt["supervision_error"].startswith(
            "TimeoutExpired:" if failure == "timeout" else "RuntimeError: container inspection failed:"), receipt
        assert (root / failure / "supervision-error.log").is_file()
        if failure == "timeout":
            assert (root / failure / f"{name}-full.log").read_text() == "retained full log\n"

silent_exit = subprocess.CompletedProcess([], -9, "", "")
for failures, expected_calls in ((2, 3), (5, 5)):
    failed = subprocess.CompletedProcess([], 2, "", "psql: error: connection to server failed: No such file or directory")
    healthy = subprocess.CompletedProcess([], 0, '{"database_bytes":1,"wal_bytes":2}', "")
    with patch.object(bounded.subprocess, "run", side_effect=[failed] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        result = bounded.postgres_metrics(["docker", "exec", name, "psql"])
    assert run_mock.call_count == expected_calls
    assert sleep_mock.call_count == expected_calls - 1
    assert result is (healthy if failures == 2 else failed)
for failures, expected_calls in ((2, 3), (5, 5)):
    with patch.object(bounded.subprocess, "run", side_effect=[silent_exit] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        result = bounded.postgres_metrics(["docker", "exec", name, "psql"])
    assert run_mock.call_count == expected_calls
    assert sleep_mock.call_count == expected_calls - 1
    assert result is (healthy if failures == 2 else silent_exit)
with patch.object(bounded.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", "permission denied")) as run_mock:
    assert bounded.postgres_metrics([]).returncode == 1
    assert run_mock.call_count == 1

assert not bounded.postgres_is_restarting(subprocess.CompletedProcess([], 1, "", "ERROR: No such file or directory"))
assert not bounded.postgres_is_restarting(subprocess.CompletedProcess([], 1, "", "Cannot connect to the Docker daemon"))
docker_transition = subprocess.CompletedProcess(
    [], 1, "", "Error response from daemon: container " + "a" * 64 + " is not running\n")
assert bounded.postgres_is_restarting(docker_transition)
runtime_transition = subprocess.CompletedProcess(
    [], 128, "FailedPrecondition: container " + "b" * 64
    + " init process is not running: failed precondition\n", "")
assert bounded.postgres_is_restarting(runtime_transition)
stopped_transition = subprocess.CompletedProcess([], 128, "cannot exec in a stopped state\n", "")
assert bounded.postgres_is_restarting(stopped_transition)
healthy_after_restart = subprocess.CompletedProcess([], 0, '{"database_bytes":1,"wal_bytes":2}', "")
with patch.object(bounded.subprocess, "run", side_effect=[docker_transition, healthy_after_restart]) as run_mock, \
     patch.object(bounded.time, "sleep") as sleep_mock:
    assert bounded.postgres_metrics(["docker", "exec", name, "psql"]) is healthy_after_restart
    assert run_mock.call_count == 2 and sleep_mock.call_count == 1
with patch.object(bounded.subprocess, "run", side_effect=[runtime_transition, healthy_after_restart]) as run_mock, \
     patch.object(bounded.time, "sleep") as sleep_mock:
    assert bounded.postgres_metrics(["docker", "exec", name, "psql"]) is healthy_after_restart
    assert run_mock.call_count == 2 and sleep_mock.call_count == 1
with patch.object(bounded.subprocess, "run", side_effect=[stopped_transition, healthy_after_restart]) as run_mock, \
     patch.object(bounded.time, "sleep") as sleep_mock:
    assert bounded.postgres_metrics(["docker", "exec", name, "psql"]) is healthy_after_restart
    assert run_mock.call_count == 2 and sleep_mock.call_count == 1

for persists in (False, True):
    processes = []
    clock = [0]

    class RestartProcess:
        def __init__(self, args, stdout, **kwargs):
            self.logs = args[1] == "logs"
            self.code = None
            stdout.write("retained restart log\n" if self.logs else f"CONTAINER: {name}\n")
            stdout.flush()
            processes.append(self)

        def poll(self):
            return self.code

        def wait(self, timeout):
            if self.logs:
                return 0
            self.code = 1 if persists else 0
            return self.code

        def terminate(self):
            self.code = -15

    def restart_run(args, **kwargs):
        if args[1] == "inspect":
            value = image if args[-1] == "{{.Image}}" else image + " true"
            return subprocess.CompletedProcess(args, 0, value + "\n", "")
        if args[1] == "stop":
            processes[0].code = 1
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[1] == "exec":
            if "psql" in args:
                return subprocess.CompletedProcess(args, 2, "", "psql: error: connection to server failed: the database system is shutting down")
            return subprocess.CompletedProcess(args, 0, "100 /data\n" if "du -sk" in args[-1] else "128\n", "")
        raise AssertionError(args)

    def advance(seconds):
        if seconds == 10:
            if persists:
                clock[0] = 61
            else:
                processes[0].code = 0

    with tempfile.TemporaryDirectory(prefix="issue1168-restart-sampling-") as directory:
        root = Path(directory)
        with patch.object(bounded, "__file__", str(root / "run_bounded.py")), \
             patch.object(bounded.subprocess, "Popen", RestartProcess), \
             patch.object(bounded.subprocess, "run", restart_run), \
             patch.object(bounded.time, "monotonic", lambda: clock[0]), \
             patch.object(bounded.time, "sleep", advance):
            assert bounded.main(image, "restart") == int(persists)
        receipt = json.loads((root / "restart/bounded-run.json").read_text())
        sample = json.loads((root / "restart/resource-samples.jsonl").read_text().splitlines()[0])
        assert sample["containers"][name]["data_bytes"] == 102400
        assert sample["memory_bytes"] == 128
        assert name in sample["postgres_metrics_unavailable"]
        assert (receipt["supervision_error"] is None) != persists
        if persists:
            assert "PostgreSQL metrics unavailable for 60 seconds" in receipt["supervision_error"]

vanished = subprocess.CompletedProcess([], 1, "1024 /data\n", "du: cannot access '/data/base/22293/t1_61725': No such file or directory\n")
vanished_fork = subprocess.CompletedProcess([], 1, "1024 /data\n", "du: cannot access '/data/base/22293/42048_fsm': No such file or directory\n")
healthy = subprocess.CompletedProcess([], 0, "1024 /data\n", "")
for failures, expected_calls in ((2, 3), (5, 5)):
    with patch.object(bounded.subprocess, "run", side_effect=[vanished] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep"):
        result = bounded.disk_metrics([])
    assert run_mock.call_count == expected_calls
    assert result is (healthy if failures == 2 else vanished)
vanished_relations = subprocess.CompletedProcess(
    [], 1, "1024 /data\n",
    "du: cannot access '/var/lib/postgresql/18/docker/base/22305/117762': No such file or directory\n"
    "du: cannot access '/var/lib/postgresql/18/docker/base/22305/117763.1': No such file or directory\n")
for failures, expected_calls in ((2, 3), (5, 5)):
    with patch.object(bounded.subprocess, "run", side_effect=[vanished_relations] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep"):
        result = bounded.disk_metrics([])
    assert run_mock.call_count == expected_calls
    assert result is (healthy if failures == 2 else vanished_relations)
for failures, expected_calls in ((2, 3), (5, 5)):
    with patch.object(bounded.subprocess, "run", side_effect=[vanished_fork] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep"):
        result = bounded.disk_metrics([])
    assert run_mock.call_count == expected_calls
    assert result is (healthy if failures == 2 else vanished_fork)
vanished_internal = subprocess.CompletedProcess(
    [], 1, "1024 /data\n",
    "du: cannot access '/var/lib/postgresql/18/docker/base/27081/pg_internal.init': No such file or directory\n")
vanished_internal_pid = subprocess.CompletedProcess(
    [], 1, "473728\t/var/lib/postgresql/18/docker\n",
    "du: cannot access '/var/lib/postgresql/18/docker/base/27245/pg_internal.init.2371': No such file or directory\n")
for internal_race in (vanished_internal, vanished_internal_pid):
    with patch.object(bounded.subprocess, "run", side_effect=[internal_race, healthy]) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        assert bounded.disk_metrics(["docker", "exec", name, "sh"]) is healthy
        assert run_mock.call_count == 2 and sleep_mock.call_count == 1
with patch.object(bounded.subprocess, "run",
                  return_value=subprocess.CompletedProcess(
                      [], 1, "",
                      "du: cannot access '/data/base/27245/pg_internal.init.2371.bak': No such file or directory")) as run_mock, \
     patch.object(bounded.time, "sleep") as sleep_mock:
    assert bounded.disk_metrics([]).returncode == 1
    run_mock.assert_called_once()
    sleep_mock.assert_not_called()

for failures, expected_calls in ((2, 3), (5, 5)):
    with patch.object(bounded.subprocess, "run", side_effect=[silent_exit] * failures + [healthy]) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        result = bounded.disk_metrics(["docker", "exec", name, "sh"])
    assert run_mock.call_count == expected_calls
    assert sleep_mock.call_count == expected_calls - 1
    assert result is (healthy if failures == 2 else silent_exit)

vanished_config = subprocess.CompletedProcess(
    [], 1, "1024 /data\n",
    "du: cannot access '/var/lib/postgresql/18/docker/postgresql.auto.conf.tmp': No such file or directory\n")
mixed_vanished = subprocess.CompletedProcess(
    [], 1, "1024 /data\n", vanished_config.stderr + vanished.stderr)
for failed in (vanished_config, mixed_vanished):
    for failures, expected_calls in ((2, 3), (5, 5)):
        with patch.object(bounded.subprocess, "run", side_effect=[failed] * failures + [healthy]) as run_mock, \
             patch.object(bounded.time, "sleep") as sleep_mock:
            result = bounded.disk_metrics([])
        assert run_mock.call_count == expected_calls
        assert sleep_mock.call_count == expected_calls - 1
        assert result is (healthy if failures == 2 else failed)

for message in ("permission denied", "du: cannot access '/data/global/pg_control': No such file or directory",
                vanished.stderr + "permission denied", vanished_config.stderr + "permission denied",
                "du: cannot access '/data/postgresql.auto.conf': No such file or directory"):
    with patch.object(bounded.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", message)) as run_mock:
        assert bounded.disk_metrics([]).returncode == 1
        assert run_mock.call_count == 1

vanished_wal = subprocess.CompletedProcess(
    [], 1, "1139536\t/var/lib/postgresql/18/docker\n",
    "du: cannot access '/var/lib/postgresql/18/docker/pg_wal/xlogtemp.5065': No such file or directory\n")
mixed_wal = subprocess.CompletedProcess([], 1, "1024 /data\n", vanished_wal.stderr + vanished.stderr)
for failed in (vanished_wal, mixed_wal):
    for failures, expected_calls in ((2, 3), (5, 5)):
        with patch.object(bounded.subprocess, "run", side_effect=[failed] * failures + [healthy]) as run_mock, \
             patch.object(bounded.time, "sleep") as sleep_mock:
            result = bounded.disk_metrics([])
        assert run_mock.call_count == expected_calls
        assert sleep_mock.call_count == expected_calls - 1
        assert result is (healthy if failures == 2 else failed)
for message in ("du: cannot access '/data/pg_wal/000000010000000000000001': No such file or directory",
                "du: cannot access '/data/pg_wal/xlogtemp.5065.bak': No such file or directory",
                "du: cannot access '/data/pg_wal/xlogtemp.5065': Permission denied",
                vanished_wal.stderr + "permission denied"):
    failed = subprocess.CompletedProcess([], 1, "", message)
    with patch.object(bounded.subprocess, "run", return_value=failed) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        assert bounded.disk_metrics([]) is failed
        run_mock.assert_called_once()
        sleep_mock.assert_not_called()

vanished_spill = subprocess.CompletedProcess(
    [], 1, "1238304\t/var/lib/postgresql/18/docker\n",
    "du: cannot access '/var/lib/postgresql/18/docker/base/pgsql_tmp/pgsql_tmp4373.0': No such file or directory\n")
healthy_spill = subprocess.CompletedProcess([], 0, "1238304\t/data\n", "")
mixed_spill = subprocess.CompletedProcess([], 1, "1024 /data\n", vanished_spill.stderr + vanished_wal.stderr)
for failed in (vanished_spill, mixed_spill):
    for failures, expected_calls in ((2, 3), (5, 5)):
        with patch.object(bounded.subprocess, "run", side_effect=[failed] * failures + [healthy_spill]) as run_mock, \
             patch.object(bounded.time, "sleep") as sleep_mock:
            result = bounded.disk_metrics([])
        assert run_mock.call_count == expected_calls
        assert sleep_mock.call_count == expected_calls - 1
        assert result is (healthy_spill if failures == 2 else failed)
for message in ("du: cannot access '/data/base/pgsql_tmp/pgsql_tmp4373.0.bak': No such file or directory",
                "du: cannot access '/data/base/pgsql_tmp/pgsql_tmp4373': No such file or directory",
                "du: cannot access '/data/base/pgsql_tmp/pgsql_tmp4373.0': Permission denied",
                "du: cannot access '/data/base/pgsql_tmp': No such file or directory",
                vanished_spill.stderr + "du: cannot access '/data/global/pg_control': No such file or directory"):
    failed = subprocess.CompletedProcess([], 1, "", message)
    with patch.object(bounded.subprocess, "run", return_value=failed) as run_mock, \
         patch.object(bounded.time, "sleep") as sleep_mock:
        assert bounded.disk_metrics([]) is failed
        run_mock.assert_called_once()
        sleep_mock.assert_not_called()

for exited in (False, True):
    processes = []
    persists = not exited
    memory_reads = [0]

    def memory_run(args, **kwargs):
        if args[1] == "inspect":
            value = (image if args[-1] == "{{.Image}}" else
                     ("false" if exited else "true") if args[-1] == "{{.State.Running}}" else
                     image + " true")
            return subprocess.CompletedProcess(args, 0, value + "\n", "")
        if args[1] == "stop":
            processes[0].code = 1
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[1] == "exec":
            if "psql" in args:
                return subprocess.CompletedProcess(args, 0, '{"database_bytes":1,"wal_bytes":2}', "")
            if "du -sk" in args[-1]:
                return subprocess.CompletedProcess(args, 0, "100 /data\n", "")
            memory_reads[0] += 1
            if memory_reads[0] == 1:
                return subprocess.CompletedProcess(args, 0, "128\n", "")
            if exited:
                processes[0].code = 0
            return subprocess.CompletedProcess(args, 1, "", "memory read failed")
        raise AssertionError(args)

    with tempfile.TemporaryDirectory(prefix="issue1168-memory-exit-") as directory:
        root = Path(directory)
        with patch.object(bounded, "__file__", str(root / "run_bounded.py")), \
             patch.object(bounded.subprocess, "Popen", RestartProcess), \
             patch.object(bounded.subprocess, "run", memory_run), \
             patch.object(bounded.time, "sleep"):
            assert bounded.main(image, "memory") == int(not exited)
        receipt = json.loads((root / "memory/bounded-run.json").read_text())
        assert receipt["peak_memory_bytes"] == 128
        assert receipt["conservative_used_bytes"] >= 102400
        assert bool(receipt["measurement_errors"]) != exited
        assert bool(receipt["exited_container_samples"]) == exited
        assert (receipt["stop_reason"] is None) == exited

print("supervisor fault-injection and bounded restart retry checks: PASS")
