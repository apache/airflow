# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import contextlib
import os
import select
import shutil
import signal as signal_module
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / ".agents/skills/airflow-runtime-verification/scripts"
INSTANCE_COMMANDS = [
    ("stop", ()),
    ("check-checkout", ()),
    ("wait-healthy", ()),
    ("trigger-dag", ("verify_probe",)),
    ("exec", ("--", "-c", "echo probe")),
]


@pytest.fixture
def runtime(tmp_path):
    # Resolve macOS /var symlinks, as Docker's mount sources use physical paths.
    root = tmp_path.resolve()
    binaries = root / "bin"
    binaries.mkdir()
    (binaries / "python3").symlink_to(sys.executable)
    (binaries / "git").symlink_to(shutil.which("git"))
    registry = root / "projects"
    registry.mkdir()
    env = {
        **os.environ,
        "PATH": f"{binaries}:/usr/bin:/bin",
        "FIXTURE_ROOT": str(root),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "DOCKER_HOST": "",
        "DOCKER_CONTEXT": "",
        "DRY_RUN": "false",
        "MAX_TIME": "",
        "USE_AIRFLOW_VERSION": "",
        "SKIP_ENVIRONMENT_INITIALIZATION": "false",
        "START_API_SERVER_WITH_EXAMPLES": "false",
        "BREEZE_INIT_COMMAND": "",
        "INIT_SCRIPT_FILE": "",
        "UV_ENV_FILE": "",
        "UV_NO_ENV_FILE": "",
    }

    def write_command(name, body):
        path = binaries / name
        path.write_text("#!/bin/bash\nset -euo pipefail\n" + body)
        path.chmod(0o755)

    write_command("uv", "exit 0\n")
    write_command(
        "replace-runtime-state",
        """
state="$(cd "$1" && pwd -P)"
checkout="${state%/files/verify/smoke}"
/bin/mv "$state" "$state-archived"
/bin/mkdir "$state"
while IFS='=' read -r key value; do
    if [[ "$key" == PROJECT ]]; then
        value="${value%-*}-00000000000000000000000000000000"
        project="$value"
    fi
    printf '%s=%s\n' "$key" "$value" >> "$state/instance.env"
done < "$state-archived/instance.env"
[[ "${REPLACEMENT_PROVISIONING:-0}" == 1 ]] || /usr/bin/touch "$state/started-$project"
printf '%s\n' "$checkout/airflow-core" > "$FIXTURE_ROOT/projects/$project"
""",
    )
    write_command(
        "mkdir",
        """
if [[ "${REPLACE_BEFORE_LOCK:-0}" == 1 && "${1:-}" == */.stopping ]]; then
    replace-runtime-state "${1%/.stopping}"
fi
exec /bin/mkdir "$@"
""",
    )
    write_command(
        "cat",
        """
[[ $# -eq 0 || "${CAT_STATUS:-0}" == 0 ]] || exit "$CAT_STATUS"
if [[ $# -eq 0 && -n "${PUBLICATION_FD:-}" ]]; then
    read -r first
    printf '%s\n' "$first"
    if [[ "$first" == RUN=* ]]; then
        printf '1' >&"$START_NOTIFY_FD"
        read -r permission <&"$PUBLICATION_FD"
    fi
fi
exec /bin/cat "$@"
""",
    )
    write_command(
        "curl",
        """
[[ "${1:-}" == -q && " $* " == *" --noproxy * "* ]] || { echo unsafe-curl-options >&2; exit 95; }
if [[ "${HEALTH_OK:-0}" == 1 ]]; then
    echo '{"metadatabase":{"status":"healthy"},"scheduler":{"status":"healthy"},"triggerer":{"status":"healthy"},"dag_processor":{"status":"healthy"}}'
    exit 0
fi
[[ "${ALLOW_TRIGGER_API:-0}" == 1 ]] || { echo unexpected-api-request >&2; exit 92; }
printf '%s\n' "$*" >> "$FIXTURE_ROOT/api-calls"
case " $* " in
    *" -X PATCH "*) ;;
    *" -X POST "*) echo '{"dag_run_id":"fixture-run"}' ;;
    *"/dagRuns/"*) echo '{"state":"success"}' ;;
    *) if [[ -f "$FIXTURE_ROOT/api-progress" ]]; then echo 200; else echo 404; fi ;;
esac
""",
    )
    write_command(
        "sleep",
        """
if [[ -n "${POLL_CHANGE_FILE:-}" ]]; then
    printf '%s\n' "$POLL_CHANGE_VALUE" > "$POLL_CHANGE_FILE"
    /usr/bin/touch "$FIXTURE_ROOT/api-progress"
    exit 0
fi
if [[ -n "${POLL_RETIRE_STATE:-}" ]]; then
    /bin/mv "$POLL_RETIRE_STATE/instance.env" "$POLL_RETIRE_STATE/stopped.env"
    /usr/bin/touch "$FIXTURE_ROOT/api-progress"
    exit 0
fi
if [[ -n "${POLL_REPLACE_STATE:-}" ]]; then
    replace-runtime-state "$POLL_REPLACE_STATE"
    exit 0
fi
if [[ -n "${RELEASE_PUBLICATION_FD:-}" ]]; then
    if [[ ! -f "$FIXTURE_ROOT/publication-released" ]]; then
        printf 'continue\n' >&"$RELEASE_PUBLICATION_FD"
        /usr/bin/touch "$FIXTURE_ROOT/publication-released"
    fi
    exit 0
fi
exit 93
""",
    )
    write_command(
        "airflow",
        """
[[ "${STOP_DURING_COMMAND:-0}" != 1 ]] || /bin/mkdir "$PWD/files/verify/smoke/.stopping"
[[ "${RETIRE_DURING_COMMAND:-0}" != 1 ]] || /bin/mv "$PWD/files/verify/smoke/instance.env" "$PWD/files/verify/smoke/stopped.env"
[[ "${REPLACE_DURING_COMMAND:-0}" != 1 ]] || replace-runtime-state "$PWD/files/verify/smoke"
if [[ "${CACHE_PROBE:-0}" == 1 ]]; then
    prefix="$FIXTURE_ROOT/shared-pycache"
    if [[ "${PYTHONPYCACHEPREFIX:-}" == /tmp/airflow-verify-* ]]; then
        prefix="$FIXTURE_ROOT/$FIXTURE_CONTAINER_PROJECT-pycache"
    fi
    python3 -I -X "pycache_prefix=$prefix" -c '
import importlib.util, sys
spec = importlib.util.spec_from_file_location("probe", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
print(module.VALUE)
' "$FIXTURE_ROOT/mounted/cache_probe.py" > "$FIXTURE_ROOT/$FIXTURE_CONTAINER_PROJECT-output"
fi
exit "${START_STATUS:-0}"
""",
    )
    write_command(
        "touch",
        """
if [[ "${TOUCH_STATUS:-0}" != 0 ]]; then
    /bin/mkdir "$PWD/files/verify/smoke/.stopping"
    exit "$TOUCH_STATUS"
fi
/usr/bin/touch "$PWD$1"
""",
    )
    write_command(
        "breeze",
        """
if [[ -n "${UV_ENV_FILE:-}" && "${UV_NO_ENV_FILE:-}" != true ]]; then source "$UV_ENV_FILE"; fi
printf '%s\t' "$PWD" "$@" >> "$FIXTURE_ROOT/calls"
printf '\n' >> "$FIXTURE_ROOT/calls"
[[ "${DRY_RUN:-false}" != true ]] || exit 0
project="$3"
case "$1" in
    shell)
        if [[ "${SIMULATE_IMAGE_CONTEXT_SWITCH:-0}" == 1 && " $* " != *" --docker-host "* ]]; then
            printf '%s\n' fixture-context-b > "$FIXTURE_ROOT/default-context"
        fi
        context="${DOCKER_CONTEXT:-fixture-context-a}"
        if [[ -z "${DOCKER_CONTEXT:-}" && -f "$FIXTURE_ROOT/default-context" ]]; then context="$(cat "$FIXTURE_ROOT/default-context")"; fi
        daemon=fixture-daemon-a
        [[ "$context" != fixture-context-b && "${DOCKER_HOST:-}" != unix:///fixture/docker-b.sock ]] || daemon=fixture-daemon-b
        if [[ -n "${DOCKER_CONTEXT:-}" && -f "$FIXTURE_ROOT/context-endpoint-changed" ]]; then daemon=fixture-daemon-b; fi
        echo "$daemon" > "$FIXTURE_ROOT/projects/$project-daemon"
        if [[ -n "${START_FD:-}" ]]; then
            /bin/bash -c '
                trap "" TERM
                printf "1" >&"$START_NOTIFY_FD"
                read -r permission <&"$START_FD"
                printf "%s\n" "$PWD/airflow-core" > "$FIXTURE_ROOT/projects/$1"
            ' fixture "$project"
        fi
        mount="$PWD/airflow-core"
        if [[ "${MOUNT_SOURCES:-}" == skip && " $* " != *" --mount-sources selected "* ]]; then mount=/image; fi
        printf '%s\n' "$mount" > "$FIXTURE_ROOT/projects/$project"
        [[ "${MAKE_STOP_LOCK:-0}" != 1 ]] || /bin/mkdir "$PWD/files/verify/smoke/.stopping"
        [[ "${SKIP_CONTAINER_COMMAND:-0}" != 1 ]] || exit 0
        export FIXTURE_CONTAINER_PROJECT="$project"
        export PYTHONPYCACHEPREFIX=/root/.cache/pycache
        if [[ "${CACHE_PROBE:-0}" == 1 ]]; then /bin/ln -sfn "$PWD/airflow-core" "$FIXTURE_ROOT/mounted"; fi
        /bin/bash -c "$(sed 's|source /files/|source ./files/|' <<< "${!#}")" ;;
    down)
        if [[ -n "${DOWN_SIGNAL:-}" ]]; then kill -"$DOWN_SIGNAL" "$FIXTURE_SCRIPT_PID"; exit 1; fi
        [[ "${DOWN_STATUS:-0}" == 0 ]] || exit "$DOWN_STATUS"
        if [[ "${REPLACE_DURING_DOWN:-0}" == 1 ]]; then
            replace-runtime-state "$PWD/files/verify/smoke"
            /bin/mkdir "$PWD/files/verify/smoke/.stopping"
        fi
        rm -f "$FIXTURE_ROOT/projects/$project" ;;
    exec) ;;
    *) exit 90 ;;
esac
""",
    )
    write_command(
        "docker",
        """
case "$1" in
    context)
        case "$2" in
            show)
                [[ "${CONTEXT_SHOW_STATUS:-0}" == 0 ]] || exit "$CONTEXT_SHOW_STATUS"
                [[ "${DOCKER_EMPTY_CONTEXT:-0}" != 1 ]] || exit 0
                if [[ -n "${DOCKER_CONTEXT:-}" ]]; then echo "$DOCKER_CONTEXT"
                elif [[ -f "$FIXTURE_ROOT/default-context" ]]; then cat "$FIXTURE_ROOT/default-context"
                else echo fixture-context-a; fi ;;
            inspect)
                [[ "${CONTEXT_INSPECT_STATUS:-0}" == 0 ]] || exit "$CONTEXT_INSPECT_STATUS"
                [[ "${DOCKER_EMPTY_ENDPOINT:-0}" != 1 ]] || exit 0
                endpoint=unix:///fixture/docker.sock
                [[ "$3" != fixture-context-b ]] || endpoint=unix:///fixture/docker-b.sock
                echo "${DOCKER_ENDPOINT_OVERRIDE:-$endpoint}" ;;
            *) exit 94 ;;
        esac ;;
    info)
        [[ "${DOCKER_INFO_STATUS:-0}" == 0 ]] || exit "$DOCKER_INFO_STATUS"
        [[ "${DOCKER_EMPTY_ID:-0}" != 1 ]] || exit 0
        daemon="${DOCKER_DAEMON:-fixture-daemon-a}"
        [[ "${DOCKER_CONTEXT:-}" != fixture-context-b && "${DOCKER_HOST:-}" != unix:///fixture/docker-b.sock ]] || daemon=fixture-daemon-b
        echo "$daemon"
        [[ "${MUTATE_CONTEXT_AFTER_INFO:-0}" != 1 ]] || /usr/bin/touch "$FIXTURE_ROOT/context-endpoint-changed" ;;
    ps)
        [[ "${DOCKER_STATUS:-0}" == 0 ]] || exit "$DOCKER_STATUS"
        [[ "${NO_RUNNING_CONTAINER:-0}" != 1 ]] || exit 0
        if [[ "${STOPPED:-0}" == 1 && " $* " != *" -a "* ]]; then exit 0; fi
        project=""
        for arg in "$@"; do
            case "$arg" in label=com.docker.compose.project=*) project="${arg#*=}"; project="${project#*=}" ;; esac
        done
        format="${!#}"
        emit_container() {
            if [[ "$format" == '{{.ID}}' ]]; then echo "$1-id"; else echo "$1"; fi
        }
        if [[ -f "$FIXTURE_ROOT/projects/$project-replacement" ]]; then
            if [[ "$format" == '{{.Names}}' ]]; then echo "$project"; else emit_container "$project-other"; fi
            exit 0
        fi
        [[ ! -f "$FIXTURE_ROOT/projects/$project" ]] || emit_container "$project"
        if [[ -f "$FIXTURE_ROOT/projects/$project-other" && ( " $* " == *" -a "* || "${MULTIPLE_RUNNING_CONTAINERS:-0}" == 1 ) ]]; then emit_container "$project-other"; fi
        ;;
    inspect)
        [[ "${INSPECT_STATUS:-0}" == 0 ]] || exit "$INSPECT_STATUS"
        project="${2%-id}"
        cat "$FIXTURE_ROOT/projects/$project"
        if [[ "${EXEC_PEER_AFTER_VALIDATION:-0}" == 1 ]]; then
            count=0
            [[ ! -f "$FIXTURE_ROOT/inspections" ]] || count="$(cat "$FIXTURE_ROOT/inspections")"
            count=$((count + 1))
            echo "$count" > "$FIXTURE_ROOT/inspections"
            if [[ "$count" == 2 ]]; then
                cat "$FIXTURE_ROOT/projects/$project" > "$FIXTURE_ROOT/projects/$project-other"
            fi
        fi ;;
    exec)
        printf '%s\t' "$PWD" "$@" >> "$FIXTURE_ROOT/calls"
        printf '\n' >> "$FIXTURE_ROOT/calls" ;;
    port) printf '%s\n' "${PORT_BINDING:-127.0.0.1:49000}" ;;
    *) exit 91 ;;
esac
""",
    )
    # Never fall through to installed Docker/Breeze, even in a differently configured CI host.
    for name in ("uv", "breeze", "docker", "curl", "sleep", "airflow", "touch"):
        assert shutil.which(name, path=env["PATH"]) == str(binaries / name)

    def run_git(*args):
        subprocess.run(["git", *map(str, args)], env=env, check=True, capture_output=True)

    a, b = root / "tree a", root / "tree b"
    run_git("init", a)
    run_git(
        "-C",
        a,
        "-c",
        "user.name=fixture",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "--allow-empty",
        "-m",
        "fixture",
    )
    run_git("-C", a, "worktree", "add", "--detach", b, "HEAD")
    for tree in (a, b):
        (tree / "airflow-core").mkdir()

    class Runtime:
        trees = (a, b)

        @contextlib.contextmanager
        def start_pending(self, tree, expected_status=0, before_publication=False):
            gate_read, gate_write = os.pipe()
            notify_read, notify_write = os.pipe()
            with subprocess.Popen(
                ["/bin/bash", str(SCRIPTS / "start.sh"), "smoke"],
                cwd=tree,
                env={
                    **env,
                    "PUBLICATION_FD" if before_publication else "START_FD": str(gate_read),
                    "START_NOTIFY_FD": str(notify_write),
                },
                pass_fds=(gate_read, notify_write),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            ) as process:
                os.close(gate_read)
                os.close(notify_write)
                try:
                    readable, _, _ = select.select([notify_read], [], [], 20)
                    assert readable and os.read(notify_read, 1) == b"1"
                    self.publication_release_fd = gate_write
                    yield process
                finally:
                    with contextlib.suppress(BrokenPipeError):
                        os.write(gate_write, b"continue\n")
                    os.close(gate_write)
                    stdout, stderr = process.communicate(timeout=20)
                    assert process.returncode == expected_status, stdout + stderr
                    readable, _, _ = select.select([notify_read], [], [], 20)
                    assert readable and os.read(notify_read, 1) == b""
                    os.close(notify_read)

        def run(self, tree, script, *args, status=0, **overrides):
            result = subprocess.run(
                [
                    "/bin/bash",
                    "-c",
                    'export FIXTURE_SCRIPT_PID=$$; exec /bin/bash "$@"',
                    "fixture",
                    str(SCRIPTS / f"{script}.sh"),
                    "smoke",
                    *args,
                ],
                cwd=tree,
                check=False,
                pass_fds=(int(overrides["RELEASE_PUBLICATION_FD"]),)
                if "RELEASE_PUBLICATION_FD" in overrides
                else (),
                env={**env, **overrides},
                text=True,
                capture_output=True,
                timeout=20,
            )
            assert result.returncode == status, result.stdout + result.stderr
            return result

        def get_state_dir(self, tree):
            return tree / "files/verify/smoke"

        def get_project(self, tree):
            path = self.get_state_dir(tree) / "instance.env"
            if not path.exists():
                path = self.get_state_dir(tree) / "stopped.env"
            return next(
                line.removeprefix("PROJECT=")
                for line in path.read_text().splitlines()
                if line.startswith("PROJECT=")
            )

        def get_status_file(self, tree, status):
            return self.get_state_dir(tree) / f"{status}-{self.get_project(tree)}"

        def get_calls(self):
            if not (root / "calls").exists():
                return []
            return [
                line.split("\t", 1)[1].rstrip("\t").split("\t")
                for line in (root / "calls").read_text().splitlines()
            ]

        def set_mount(self, tree, source):
            self.get_container_file(tree).write_text(str(source))

        def get_container_file(self, tree):
            return registry / self.get_project(tree)

        def add_foreign_container(self, tree, source):
            (registry / f"{self.get_project(tree)}-other").write_text(str(source))

        def get_api_calls(self):
            if not (root / "api-calls").exists():
                return []
            return (root / "api-calls").read_text().splitlines()

        def get_replacement_marker(self, tree):
            return registry / f"{self.get_project(tree)}-replacement"

        def get_provisioning_daemon(self, tree):
            return (registry / f"{self.get_project(tree)}-daemon").read_text().strip()

        def has_context_switch(self):
            return (root / "default-context").exists()

        def get_cache_output(self, tree):
            return (root / f"{self.get_project(tree)}-output").read_text().strip()

    return Runtime()


def test_failed_start_cleanup_is_scoped_to_its_worktree(runtime):
    a, b = runtime.trees
    runtime.run(a, "start")
    runtime.run(b, "start", status=7, START_STATUS="7")
    project_a, project_b = runtime.get_project(a), runtime.get_project(b)
    assert project_a != project_b
    runtime.run(b, "check-checkout", status=1)
    runtime.run(b, "stop")
    runtime.run(b, "stop", status=1)
    assert (runtime.get_state_dir(b) / "stopped.env").is_file()
    assert runtime.get_calls()[-1] == ["down", "--project-name", project_b, "--cleanup-build-cache"]
    assert len(runtime.get_calls()) == 3
    runtime.run(a, "check-checkout")


def test_shared_files_reject_another_checkout_without_overwriting(runtime):
    a, b = runtime.trees
    runtime.run(a, "start")
    (b / "files").symlink_to(a / "files", target_is_directory=True)
    before = (runtime.get_state_dir(a) / "instance.env").read_bytes()
    runtime.run(b, "start", status=1)
    for script, args in INSTANCE_COMMANDS:
        result = runtime.run(b, script, *args, status=1)
        assert "another checkout" in result.stderr
    assert len(runtime.get_calls()) == 1
    assert (runtime.get_state_dir(a) / "instance.env").read_bytes() == before
    runtime.run(a, "check-checkout")


@pytest.mark.parametrize("script,args", INSTANCE_COMMANDS)
def test_foreign_mount_rejected_before_use_including_stopped_container(runtime, script, args):
    a, b = runtime.trees
    runtime.run(b, "start")
    runtime.set_mount(b, a / "airflow-core")
    result = runtime.run(b, script, *args, status=1, STOPPED="1")
    assert "mounts" in result.stderr
    assert len(runtime.get_calls()) == 1
    assert (runtime.get_state_dir(b) / "instance.env").is_file()


def test_stop_retry_and_invalidate_every_operation(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.run(a, "stop", status=8, DOWN_STATUS="8")
    assert (runtime.get_state_dir(a) / "instance.env").is_file()
    runtime.run(a, "stop")
    for script, args in INSTANCE_COMMANDS:
        result = runtime.run(a, script, *args, status=1)
        assert "already stopped" in result.stderr
    runtime.run(a, "start", status=1)
    assert len(runtime.get_calls()) == 3


@pytest.mark.parametrize(
    "field,value",
    [("OWNER_CHECKOUT", "/another-checkout"), ("RUN", "another-run"), ("PROJECT", "verify-smoke")],
)
def test_invalid_ownership_cannot_select_cleanup_project(runtime, field, value):
    a, b = runtime.trees
    runtime.run(a, "start")
    runtime.run(b, "start")
    path = runtime.get_state_dir(b) / "instance.env"
    fields = dict(line.split("=", 1) for line in path.read_text().splitlines())
    fields[field] = value
    path.write_text("".join(f"{key}={value}\n" for key, value in fields.items()))
    runtime.run(b, "stop", status=1)
    assert len(runtime.get_calls()) == 2


def test_legacy_state_cannot_select_cleanup_project(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    (runtime.get_state_dir(a) / "instance.env").write_text(
        """RUN=smoke
PROJECT=verify-smoke
BACKEND=postgres
PYTHON=3.11
"""
    )
    result = runtime.run(a, "stop", status=1)
    assert "no checkout ownership" in result.stderr
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize("newline", ["\n", ""])
def test_state_is_not_executed_as_shell_code(runtime, newline):
    a, _ = runtime.trees
    runtime.run(a, "start")
    with (runtime.get_state_dir(a) / "instance.env").open("a") as state:
        state.write(f"EXTRA=$(breeze down --project-name verify-smoke){newline}")
    runtime.run(a, "stop", status=1)
    assert len(runtime.get_calls()) == 1


def test_partial_start_without_container_can_be_cleaned(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=7, START_STATUS="7")
    project = runtime.get_project(a)
    runtime.get_container_file(a).unlink()
    runtime.run(a, "stop")
    assert runtime.get_calls()[-1] == ["down", "--project-name", project, "--cleanup-build-cache"]


def test_docker_failure_prevents_cleanup(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.run(a, "stop", status=1, DOCKER_STATUS="9")
    assert len(runtime.get_calls()) == 1
    assert (runtime.get_state_dir(a) / "instance.env").is_file()


@pytest.mark.parametrize("args", [(), ("-c", "airflow dags list -o plain")])
def test_exec_selects_recorded_project_and_preserves_arguments(runtime, args):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.run(a, "exec", "--", *args)
    assert runtime.get_calls()[-1] == [
        "exec",
        "-i",
        "--env",
        f"PYTHONPYCACHEPREFIX=/tmp/airflow-verify-{runtime.get_project(a)}",
        f"{runtime.get_project(a)}-id",
        "/opt/airflow/scripts/docker/entrypoint_exec.sh",
        *args,
    ]


def test_reusing_evidence_name_gets_new_project(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    old_project = runtime.get_project(a)
    runtime.run(a, "stop")
    runtime.get_state_dir(a).rename(runtime.get_state_dir(a).with_name("archived"))
    runtime.run(a, "start")
    assert runtime.get_project(a) != old_project


def test_stop_in_progress_prevents_duplicate_cleanup(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    (runtime.get_state_dir(a) / ".stopping").mkdir()
    runtime.run(a, "stop", status=1)
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize("script", ["wait-healthy", "trigger-dag", "exec"])
def test_failed_start_rejects_operations(runtime, script):
    a, _ = runtime.trees
    runtime.run(a, "start", status=7, START_STATUS="7")
    result = runtime.run(a, script, status=1)
    assert "start failed" in result.stderr
    assert len(runtime.get_calls()) == 1


def test_stop_during_provisioning_preserves_cleanup_state(runtime):
    a, _ = runtime.trees
    with runtime.start_pending(a):
        runtime.run(a, "stop", status=1)
        assert (runtime.get_state_dir(a) / "instance.env").is_file()
        assert not (runtime.get_state_dir(a) / "stopped.env").exists()
    assert len(runtime.get_calls()) == 1
    runtime.run(a, "stop")


@pytest.mark.parametrize("dry_run", ["true", "1", "yes"])
def test_dry_run_cannot_retire_state(runtime, dry_run):
    a, _ = runtime.trees
    runtime.run(a, "start", status=1, DRY_RUN=dry_run)
    assert not runtime.get_state_dir(a).exists()
    runtime.run(a, "start")
    runtime.run(a, "exec", "--", "-c", "echo probe", status=1, DRY_RUN=dry_run)
    runtime.run(a, "stop", status=1, DRY_RUN=dry_run)
    assert (runtime.get_state_dir(a) / "instance.env").is_file()
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize("signal,status", [("HUP", 129), ("TERM", 143), ("INT", 130)])
def test_interrupted_stop_releases_lock_and_preserves_state(runtime, signal, status):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.run(a, "stop", status=status, DOWN_SIGNAL=signal)
    assert (runtime.get_state_dir(a) / "instance.env").is_file()
    assert not (runtime.get_state_dir(a) / ".stopping").exists()
    runtime.run(a, "stop")


@pytest.mark.parametrize("script,args", INSTANCE_COMMANDS)
def test_second_foreign_container_rejected(runtime, script, args):
    a, b = runtime.trees
    runtime.run(a, "start")
    runtime.add_foreign_container(a, b / "airflow-core")
    result = runtime.run(a, script, *args, status=1)
    assert "mounts" in result.stderr
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize("script,args", [("check-checkout", ()), ("exec", ("--", "-c", "echo probe"))])
def test_check_checkout_reports_missing_running_container(runtime, script, args):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(a, script, *args, status=1, STOPPED="1")
    assert "no running airflow container" in result.stderr
    assert len(runtime.get_calls()) == 1


def test_wait_health_detects_failure_during_polling(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(
        a,
        "wait-healthy",
        "2",
        status=1,
        STOPPED="1",
        POLL_CHANGE_FILE=str(runtime.get_status_file(a, "failed")),
        POLL_CHANGE_VALUE="7",
    )
    assert "start failed" in result.stderr


def test_wait_health_detects_foreign_mount_during_polling(runtime):
    a, b = runtime.trees
    runtime.run(a, "start")
    container_file = runtime.get_container_file(a)
    container_file.unlink()
    result = runtime.run(
        a,
        "wait-healthy",
        "2",
        status=1,
        POLL_CHANGE_FILE=str(container_file),
        POLL_CHANGE_VALUE=str(b / "airflow-core"),
    )
    assert "mounts" in result.stderr


def test_container_exit_during_cleanup_is_not_start_failure(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=143, START_STATUS="143", STOP_DURING_COMMAND="1")
    assert not runtime.get_status_file(a, "failed").exists()


def test_provisioning_failure_during_stop_keeps_failure_state(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=7, TOUCH_STATUS="7")
    assert runtime.get_status_file(a, "failed").read_text().strip() == "7"


def test_exec_requires_argument_separator(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(a, "exec", "-c", "echo probe", status=1)
    assert "expected --" in result.stderr
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize("signal,status", [("HUP", 129), ("TERM", 143), ("INT", 130)])
def test_cancelled_provisioning_can_be_cleaned(runtime, signal, status):
    a, _ = runtime.trees
    with runtime.start_pending(a, expected_status=status) as process:
        container_file = runtime.get_container_file(a)
        process.send_signal(getattr(signal_module, f"SIG{signal}"))
        process.wait(timeout=20)
        assert runtime.get_status_file(a, "failed").read_text().strip() == str(status)
        assert not runtime.get_status_file(a, "started").exists()
        assert not container_file.exists()
        runtime.run(a, "stop")
    assert not container_file.exists()


def test_disappearing_container_preserves_cleanup_state(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(a, "stop", status=1, INSPECT_STATUS="7")
    assert "cannot inspect" in result.stderr
    assert (runtime.get_state_dir(a) / "instance.env").is_file()
    assert len(runtime.get_calls()) == 1


def test_retired_start_exit_does_not_recreate_failure_state(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=143, START_STATUS="143", RETIRE_DURING_COMMAND="1")
    assert (runtime.get_state_dir(a) / "stopped.env").is_file()
    assert not runtime.get_status_file(a, "failed").exists()


@pytest.mark.parametrize(
    "option,value",
    [
        ("MAX_TIME", "1"),
        ("USE_AIRFLOW_VERSION", "3.2.0"),
        ("SKIP_ENVIRONMENT_INITIALIZATION", "true"),
        ("START_API_SERVER_WITH_EXAMPLES", "true"),
    ],
)
def test_incompatible_breeze_options_rejected_before_start(runtime, option, value):
    a, _ = runtime.trees
    result = runtime.run(a, "start", status=1, **{option: value})
    assert f"unset {option}" in result.stderr
    assert not runtime.get_state_dir(a).exists()
    assert runtime.get_calls() == []


def test_success_without_container_command_keeps_cleanup_state(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=1, SKIP_CONTAINER_COMMAND="1")
    assert runtime.get_status_file(a, "failed").read_text().strip() == "1"
    runtime.run(a, "stop")


def test_start_forces_checkout_mounts(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", MOUNT_SOURCES="skip")
    runtime.run(a, "check-checkout")
    runtime.run(a, "stop")


@pytest.mark.parametrize("script,args", INSTANCE_COMMANDS)
def test_changed_docker_daemon_cannot_operate_or_retire_state(runtime, script, args):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(a, script, *args, status=1, DOCKER_DAEMON="fixture-daemon-b")
    assert "another Docker daemon" in result.stderr
    assert (runtime.get_state_dir(a) / "instance.env").is_file()
    assert len(runtime.get_calls()) == 1


def test_trigger_aborts_after_retirement_during_parse_wait(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(
        a,
        "trigger-dag",
        "verify_probe",
        status=1,
        ALLOW_TRIGGER_API="1",
        http_proxy="http://proxy.invalid:8080",
        NO_PROXY="localhost",
        POLL_RETIRE_STATE=str(runtime.get_state_dir(a)),
    )
    assert "already stopped" in result.stderr
    assert len(runtime.get_api_calls()) == 1
    assert runtime.get_api_calls()[0].startswith("-q --noproxy * ")


def test_trigger_aborts_after_container_replacement_during_parse_wait(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.add_foreign_container(a, a / "airflow-core")
    result = runtime.run(
        a,
        "trigger-dag",
        "verify_probe",
        status=1,
        ALLOW_TRIGGER_API="1",
        POLL_CHANGE_FILE=str(runtime.get_replacement_marker(a)),
        POLL_CHANGE_VALUE="1",
    )
    assert "container or port changed" in result.stderr
    assert len(runtime.get_api_calls()) == 1


def test_failure_before_breeze_launch_can_be_cleaned(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=9, CAT_STATUS="9")
    assert runtime.get_status_file(a, "failed").read_text().strip() == "9"
    assert runtime.get_calls() == []
    runtime.run(a, "stop")


def test_successful_launcher_exit_without_running_container_can_be_cleaned(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=1, NO_RUNNING_CONTAINER="1")
    assert runtime.get_status_file(a, "failed").read_text().strip() == "1"
    runtime.run(a, "stop")


@pytest.mark.parametrize(
    "overrides",
    [
        {"DOCKER_INFO_STATUS": "9"},
        {"DOCKER_EMPTY_ID": "1"},
        {"CONTEXT_SHOW_STATUS": "9"},
        {"DOCKER_EMPTY_CONTEXT": "1"},
        {"CONTEXT_INSPECT_STATUS": "9"},
        {"DOCKER_EMPTY_ENDPOINT": "1"},
        {"BREEZE_INIT_COMMAND": "echo override"},
        {"INIT_SCRIPT_FILE": "custom.sh"},
    ],
)
def test_unsafe_start_configuration_prevents_provisioning(runtime, overrides):
    a, _ = runtime.trees
    runtime.run(a, "start", status=1, **overrides)
    assert not runtime.get_state_dir(a).exists()
    assert runtime.get_calls() == []


def test_image_preparation_cannot_switch_docker_context(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", SIMULATE_IMAGE_CONTEXT_SWITCH="1")
    assert runtime.get_provisioning_daemon(a) == "fixture-daemon-a"
    assert not runtime.has_context_switch()
    runtime.run(a, "stop")


def test_explicit_docker_host_does_not_require_a_context(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", DOCKER_HOST="unix:///fixture/docker.sock", CONTEXT_SHOW_STATUS="9")
    runtime.run(a, "stop", DOCKER_HOST="unix:///fixture/docker.sock", CONTEXT_SHOW_STATUS="9")


def test_success_without_container_command_during_stop_can_be_cleaned(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", status=1, SKIP_CONTAINER_COMMAND="1", MAKE_STOP_LOCK="1")
    assert runtime.get_status_file(a, "failed").read_text().strip() == "1"
    (runtime.get_state_dir(a) / ".stopping").rmdir()
    runtime.run(a, "stop")


def test_delayed_stop_cannot_remove_replacement_project(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    original = runtime.get_container_file(a)
    runtime.run(a, "stop", REPLACE_BEFORE_LOCK="1")
    assert not original.exists()
    assert runtime.get_container_file(a).exists()
    assert len(runtime.get_calls()) == 2


def test_health_wait_cannot_report_replacement_project(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(
        a, "wait-healthy", "2", status=1, STOPPED="1", POLL_REPLACE_STATE=str(runtime.get_state_dir(a))
    )
    assert "project changed" in result.stderr


@pytest.mark.parametrize("exit_status", [0, 143])
def test_delayed_launcher_cannot_mark_replacement_as_failed(runtime, exit_status):
    a, _ = runtime.trees
    runtime.run(
        a,
        "start",
        status=exit_status,
        START_STATUS=str(exit_status),
        REPLACE_DURING_COMMAND="1",
        REPLACEMENT_PROVISIONING="1",
    )
    assert not runtime.get_status_file(a, "failed").exists()
    result = runtime.run(a, "stop", status=1)
    assert "still provisioning" in result.stderr
    assert len(runtime.get_calls()) == 1


@pytest.mark.parametrize(
    "overrides",
    [
        {"DOCKER_HOST": "tcp://remote.example:2375"},
        {"DOCKER_HOST": "ssh://remote.example"},
        {"DOCKER_ENDPOINT_OVERRIDE": "tcp://remote.example:2375"},
    ],
)
def test_remote_docker_endpoint_rejected_before_start(runtime, overrides):
    a, _ = runtime.trees
    result = runtime.run(a, "start", status=1, **overrides)
    assert "local Docker Unix socket" in result.stderr
    assert not runtime.get_state_dir(a).exists()
    assert runtime.get_calls() == []


@pytest.mark.parametrize("binding", ["0.0.0.0:49000", "[::1]:49000", "127.0.0.1:49000\n[::1]:49000"])
def test_trigger_rejects_non_loopback_or_ambiguous_binding(runtime, binding):
    a, _ = runtime.trees
    runtime.run(a, "start")
    result = runtime.run(a, "trigger-dag", "verify_probe", status=1, PORT_BINDING=binding)
    assert "single IPv4 loopback binding" in result.stderr
    assert runtime.get_api_calls() == []


def test_exec_rejects_multiple_same_checkout_containers(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.add_foreign_container(a, a / "airflow-core")
    result = runtime.run(a, "exec", "--", "-c", "echo probe", status=1, MULTIPLE_RUNNING_CONTAINERS="1")
    assert "multiple running airflow containers" in result.stderr
    assert len(runtime.get_calls()) == 1


def test_stop_retires_and_unlocks_original_directory_during_replacement(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    original = runtime.get_container_file(a)
    runtime.run(a, "stop", REPLACE_DURING_DOWN="1")
    current = runtime.get_state_dir(a)
    archived = current.with_name("smoke-archived")
    assert (current / "instance.env").exists()
    assert (current / ".stopping").exists()
    assert not (current / "stopped.env").exists()
    assert (archived / "stopped.env").exists()
    assert not (archived / ".stopping").exists()
    assert runtime.get_container_file(a).exists()
    assert not original.exists()


@pytest.mark.parametrize("file", ["environment_variables.env", "init.sh"])
def test_custom_breeze_configuration_rejected_before_start_or_exec(runtime, file):
    a, _ = runtime.trees
    config = a / "files/airflow-breeze-config" / file
    config.parent.mkdir(parents=True)
    config.write_text("export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=shared_database\n")
    runtime.run(a, "start", status=1)
    assert not runtime.get_state_dir(a).exists()
    assert runtime.get_calls() == []
    config.unlink()
    runtime.run(a, "start")
    config.write_text("export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=shared_database\n")
    runtime.run(a, "exec", "--", "-c", "echo probe", status=1)
    assert len(runtime.get_calls()) == 1
    runtime.run(a, "stop")


def test_exec_keeps_validated_id_when_another_container_appears(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    runtime.run(a, "exec", "--", "-c", "echo probe", EXEC_PEER_AFTER_VALIDATION="1")
    assert runtime.get_calls()[-1][4] == f"{runtime.get_project(a)}-id"


def test_named_context_mutation_cannot_redirect_provisioning(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start", DOCKER_CONTEXT="fixture-context-a", MUTATE_CONTEXT_AFTER_INFO="1")
    assert runtime.get_provisioning_daemon(a) == "fixture-daemon-a"
    runtime.run(a, "stop", DOCKER_HOST="unix:///fixture/docker.sock")


def test_uv_environment_file_cannot_reenable_dry_run_cleanup(runtime):
    a, _ = runtime.trees
    runtime.run(a, "start")
    container = runtime.get_container_file(a)
    dotenv = a / "breeze.env"
    dotenv.write_text("DRY_RUN=true\nDOCKER_CONTEXT=fixture-context-b\n")
    runtime.run(a, "stop", UV_ENV_FILE=str(dotenv))
    assert not container.exists()
    assert (runtime.get_state_dir(a) / "stopped.env").exists()


def test_worktrees_do_not_reuse_equal_size_equal_mtime_bytecode(runtime):
    a, b = runtime.trees
    for tree, value in ((a, "from-a"), (b, "from-b")):
        source = tree / "airflow-core/cache_probe.py"
        source.write_text(f"VALUE = {value!r}\n")
        os.utime(source, (1234567890, 1234567890))
        runtime.run(tree, "start", CACHE_PROBE="1")
        assert runtime.get_cache_output(tree) == value


def test_health_wait_awaits_atomic_manifest_publication(runtime):
    a, _ = runtime.trees
    with runtime.start_pending(a, before_publication=True):
        assert not (runtime.get_state_dir(a) / "instance.env").exists()
        assert (runtime.get_state_dir(a) / "instance.env.tmp").exists()
        result = runtime.run(
            a, "wait-healthy", "10", RELEASE_PUBLICATION_FD=str(runtime.publication_release_fd), HEALTH_OK="1"
        )
        assert "healthy: http://127.0.0.1:" in result.stdout


def test_health_wait_timeout_before_start_does_not_create_state(runtime):
    a, _ = runtime.trees
    result = runtime.run(a, "wait-healthy", "0", status=1)
    assert "not healthy after 0s" in result.stderr
    assert not runtime.get_state_dir(a).exists()
