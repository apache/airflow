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
"""
`Agent Skills <https://agentskills.io>`__ sources for Airflow, and the pydantic-ai capability that offers them.

``resolve_skills`` and ``GitSkills`` do not depend on an agent framework. They resolve skill
*sources* -- a local directory or a ``GitSkills`` descriptor -- into local ``SKILL.md``
directories, cloning Git repositories with a token taken from an Airflow connection. The
output is a list of directory paths, the interchange format every Agent Skills implementation
consumes (pydantic-ai-skills, LangChain DeepAgents, Strands), so the same Airflow credential
handling works across frameworks.

For pydantic-ai use :class:`AgentSkills`, or the deprecated
:class:`~airflow.providers.common.ai.toolsets.skills.AgentSkillsToolset` binding. For other frameworks,
resolve the directories yourself::

    from airflow.providers.common.ai.skills import GitSkills, resolve_skills

    with resolve_skills(["./skills", GitSkills(repo_url="https://...", conn_id="github")]) as dirs:
        # LangChain DeepAgents
        agent = create_deep_agent(model=..., skills=dirs)
        # ...or Strands, whose own AgentSkills plugin is not the capability above
        agent = Agent(plugins=[AgentSkills(skills=dirs)])

Resolution (connection lookup, clone) happens when ``resolve_skills`` is entered,
so run it inside the task, not at module import / DAG-parse time. The context
manager removes any cloned directories on exit.
"""

from __future__ import annotations

import copy
import logging
import os
import shutil
import tempfile
import weakref
from collections.abc import Callable, Collection, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Union
from urllib.parse import urlsplit

from pydantic_ai.capabilities import AbstractCapability, CombinedCapability
from pydantic_ai.tools import AgentDepsT

from airflow.providers.common.ai.exceptions import SkillsConfigurationError
from airflow.providers.common.ai.utils.skill_files import (
    TOOLSET_ID,
    build_skill_files_toolset,
    get_loaded_skill_name,
)
from airflow.providers.common.ai.utils.skills_xcom import OfferedSkill, publish_skills_xcom

if TYPE_CHECKING:
    from pydantic_ai import RunContext
    from pydantic_ai.capabilities import ValidatedToolArgs, WrapRunHandler
    from pydantic_ai.messages import ModelMessage, ToolCallPart
    from pydantic_ai.models import ModelRequestContext
    from pydantic_ai.run import AgentRunResult
    from pydantic_ai.tools import ToolDefinition
    from pydantic_ai.toolsets import AbstractToolset
    from pydantic_ai.workspaces import LocalWorkspaceBackend
    from pydantic_ai_harness.skills import Skills

log = logging.getLogger(__name__)

__all__ = ["AgentSkills", "GitSkills", "SkillSource", "resolve_skills"]


@dataclass
class GitSkills:
    """
    Agent Skills cloned from a Git repository when resolved.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    :param repo_url: HTTPS or SSH URL of the repository to clone.
    :param conn_id: Airflow ``git`` connection used for credentials, resolved
        through the Git provider's ``GitHook`` (HTTPS token in the connection
        password, or an SSH key in the connection's extra). **Set this for private
        repositories.** Plain ``http://`` is rejected when ``conn_id`` is set so a
        credential is never sent in cleartext, and a ``repo_url`` with embedded
        credentials is rejected (use ``conn_id`` instead). When ``conn_id`` is
        ``None`` the clone is unauthenticated; as with any ``git clone``, the
        worker's own git configuration (credential helpers, SSH agent) may still
        apply, so run workers without ambient git credentials if you need strict
        isolation.
    :param path: Sub-path inside the repository that holds the skill directories
        (e.g. ``"skills"``). Defaults to the repository root.
    :param branch: Branch, tag, or ref to check out. Defaults to the
        repository's default branch.

    .. warning::

        Skill bundles can contain scripts an agent may run on the worker. Because
        the repository is fetched at run time, anyone who can modify it can
        introduce code that runs in your environment, outside DAG review. Point
        ``repo_url`` at a trusted repository and set ``branch`` to a tag, which moves less often than a
        branch but can still be moved by anyone who can push to the repository; a commit SHA cannot be pinned.
    """

    repo_url: str
    conn_id: str | None = None
    path: str = ""
    branch: str | None = None


SkillSource = Union[str, "os.PathLike[str]", GitSkills]


@dataclass(frozen=True)
class _SkillsLocation:
    """A resolved skills directory, with the Git source and commit it was cloned from."""

    directory: str
    git: GitSkills | None = None
    commit: str | None = None


@dataclass(frozen=True)
class _PublishedSkills:
    """What a run of ``AgentSkills`` publishes to the skills XCom when it ends."""

    run_id: str | None
    locations: tuple[_SkillsLocation, ...]
    skills: tuple[OfferedSkill, ...]


@dataclass
class _RunMessages:
    """The message list of one run, as of the last model request."""

    messages: Sequence[ModelMessage] = ()


def _clone_git(source: GitSkills) -> tuple[str, str, str | None]:
    """
    Clone *source* into a fresh temp dir; return (skills_dir, temp_dir_to_remove, commit).

    When ``conn_id`` is set, credentials come from the Airflow ``git`` connection
    via ``GitHook`` (HTTPS token or SSH key). The token is stripped from the
    clone's ``.git/config`` afterwards so a skill script in the checkout cannot
    read it back, interactive credential prompts are disabled, and the temp dir is
    removed if the clone fails. As with any ``git clone``, the worker's own git
    configuration (credential helpers, SSH agent) may still apply.
    """
    try:
        from git import Repo
    except ImportError as e:
        raise ValueError(
            "GitSkills requires GitPython. Install the 'skills' extra: "
            "pip install 'apache-airflow-providers-common-ai[skills]'."
        ) from e

    # Reject credentials embedded directly in the URL: they would be stored in
    # the serialized DAG, written back into .git/config by the scrub below, and
    # leak into error messages. Credentials must come from ``conn_id`` instead.
    split = urlsplit(source.repo_url)
    if split.username or split.password:
        raise ValueError(
            "GitSkills repo_url must not embed a username or password; pass credentials "
            "through a git connection via conn_id instead."
        )
    if source.conn_id and source.repo_url.startswith("http://"):
        raise ValueError(
            f"GitSkills refuses to send credentials from conn_id {source.conn_id!r} over plain "
            f"http://; use an https:// URL (token) or an ssh URL with a key on the connection."
        )

    # ``path`` is joined onto the clone dir; an absolute or upward-traversing
    # value would point outside the checkout. Require a relative sub-path so a
    # misconfigured value fails fast instead of silently reading elsewhere.
    if source.path:
        normalized = os.path.normpath(source.path)
        if os.path.isabs(source.path) or normalized == ".." or normalized.startswith(".." + os.sep):
            raise ValueError(
                f"GitSkills path must be a relative sub-path inside the repository; got {source.path!r}."
            )

    clone_kwargs: dict[str, Any] = {"depth": 1}
    if source.branch:
        clone_kwargs["branch"] = source.branch
    # Never drop into an interactive credential prompt on the worker.
    base_env = {"GIT_TERMINAL_PROMPT": "0"}

    temp_dir = tempfile.mkdtemp(prefix="agent_skills_")
    hook = None
    try:
        if source.conn_id:
            from airflow.providers.git.hooks.git import GitHook

            hook = GitHook(git_conn_id=source.conn_id, repo_url=source.repo_url)
            with hook.configure_hook_env():
                clone_url = hook.repo_url or source.repo_url
                repo = Repo.clone_from(clone_url, temp_dir, env={**base_env, **hook.env}, **clone_kwargs)
        else:
            repo = Repo.clone_from(source.repo_url, temp_dir, env=base_env, **clone_kwargs)
        # Strip any embedded credential from .git/config so a skill script in the
        # checkout cannot read it back out of the temporary clone.
        repo.remote("origin").set_url(source.repo_url)
        # An empty repository has no commit to record, and its clone still worked.
        commit = repo.head.commit.hexsha if repo.head.is_valid() else None
    except Exception as exc:
        shutil.rmtree(temp_dir, ignore_errors=True)
        # GitPython errors embed the failing command, which may contain the
        # token-bearing URL GitHook built -- scrub it before surfacing to logs.
        message = str(exc)
        if hook is not None and hook.repo_url and hook.repo_url != source.repo_url:
            message = message.replace(hook.repo_url, source.repo_url)
        raise RuntimeError(f"Failed to clone {source.repo_url}: {message}") from None
    except BaseException:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise

    skills_dir = os.path.join(temp_dir, source.path) if source.path else temp_dir
    return skills_dir, temp_dir, commit


def _materialize_skills(sources: list[SkillSource]) -> tuple[list[_SkillsLocation], Callable[[], None]]:
    """
    Resolve *sources* to local directories; return (locations, cleanup).

    ``cleanup`` removes any directories cloned for ``GitSkills`` sources; local
    directory sources are returned untouched and are not removed.
    """
    locations: list[_SkillsLocation] = []
    temp_dirs: list[str] = []
    try:
        for source in sources:
            if isinstance(source, GitSkills):
                skills_dir, temp_dir, commit = _clone_git(source)
                locations.append(_SkillsLocation(skills_dir, git=source, commit=commit))
                temp_dirs.append(temp_dir)
            elif isinstance(source, (str, os.PathLike)):
                locations.append(_SkillsLocation(os.path.expanduser(os.fspath(source))))
            else:
                raise TypeError(
                    f"Unsupported skill source {type(source).__name__!r}; expected a path or GitSkills."
                )
    except BaseException:
        # Don't leak partially cloned directories if a later source fails.
        for temp_dir in temp_dirs:
            shutil.rmtree(temp_dir, ignore_errors=True)
        raise

    def cleanup() -> None:
        for temp_dir in temp_dirs:
            shutil.rmtree(temp_dir, ignore_errors=True)

    return locations, cleanup


@contextmanager
def resolve_skills(sources: list[SkillSource]) -> Iterator[list[str]]:
    """
    Resolve skill *sources* to local ``SKILL.md`` directories.

    Yields a list of directory paths suitable for any Agent Skills loader
    (pydantic-ai-skills, LangChain DeepAgents ``skills=``, Strands' own
    ``AgentSkills(skills=...)`` plugin). Cloned repositories are removed on exit, so use
    the returned directories inside the ``with`` block.
    """
    locations, cleanup = _materialize_skills(sources)
    try:
        yield [location.directory for location in locations]
    finally:
        cleanup()


def _import_harness_skills() -> tuple[type[Skills[Any]], type[LocalWorkspaceBackend]]:
    try:
        from pydantic_ai.workspaces import LocalWorkspaceBackend
        from pydantic_ai_harness.skills import Skills
    except ImportError as e:
        raise SkillsConfigurationError(
            "AgentSkills requires pydantic-ai-harness. Install the 'skills' extra: "
            "pip install 'apache-airflow-providers-common-ai[skills]'."
        ) from e
    return Skills, LocalWorkspaceBackend


def _list_absolute_directories(locations: list[_SkillsLocation]) -> list[str]:
    # Last first: the harness keeps the first of two same-named skills and pydantic-ai-skills 1.x kept the last.
    return [os.path.abspath(location.directory) for location in reversed(locations)]


def _find_nested_skill_files(directory: str) -> list[str]:
    # A SKILL.md two or three directories below the source, which the harness does not see; a skill's own
    # subtree and anything below depth 3 are left alone, as the old walker never found those as skills.
    found = []
    for root, dirs, files in os.walk(directory):
        depth = len(Path(root).relative_to(directory).parts)
        dirs[:] = [name for name in dirs if name != ".git"]
        if depth >= 1 and "SKILL.md" in files:
            if depth >= 2:
                found.append((Path(root) / "SKILL.md").relative_to(directory).as_posix())
            dirs[:] = []
        elif depth >= 3:
            dirs[:] = []
    return sorted(found)


def _discard_run(
    runs: dict[str, dict[str, Path]],
    loaded: dict[str, set[str]],
    run_id: str,
    skill_dirs: dict[str, Path],
    loaded_names: set[str],
    cleanup: Callable[[], None],
) -> None:
    if runs.get(run_id) is skill_dirs:
        del runs[run_id]
    if loaded.get(run_id) is loaded_names:
        del loaded[run_id]
    cleanup()


def _reject_bare_string(parameter: str, value: object) -> None:
    if isinstance(value, str):
        raise TypeError(
            f"AgentSkills {parameter} must be a collection, not a string: "
            f"pass {parameter}=[{value!r}], not {parameter}={value!r}."
        )


def _attribute_agent_skills_call(call: ToolCallPart) -> tuple[str, str] | None:
    # Exact names, not suffixes: AgentSkills cannot be ``prefixed()``, and a suffix match would count
    # the tools of a prefixed AgentSkillsToolset on the same agent.
    args = call.args_as_dict()
    if call.tool_name == "load_capability" and isinstance(skill_name := args.get("id"), str):
        # Counted under ``load_skill`` because the AI Model tab shows a skill as loaded by ``calls.load_skill``.
        return skill_name, "load_skill"
    # Harness 0.75+ offers a skill below ``operator`` authority through ``load_skill`` instead of ``load_capability``.
    if (skill_name := get_loaded_skill_name(call)) is not None:
        return skill_name, "load_skill"
    if call.tool_name in {"read_skill_resource", "run_skill_script"} and isinstance(
        skill_name := args.get("skill_name"), str
    ):
        return skill_name, call.tool_name
    return None


class AgentSkills(AbstractCapability[AgentDepsT]):
    """
    Offer `Agent Skills <https://agentskills.io>`__ from local directories and Git repositories to an agent.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Builds on pydantic-ai-harness's ``Skills`` capability. The model sees each skill's name and
    description and loads its instructions with ``load_capability``, or with ``load_skill`` when its
    ``SKILL.md`` resolves outside both the skill's directory and the worker's current directory
    (harness 0.75+). Airflow adds what the harness does not: sourcing from :class:`GitSkills` with
    credentials from an Airflow connection, and two tools, ``read_skill_resource`` and
    ``run_skill_script``. Both refuse a skill until it is loaded.

    Sources are resolved when a run starts, not when the Dag is parsed, and cloned repositories
    are removed when the run ends. ``${SKILL_DIR}/`` and ``${CLAUDE_SKILL_DIR}/`` at the start of a
    path given to either tool name the skill's own directory.

    One instance can serve several runs at once if their run ids differ. Two runs with the same run id
    overwrite each other's skill directories.

    Inside an Airflow task, each agent run ends by publishing the skills it offered, and the skill tools
    the agent called for each, to the skills XCom; see :ref:`agent-skills-observability`.

    :param sources: Skill library directories and :class:`GitSkills` descriptors. A leading ``~``
        in a directory is expanded. Each directory holds one sub-directory per skill. When two sources
        hold a skill of the same name, the one from the later source is used and a warning is emitted,
        unless their ``SKILL.md`` files are byte-identical: the harness then treats them as one skill
        and says nothing.
    :param include: Names of the skills to offer; all others are left out. Cannot be combined with
        ``exclude``.
    :param exclude: Names of the skills to leave out. Cannot be combined with ``include``.
    :param exclude_resources: Glob patterns for files the two tools refuse, matched against a
        path relative to the skill or any one component of it, ignoring case. ``__pycache__``, ``*.pyc``, ``*.pyo``,
        ``.DS_Store`` and ``.git`` are always excluded.
    :param resources: Register ``read_skill_resource``. Defaults to ``True``.
    :param scripts: ``"worker"`` registers ``run_skill_script``, which runs a script as a subprocess
        of the worker, with the worker's permissions and a 30 second timeout. A script that prints more
        than 50,000 bytes has its output cut off there, and is killed if it is still running. The call
        returns when the script exits; processes it left running in the background get 2 more seconds of
        output, then are killed with the script's process group. ``None`` registers no script tool. Defaults to ``"worker"``.
        The timeout and the kills happen in the task process, so they hold only while it is alive.
        A script runs in its own session, so a signal sent to the task's process group does not
        reach it. On Airflow 3.0.4 or later,
        :class:`~airflow.providers.common.ai.operators.agent.AgentOperator` cancels the agent run
        when it is killed, which kills the running script's process group, provided the run
        unwinds before the grace period after SIGTERM ends. An ``Agent`` you run yourself in a
        ``@task`` function is not cancelled, and a task process that is killed with SIGKILL leaves
        a running script, and what it started, running with no parent and no time limit.
    :param inherit_env: Names of worker environment variables a script receives besides ``PATH``, ``HOME``,
        ``LANG``, ``LC_ALL`` and ``LC_CTYPE``, which it always gets. The values are read on the worker
        when the script runs and are not stored in the Dag; a name the worker has not set is skipped, and
        its name is logged as a warning when the run starts. The ones a script most often needs are ``TZ``,
        ``TMPDIR``, ``HTTP_PROXY``, ``HTTPS_PROXY``, ``NO_PROXY``, ``SSL_CERT_FILE``, ``REQUESTS_CA_BUNDLE``,
        ``PYTHONPATH`` and ``VIRTUAL_ENV``. What a script prints goes to the model and, when the agent is
        durable, to the journal, so a variable named here leaves the worker if the script prints it.
    :param max_retries: Correction attempts the model gets per tool call. Defaults to the agent's.
    """

    id = TOOLSET_ID

    def __init__(
        self,
        sources: list[SkillSource],
        *,
        include: Collection[str] | None = None,
        exclude: Collection[str] | None = None,
        exclude_resources: list[str] | None = None,
        resources: bool = True,
        scripts: Literal["worker"] | None = "worker",
        inherit_env: Collection[str] = (),
        max_retries: int | None = None,
    ) -> None:
        _reject_bare_string("sources", sources)
        _reject_bare_string("include", include)
        _reject_bare_string("exclude", exclude)
        _reject_bare_string("exclude_resources", exclude_resources)
        _reject_bare_string("inherit_env", inherit_env)
        if not sources:
            raise ValueError("AgentSkills needs at least one source.")
        if include is not None and exclude is not None:
            raise ValueError("include and exclude cannot be used together.")
        if scripts is not None and scripts != "worker":
            raise ValueError(
                f"AgentSkills scripts must be 'worker' or None, got {scripts!r}. Running scripts in a "
                "sandbox needs a way to copy skills into it, which is not available yet."
            )
        env_names = list(inherit_env)
        if not all(isinstance(name, str) and name for name in env_names):
            raise TypeError("inherit_env must be a collection of non-empty variable names.")
        self._sources = list(sources)
        self._include = include
        self._exclude = exclude
        self._runs: dict[str, dict[str, Path]] = {}
        self._loaded: dict[str, set[str]] = {}
        self._toolset = build_skill_files_toolset(
            runs=self._runs,
            loaded=self._loaded,
            resources=resources,
            scripts=scripts is not None,
            exclude_resources=exclude_resources or [],
            inherit_env=env_names,
            max_retries=max_retries,
        )
        self._script_env_names = env_names if scripts is not None else []
        self._finalizer: weakref.finalize | None = None
        # Set on the copy that serves a run: the skills it has loaded since its last model request.
        self._loaded_names: set[str] | None = None
        # Set on the copy that serves a run, which is what ``wrap_run`` publishes from.
        self._published_skills: _PublishedSkills | None = None
        self._run_messages: _RunMessages | None = None

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    @classmethod
    def combine(
        cls, capabilities: Sequence[AbstractCapability[AgentDepsT]]
    ) -> AbstractCapability[AgentDepsT]:
        raise SkillsConfigurationError(
            "An agent can have only one AgentSkills, because its file tools share one toolset id. "
            "Put every source in a single AgentSkills."
        )

    def get_toolset(self) -> AbstractToolset[Any] | None:
        return self._toolset

    async def for_run(self, ctx: RunContext[AgentDepsT]) -> AbstractCapability[AgentDepsT]:
        if self._finalizer is not None:
            return self
        skills_class, workspace_class = _import_harness_skills()
        # pydantic-ai advises against acquiring temporary files in for_run, because nothing releases them if the
        # run fails before it starts. Here the harness reads the directories as soon as the run starts, so the clone
        # has to exist by now. The copy returned below removes it when the run ends; for a run that never starts,
        # the finalizer (garbage collection, or at interpreter exit) is the backstop. The run's state is kept in
        # ``self._runs`` in process memory, which a Temporal activity running in another process would not
        # find.
        try:
            locations, cleanup = _materialize_skills(self._sources)
        except (ValueError, TypeError) as error:
            raise SkillsConfigurationError(f"AgentSkills could not load its skills: {error}") from error
        run_id = ctx.run_id or ""
        try:
            directories = _list_absolute_directories(locations)
            workspace = workspace_class(Path.cwd())
            if self._include is not None:
                skills = skills_class(
                    directories,
                    include=self._include,
                    duplicate_names="keep_first",
                    missing_directories="error",
                    workspace=workspace,
                )
            else:
                skills = skills_class(
                    directories,
                    exclude=self._exclude,
                    duplicate_names="keep_first",
                    missing_directories="error",
                    workspace=workspace,
                )
            catalog = await skills.load()
            skill_dirs = {
                skill.name: Path(skill.directory) for skill in catalog.skills if skill.model_invocable
            }
            offered_skills = tuple(
                OfferedSkill(skill.name, skill.description, skill.directory)
                for skill in catalog.skills
                if skill.model_invocable
            )
            offered = await skills.for_run(ctx)
            nested = [path for directory in directories for path in _find_nested_skill_files(directory)]
            if nested:
                shown = ", ".join(nested[:5]) + (f" and {len(nested) - 5} more" if len(nested) > 5 else "")
                log.warning(
                    "AgentSkills does not load skills nested more than one level below a source; "
                    "move each one to a directory directly in the source: %s",
                    shown,
                )
        except (ValueError, TypeError) as error:
            cleanup()
            raise SkillsConfigurationError(f"AgentSkills could not load its skills: {error}") from error
        except BaseException:
            cleanup()
            raise
        missing = [name for name in self._script_env_names if name not in os.environ]
        if missing:
            log.warning("inherit_env names variables the worker has not set: %s", ", ".join(missing))
        run = copy.copy(self)
        run._published_skills = _PublishedSkills(ctx.run_id, tuple(locations), offered_skills)
        run._run_messages = _RunMessages()
        self._runs[run_id] = skill_dirs
        loaded_names: set[str] = set()
        self._loaded[run_id] = loaded_names
        run._loaded_names = loaded_names
        run._finalizer = weakref.finalize(
            run, _discard_run, self._runs, self._loaded, run_id, skill_dirs, loaded_names, cleanup
        )
        return CombinedCapability([run, offered])

    async def before_model_request(
        self, ctx: RunContext[AgentDepsT], request_context: ModelRequestContext
    ) -> ModelRequestContext:
        """
        Keep the run's message list for the skills XCom and forget the loads that are now in it.

        The ctx of ``wrap_run`` holds only an empty snapshot, so the live list is taken from every model
        request. A history processor can replace the list, which is why each request overwrites it. The
        request itself is left unchanged.
        """
        if self._run_messages is not None:
            self._run_messages.messages = ctx.messages
        if self._loaded_names is not None:
            # By the next request the snippet's return is in the messages, which the file tools read.
            self._loaded_names.clear()
        return request_context

    async def after_tool_execute(
        self,
        ctx: RunContext[AgentDepsT],
        *,
        call: ToolCallPart,
        tool_def: ToolDefinition,
        args: ValidatedToolArgs,
        result: Any,
    ) -> Any:
        """Record a successful ``load_skill`` so the file tools accept the skill before the load is in the messages."""
        if self._loaded_names is not None:
            # A load made inside a CodeMode snippet reaches the messages only when the snippet returns.
            if (skill_name := get_loaded_skill_name(call)) is not None:
                self._loaded_names.add(skill_name)
        return result

    async def wrap_run(self, ctx: RunContext[AgentDepsT], *, handler: WrapRunHandler) -> AgentRunResult[Any]:
        if self._finalizer is None:
            return await handler()
        try:
            try:
                result = await handler()
            except Exception:
                self._publish_skills_xcom()
                raise
            self._publish_skills_xcom()
            return result
        finally:
            self._finalizer()

    def _publish_skills_xcom(self) -> None:
        published = self._published_skills
        if published is None or self._run_messages is None:
            return
        publish_skills_xcom(
            run_id=published.run_id,
            messages=self._run_messages.messages,
            attribute=_attribute_agent_skills_call,
            list_offered=lambda: published.skills,
            locations=published.locations,
        )
