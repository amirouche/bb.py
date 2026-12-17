"""bb hooks: the agent is asked for a worklog at observable moments, and a hook never fails it."""
import json
import subprocess
import sys

from tests.test_import_by_name import BB, Pool


def feed(pool, event, raw=None):
    """bb hooks worklog with one event on stdin."""
    return subprocess.run([sys.executable, str(BB), 'hooks', 'worklog'], capture_output=True, text=True,
                          env=pool.env, input=raw if raw is not None else json.dumps(event))


def bash(name, command='uv run pytest', session='s1'):
    return {'hook_event_name': name, 'session_id': session, 'tool_name': 'Bash', 'tool_input': {'command': command}}


def asked(result):
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)['hookSpecificOutput'] if result.stdout else None


def test_tests_going_green_after_red_ask_for_a_worklog_once(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'fra').returncode == 0
    assert asked(feed(pool, bash('PostToolUse'))) is None  # green, never red: nothing to say
    assert asked(feed(pool, bash('PostToolUseFailure'))) is None
    said = asked(feed(pool, bash('PostToolUse')))
    assert said['hookEventName'] == 'PostToolUse'
    assert 'bb worklog new' in said['additionalContext'] and 'in fra' in said['additionalContext']
    assert asked(feed(pool, bash('PostToolUse'))) is None  # once


def test_a_command_that_is_not_a_test_run_is_ignored_and_sessions_are_apart(tmp_path):
    pool = Pool(tmp_path)
    feed(pool, bash('PostToolUseFailure', 'ls'))
    assert asked(feed(pool, bash('PostToolUse', 'ls'))) is None
    feed(pool, bash('PostToolUseFailure', session='a'))
    assert asked(feed(pool, bash('PostToolUse', session='b'))) is None
    assert asked(feed(pool, bash('PostToolUse', session='a'))) is not None


def test_a_completed_task_asks_and_a_pending_one_does_not(tmp_path):
    pool = Pool(tmp_path)
    task = {'hook_event_name': 'PostToolUse', 'session_id': 's', 'tool_name': 'TaskUpdate'}
    assert asked(feed(pool, {**task, 'tool_input': {'status': 'in_progress'}})) is None
    assert 'task' in asked(feed(pool, {**task, 'tool_input': {'status': 'completed'}}))['additionalContext']


def test_compaction_is_said_at_the_next_moment_the_agent_can_hear(tmp_path):
    pool = Pool(tmp_path)
    assert asked(feed(pool, {'hook_event_name': 'PreCompact', 'session_id': 's'})) is None
    said = asked(feed(pool, {'hook_event_name': 'SessionStart', 'session_id': 's', 'source': 'compact'}))
    assert said['hookEventName'] == 'SessionStart' and 'compacted' in said['additionalContext']
    assert asked(feed(pool, {'hook_event_name': 'UserPromptSubmit', 'session_id': 's'})) is None


def test_a_hook_never_fails_the_agent(tmp_path):
    pool = Pool(tmp_path)
    for raw in ['', 'not json', '[1, 2]', '{"hook_event_name": 3, "session_id": {}}']:
        result = feed(pool, None, raw=raw)
        assert result.returncode == 0 and result.stdout == ''


def test_install_keeps_what_is_there_is_idempotent_and_remove_takes_only_ours(tmp_path, monkeypatch):
    pool = Pool(tmp_path)
    work = tmp_path / 'work'
    (work / '.claude').mkdir(parents=True)
    other = {'matcher': 'Write', 'hooks': [{'type': 'command', 'command': 'echo hi'}]}
    (work / '.claude' / 'settings.json').write_text(json.dumps({'model': 'x', 'hooks': {'PostToolUse': [other]}}))

    def run(*args):
        return subprocess.run([sys.executable, str(BB), 'hooks', *args], capture_output=True, text=True,
                              env=pool.env, cwd=work)

    first = run('install')
    assert first.returncode == 0 and 'added PostToolUse' in first.stdout
    settings = json.loads((work / '.claude' / 'settings.json').read_text())
    assert settings['model'] == 'x' and settings['hooks']['PostToolUse'][0] == other
    assert set(settings['hooks']) == {'PostToolUse', 'PostToolUseFailure', 'PreCompact', 'SessionStart',
                                      'UserPromptSubmit'}
    assert 'already installed' in run('install', 'claude').stdout
    assert run('install', 'codex').returncode == 1

    assert run('remove').returncode == 0
    assert json.loads((work / '.claude' / 'settings.json').read_text()) == {'model': 'x',
                                                                           'hooks': {'PostToolUse': [other]}}
