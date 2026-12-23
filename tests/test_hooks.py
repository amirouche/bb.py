"""bb hooks: the agent is asked for a worklog at observable moments, and a hook never fails it."""
import json
import subprocess
import sys
import tomllib

from tests.test_import_by_name import BB, Pool


def feed(pool, event, raw=None):
    """bb hooks worklog with one event on stdin."""
    return subprocess.run([sys.executable, str(BB), 'hooks', 'worklog'], capture_output=True, text=True,
                          env=pool.env, input=raw if raw is not None else json.dumps(event))


def bash(name, command='uv run pytest', session='s1'):
    return {'hook_event_name': name, 'session_id': session, 'tool_name': 'Bash', 'tool_input': {'command': command}}


def vibe_post_tool(tool, command='uv run pytest', status='success', returncode=0, session='s1'):
    """A Mistral Vibe post_tool event: one tool call that ran, success or failure."""
    return {'hook_event_name': 'post_tool', 'session_id': session, 'tool_name': tool,
            'tool_input': {'command': command}, 'tool_status': status,
            'tool_output': {'returncode': returncode} if status == 'success' else None}


def asked(result):
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)['hookSpecificOutput'] if result.stdout else None


def asked_vibe(result):
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)['hook_specific_output']['additional_context'] if result.stdout else None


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


def test_mistral_tests_going_green_after_red_ask_for_a_worklog_once(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'fra').returncode == 0
    shell = 'file_system.bash'
    assert asked_vibe(feed(pool, vibe_post_tool(shell, returncode=0))) is None  # green, never red
    assert asked_vibe(feed(pool, vibe_post_tool(shell, status='failure'))) is None  # tool error: red
    assert asked_vibe(feed(pool, vibe_post_tool(shell, returncode=1))) is None  # non-zero exit: red
    said = asked_vibe(feed(pool, vibe_post_tool(shell, returncode=0)))
    assert 'bb worklog new' in said and 'in fra' in said
    assert asked_vibe(feed(pool, vibe_post_tool(shell, returncode=0))) is None  # once
    # a background process start is a shell too
    assert asked_vibe(feed(pool, vibe_post_tool('process.start', returncode=1))) is None
    assert asked_vibe(feed(pool, vibe_post_tool('process.start', returncode=0))) is not None


def test_mistral_a_finished_subagent_asks_and_anything_else_is_ignored(tmp_path):
    pool = Pool(tmp_path)
    assert 'task' in asked_vibe(feed(pool, vibe_post_tool('agents.spawn', command='')))
    assert asked_vibe(feed(pool, vibe_post_tool('file_system.read_file', command=''))) is None
    assert asked_vibe(feed(pool, vibe_post_tool('file_system.bash', command='ls'))) is None
    assert asked_vibe(feed(pool, {'hook_event_name': 'session_start', 'session_id': 's1', 'source': 'startup'})) is None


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
    assert run('install', 'unknown').returncode == 1

    assert run('remove').returncode == 0
    assert json.loads((work / '.claude' / 'settings.json').read_text()) == {'model': 'x',
                                                                           'hooks': {'PostToolUse': [other]}}


def test_pi_installs_an_extension_it_keeps_to_itself_and_removes_it(tmp_path):
    pool = Pool(tmp_path)
    work = tmp_path / 'work'
    (work / '.pi' / 'extensions').mkdir(parents=True)
    other = work / '.pi' / 'extensions' / 'other.ts'
    other.write_text('export default function (pi) {}\n')

    def run(*args):
        return subprocess.run([sys.executable, str(BB), 'hooks', *args], capture_output=True, text=True,
                              env=pool.env, cwd=work)

    installed = work / '.pi' / 'extensions' / 'bb-worklog.ts'
    first = run('install', 'pi')
    assert first.returncode == 0 and f'{installed}: installed' in first.stdout
    extension = installed.read_text()
    assert 'bb hooks worklog' in extension and 'session_compact' in extension
    assert 'tool_execution_end' in extension
    assert other.read_text() == 'export default function (pi) {}\n'  # another extension stays
    assert f'{installed}: already installed' in run('install', 'pi').stdout

    assert f'{installed}: removed' in run('remove', 'pi').stdout
    assert not installed.exists() and other.exists()
    assert f'{installed}: nothing to remove' in run('remove', 'pi').stdout
    assert run('install', 'unknown').returncode == 1


def test_pi_never_touches_a_file_it_did_not_write(tmp_path):
    pool = Pool(tmp_path)
    work = tmp_path / 'work'
    installed = work / '.pi' / 'extensions' / 'bb-worklog.ts'
    installed.parent.mkdir(parents=True)
    installed.write_text('// someone else was here first\n')

    def run(*args):
        return subprocess.run([sys.executable, str(BB), 'hooks', *args], capture_output=True, text=True,
                              env=pool.env, cwd=work)

    for command in ('install', 'remove'):
        result = run(command, 'pi')
        assert result.returncode == 1 and 'something else' in result.stderr
    assert installed.read_text() == '// someone else was here first\n'


def test_install_mistral_appends_to_hooks_toml_and_remove_takes_only_ours(tmp_path):
    pool = Pool(tmp_path)
    work = tmp_path / 'work'
    (work / '.vibe').mkdir(parents=True)
    other = ('# my hooks\n[[hooks]]\nname = "lint"\ntype = "post_agent"\ncommand = "eslint --quiet ."\n\n'
             '[[hooks]]\nname = "bb-mine"\ntype = "session_start"\ncommand = "bb worklog list"\n')
    (work / '.vibe' / 'hooks.toml').write_text(other)

    def run(*args, cwd=work):
        return subprocess.run([sys.executable, str(BB), 'hooks', *args], capture_output=True, text=True,
                              env=pool.env, cwd=cwd)

    first = run('install', 'mistral')
    assert first.returncode == 0 and 'added bb-worklog' in first.stdout
    text = (work / '.vibe' / 'hooks.toml').read_text()
    assert text.startswith(other)  # comments and hooks kept, ours appended
    hooks = tomllib.loads(text)['hooks']
    assert [h['name'] for h in hooks] == ['lint', 'bb-mine', 'bb-worklog']
    assert hooks[2]['type'] == 'post_tool' and hooks[2]['command'] == 'bb hooks worklog'
    assert hooks[2]['match'] == 're:bash|process_start|agents_spawn'
    assert 'already installed' in run('install', 'mistral').stdout
    assert run('install', 'unknown').returncode == 1

    removed = run('remove', 'mistral')
    assert removed.returncode == 0 and 'removed bb-worklog' in removed.stdout
    text = (work / '.vibe' / 'hooks.toml').read_text()
    assert [h['name'] for h in tomllib.loads(text)['hooks']] == ['lint', 'bb-mine']
    assert text.startswith('# my hooks\n')  # the comment survived
    assert 'nothing to remove' in run('remove', 'mistral').stdout

    fresh = tmp_path / 'fresh'
    fresh.mkdir()
    assert run('install', 'mistral', cwd=fresh).returncode == 0
    assert tomllib.loads((fresh / '.vibe' / 'hooks.toml').read_text())['hooks'][0]['name'] == 'bb-worklog'

    broken = tmp_path / 'broken'
    (broken / '.vibe').mkdir(parents=True)
    (broken / '.vibe' / 'hooks.toml').write_text('not toml [[\n')
    assert run('install', 'mistral', cwd=broken).returncode == 1
    assert (broken / '.vibe' / 'hooks.toml').read_text() == 'not toml [[\n'


def feed_codex(pool, event, raw=None):
    return subprocess.run([sys.executable, str(BB), 'hooks', 'codex'], capture_output=True, text=True,
                          env=pool.env, input=raw if raw is not None else json.dumps(event))


def test_codex_recognizes_final_exit_codes_and_keeps_failures_until_success(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'fra').returncode == 0
    for failed, passed in [({'exit_code': 1}, {'exit_code': 0}),
                           ({'metadata': {'exit_code': 1}}, {'metadata': {'exit_code': 0}}),
                           ('Process exited with code 1\nFinal output:\nfailed',
                            'Process exited with code 0\nFinal output:\npassed')]:
        event = bash('PostToolUse')
        assert asked(feed_codex(pool, {**event, 'tool_response': passed})) is None
        assert asked(feed_codex(pool, {**event, 'tool_response': failed})) is None
        for unknown in [None, {}, {'exit_code': None, 'session_id': 123}, {'exit_code': False},
                        'Process running with session ID 123', 'unknown output']:
            assert asked(feed_codex(pool, {**event, 'tool_response': unknown})) is None
        assert asked(feed_codex(pool, {**bash('PostToolUse', session='other'), 'tool_response': passed})) is None
        assert asked(feed_codex(pool, {**bash('PostToolUse', command='ls'), 'tool_response': passed})) is None
        said = asked(feed_codex(pool, {**event, 'tool_response': passed}))
        assert said['hookEventName'] == 'PostToolUse'
        assert 'tests pass again' in said['additionalContext'] and 'in fra' in said['additionalContext']
        assert asked(feed_codex(pool, {**event, 'tool_response': passed})) is None


def test_codex_compaction_and_invalid_events(tmp_path):
    pool = Pool(tmp_path)
    assert asked(feed_codex(pool, {'hook_event_name': 'PreCompact', 'session_id': 's'})) is None
    said = asked(feed_codex(pool, {'hook_event_name': 'SessionStart', 'session_id': 's', 'source': 'compact'}))
    assert said['hookEventName'] == 'SessionStart' and 'compacted' in said['additionalContext']
    assert asked(feed_codex(pool, {'hook_event_name': 'UserPromptSubmit', 'session_id': 's'})) is None
    for raw in ['', 'not json', '[]', '{}', '{"hook_event_name": []}']:
        result = feed_codex(pool, None, raw=raw)
        assert result.returncode == 0 and result.stdout == ''


def test_codex_install_remove_preserve_other_hooks_and_settings(tmp_path):
    pool = Pool(tmp_path)
    work = tmp_path / 'work'
    work.mkdir()
    path = work / '.codex' / 'hooks.json'

    def run(*args):
        return subprocess.run([sys.executable, str(BB), 'hooks', *args], capture_output=True, text=True,
                              env=pool.env, cwd=work)

    assert 'nothing to remove' in run('remove', 'codex').stdout
    assert run('install', 'codex').returncode == 0
    settings = json.loads(path.read_text())
    assert set(settings['hooks']) == {'PostToolUse', 'PreCompact', 'SessionStart', 'UserPromptSubmit'}
    assert settings['hooks']['PostToolUse'][0]['matcher'] == '^Bash$'
    for groups in settings['hooks'].values():
        assert groups[0]['hooks'] == [{'type': 'command', 'command': 'bb hooks codex'}]
    other = {'type': 'command', 'command': 'echo keep me'}
    settings['description'] = 'my hooks'
    settings['hooks']['PostToolUse'][0]['hooks'].append(other)
    path.write_text(json.dumps(settings))
    before = path.read_text()
    assert 'already installed' in run('install', 'codex').stdout
    assert path.read_text() == before
    assert run('remove', 'codex').returncode == 0
    assert json.loads(path.read_text()) == {'description': 'my hooks', 'hooks': {
        'PostToolUse': [{'matcher': '^Bash$', 'hooks': [other]}]}}
    assert 'nothing to remove' in run('remove', 'codex').stdout
    assert not (work / '.claude').exists()
    path.write_text('broken json')
    assert run('install', 'codex').returncode == 1
    assert path.read_text() == 'broken json'
