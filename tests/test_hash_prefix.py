"""0x hashes and prefixes outside bb show."""
import ast
import json
import re
import shutil
import subprocess
import sys

import pytest

import bb

from tests.test_anchor import STAND_IN
from tests.test_import_by_name import BB, Pool, hash_of
from tests.test_internals import needs_ssh_keygen

ECHO_CODE = 'def echo(a):\n    """Echo."""\n    return a\n'


def saved(result):
    """(function hash, mapping hash) a bb add printed."""
    return hash_of(result), result.stdout.split('Mapping hash:')[1].split()[0]


def test_worklog_attaches_a_translation_given_by_prefixes(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    references = [f'{bb.hash_short(full_hash, 12)}@eng@{mapping}', f'{full_hash}@eng@{bb.hash_short(mapping, 12)}',
                  f'{bb.hash_short(full_hash, 12)}@eng@{bb.hash_short(mapping, 12)}']

    for reference in references:
        res = pool.bb('worklog', 'new', reference, '--message=note')
        assert res.returncode == 0, res.stderr

    # What is stored is the full translation, never the short form
    stored = [json.loads(p.read_text(encoding='utf-8'))
              for p in (tmp_path / 'bb' / 'sha256').glob('*/*/worklog.json')]
    assert [w['references'] for w in stored] == [[f'{full_hash}@eng@{mapping}']] * 3


def test_worklog_refuses_an_unknown_mapping(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    res = pool.bb('worklog', 'new', f'{full_hash}@eng@{bb.hash_format_id("0" * 64)}', '--message=note')
    assert res.returncode != 0
    assert 'Error: Translation not found' in res.stderr


def test_a_full_hash_may_be_uppercase(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    upper = full_hash.upper()
    app = hash_of(pool.add('app', 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    for args in (('show', f'0X{upper.split("X", 2)[2]}@eng'), ('show', f'{upper}@eng@{mapping}'),
                 ('worklog', 'new', f'{upper}@eng@{mapping}', '--message=note'), ('history', f'{upper}'),
                 ('refactor', f'{app.upper()}', f'{upper}', f'{other.upper()}', f'{app.upper()}', '--message=swap')):
        res = pool.bb(*args)
        assert res.returncode == 0, (args, res.stderr)


def test_pick_takes_a_0x_prefix(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))
    app = 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n    """App."""\n    return echo(a)\n'
    source = tmp_path / 'app.py'
    source.write_text(app)

    for pick in (f'{bb.hash_short(full_hash, 12)}', bb.hash_short(full_hash, 12).upper()):
        res = pool.bb('add', f'{source}@eng', f'--pick=echo={pick}')
        assert res.returncode == 0, (pick, res.stderr)

    res = pool.bb('add', f'{source}@eng', '--pick=echo=0x')
    assert res.returncode != 0
    assert 'expected NAME=0xHASH' in res.stderr


def test_a_copied_directory_does_not_make_a_prefix_ambiguous(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))
    func_dir = tmp_path / 'bb' / bb.hash_path(full_hash)
    shutil.copytree(func_dir, func_dir.with_name(func_dir.name + ' (copy)'))

    res = pool.bb('show', f'{bb.hash_short(full_hash, 12)}@eng')
    assert res.returncode == 0, res.stderr
    assert 'def echo(a):' in res.stdout


def test_a_prefix_needs_6_characters_and_may_be_uppercase(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    res = pool.bb('show', f'{bb.hash_short(full_hash, 5)}')
    assert res.returncode != 0
    assert 'too short' in res.stderr
    for prefix in (f'{bb.hash_short(full_hash, 6)}', bb.hash_short(full_hash, 12).upper()):
        res = pool.bb('show', f'{prefix}@eng')
        assert res.returncode == 0, (prefix, res.stderr)
    res = pool.bb('show', f'{full_hash}0')
    assert res.returncode != 0
    assert 'too long' in res.stderr


def test_refactor_by_prefixes(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    app = hash_of(pool.add('app', 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    res = pool.bb('refactor', f'{bb.hash_short(app, 12)}', f'{bb.hash_short(echo, 12)}', f'{bb.hash_short(other, 12)}', f'{bb.hash_short(app, 12)}', '--message=swap')
    assert res.returncode == 0, res.stderr
    assert pool.run(hash_of(res), 1) == '[1]'


def test_review_by_prefix_approves_the_function(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    subprocess.run([sys.executable, str(BB), 'review', 'do', f'{bb.hash_short(full_hash, 12)}'], input='y\ny\ny\ny\n', text=True,
                   capture_output=True, env=pool.env, check=True)

    assert 'You: approved' in pool.bb('review', 'list', f'{full_hash}').stdout


def test_rm_by_prefix_removes_that_function_only(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    res = pool.bb('remove', f'{bb.hash_short(echo, 12)}', '--message=x')
    assert res.returncode == 0, res.stderr
    assert pool.bb('search', 'resolve', 'echo@eng').returncode != 0
    assert pool.bb('search', 'resolve', 'other@eng', '--hash').stdout.strip() == f'{other}'


def test_a_copied_mapping_file_does_not_make_a_prefix_ambiguous(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    lang_dir = tmp_path / 'bb' / bb.hash_path(full_hash) / 'eng'
    mapping_path = lang_dir / bb.hash_relative_path(mapping) / 'mapping.json'
    copied = lang_dir / 'not-a-hash' / 'not-a-hash' / 'mapping.json'
    copied.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(mapping_path, copied)

    res = pool.bb('show', f'{full_hash}@eng@{bb.hash_short(mapping, 12)}')
    assert res.returncode == 0, res.stderr
    assert 'def echo(a):' in res.stdout


def test_a_hash_without_0x_is_refused_and_nothing_is_written(tmp_path):
    pool = Pool(tmp_path)
    result = pool.add('double', 'def double(x):\n    return x * 2\n')
    full, mapping_hash = saved(result)
    # Bare, as `sha256x<hex>` or as the hex alone; both are refused with the whole id to write
    for bare in (full[2:], full.split('x', 2)[2]):
        for args in (['show', bare], ['show', f'{bare}@eng'], ['history', bare],
                     ['edit', f'{bare}@eng', str(tmp_path / 'draft.md')],
                     ['worklog', 'new', f'{bare}@eng', '--message=no'],
                     ['worklog', 'new', f'{bare}@eng@{mapping_hash}', '--message=no'],
                     ['refactor', bare, full, full], ['search', 'query', '--uses=' + bare], ['remove', bare],
                     ['scratchpad', f'{bare}@eng']):
            refused = pool.bb(*args)
            assert refused.returncode == 1 and f'with 0x: {full}' in refused.stderr, (args, refused.stderr)
    refused = pool.bb('show', f'{full}@eng@{mapping_hash[2:]}')
    assert refused.returncode == 1 and f'with 0x: {mapping_hash}' in refused.stderr, refused.stderr
    # The start of a bare hash is no hash at all
    refused = pool.bb('show', f'{full}@eng@{mapping_hash[2:30]}')
    assert refused.returncode == 1 and 'Invalid mapping hash' in refused.stderr, refused.stderr
    refused = pool.bb('add', f"{tmp_path / 'double_eng.py'}@eng", f'--pick=double={full[2:23]}')
    assert refused.returncode == 1 and 'expected NAME=0xHASH' in refused.stderr
    assert not (tmp_path / 'draft.md').exists() and not (tmp_path / 'pad.md').exists()
    assert pool.bb('show', full + '@eng').returncode == 0
    assert 'double' in pool.bb('search', 'resolve', 'double@eng').stdout
    assert 'Worklog' not in pool.bb('worklog', 'list').stdout


def test_a_hash_is_typed_in_full_as_a_prefix_or_with_the_shorthand(tmp_path):
    pool = Pool(tmp_path)
    full, _ = saved(pool.add('echo', ECHO_CODE))
    digits = full.split('x', 2)[2]

    for typed in (full, bb.hash_short(full, 6), bb.hash_short(full, 20), f'0x{digits}', f'0x{digits[:6]}',
                  f'0x{digits[:20]}', f'0X{digits[:20].upper()}'):
        shown = pool.bb('show', f'{typed}@eng')
        assert shown.returncode == 0 and 'def echo(a):' in shown.stdout, (typed, shown.stderr)
    # Never an unknown algorithm, never too short, never more digits than a digest
    for typed in (f'0xmd5x{digits[:20]}', f'0xsha256x{digits[:5]}', f'0x{digits}0'):
        assert pool.bb('show', f'{typed}@eng').returncode == 1, typed


def test_markers_carry_0x_and_bare_ones_are_refused(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    draft, translation = tmp_path / 'draft.md', tmp_path / 'fra.md'
    assert pool.bb('edit', 'echo@eng', str(draft)).returncode == 0
    assert pool.bb('translate', 'echo@eng', 'fra', str(translation)).returncode == 0
    assert '<!-- bb:parent 0x' in draft.read_text()
    assert f'<!-- bb:translate {full_hash}@eng@{mapping} fra -->' in translation.read_text()

    draft.write_text(draft.read_text().replace('bb:parent 0x', 'bb:parent ').replace('return a', 'return [a]'))
    refused = pool.bb('edit', 'echo@eng', str(draft), '--message=bare')
    assert refused.returncode == 1 and 'bb:parent 0x' in refused.stderr, refused.stderr
    translation.write_text(translation.read_text().replace('0x', ''))
    refused = pool.bb('translate', 'echo@eng', 'fra', str(translation))
    assert refused.returncode == 1 and 'bb:translate' in refused.stderr, refused.stderr


def test_json_output_carries_0x(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    app = hash_of(pool.add('app', f'import bb\necho = bb.ref("{echo}")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))

    for args in (('search', 'resolve', 'app@eng'), ('caller', f'{echo}'), ('tree', f'{app}'), ('search', 'query', 'app'),
                 ('review', 'list', f'{app}')):
        res = pool.bb(*args, '--json')
        assert res.returncode == 0, (args, res.stderr)
        assert not re.search(r'(?<!0x)(?<!sha256x)(?<![0-9a-f])[0-9a-f]{64}', res.stdout), (args, res.stdout)


def test_search_refuses_a_bare_hash_and_finds_a_0x_one(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    pool.add('app', f'import bb\necho = bb.ref("{echo}")\n\n\ndef app(a):\n    """App."""\n    return echo(a)\n')

    for term in (f'{echo}', f'{bb.hash_short(echo, 12)}'):
        assert 'Name: app (eng)' in pool.bb('search', 'query', term).stdout, term
    refused = pool.bb('search', 'query', echo[2:])
    assert refused.returncode == 1 and f'with 0x: {echo}' in refused.stderr


def test_worklog_does_not_write_a_name_as_a_hash(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    refused = pool.bb('worklog', 'new', 'echo@eng@0x123456', '--message=no')
    assert refused.returncode == 1 and 'Translation not found: echo@eng@0x123456' in refused.stderr
    assert '0xecho' not in refused.stderr


@needs_ssh_keygen
def test_no_command_prints_a_bare_hash(tmp_path):
    """Whatever bb says or writes in a draft, a hash in it carries 0x (paths and UUIDs aside)."""
    pool = Pool(tmp_path)
    stand_in = tmp_path / 'ots.py'
    stand_in.write_text(STAND_IN)
    pool.env['BB_OTS'] = f'{sys.executable} {stand_in}'
    echo, mapping = saved(pool.add('echo', ECHO_CODE))
    app = hash_of(pool.add('app', 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))
    draft, translation = tmp_path / 'draft.md', tmp_path / 'fra.md'
    commands = [('edit', 'app@eng', str(draft)), ('translate', 'echo@eng', 'fra', str(translation)),
                ('worklog', 'new', 'app@eng', '--message=note'), ('worklog', 'list'), ('history',), ('show', 'app@eng'),
                ('show', 'app'), ('search', 'resolve', 'app@eng'), ('search', 'query', 'app'), ('search', 'query', 'app', '--json'),
                ('caller', f'{echo}'), ('caller', f'{echo}', '--json'), ('tree', 'app@eng'),
                ('tree', 'app@eng', '--json'), ('review', 'list', 'app@eng'), ('review', 'list', 'app@eng', '--json'),
                ('validate',), ('validate', f'{app}'), ('validate', '--checks'), ('anchor', 'stamp',),
                ('anchor', 'status'), ('anchor', 'snapshots'), ('compile', 'app@eng', '--output=' + str(tmp_path / 'm.py')),
                ('history',), ('remove', f'{echo}'), ('run', 'app@eng', '1'), ('remove', 'echo@fra')]
    # Refused: echo is still used, and there is no French echo
    refused = {('remove', f'{echo}'), ('remove', 'echo@fra')}

    # A signed review first, so that reviews has one to show
    key = tmp_path / 'key'
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    for field, value in (('email', 'a@example.org'), ('signing-key', str(key))):
        assert pool.bb('whoami', field, value).returncode == 0
    review = subprocess.run([sys.executable, str(BB), 'review', 'do', 'app@eng'], input='y\n' * 20, text=True,
                            capture_output=True, env=pool.env, check=True)
    printed = [('review', review.stdout + review.stderr)]
    for args in commands:
        res = pool.bb(*args)
        assert res.returncode == (1 if args in refused else 0), (args, res.stdout, res.stderr)
        printed.append((args, res.stdout + res.stderr))
    assert 'approved' in dict(printed)[('review', 'list', 'app@eng')]
    printed += [('draft', draft.read_text()), ('translation', translation.read_text())]

    for what, text in printed:
        text = re.sub(r'\S*/\S*', '', text)  # file paths hold bare hashes
        assert not re.search(r'(?<![0-9a-fx-])[0-9a-f]{12,}(?![0-9a-f-])', text), (what, text)
        assert not re.search(r'(?<!0x)sha256x[0-9a-f]{12,}', text), (what, text)


def test_log_names_a_step_a_message_and_a_snapshot(tmp_path):
    pool = Pool(tmp_path)
    stand_in = tmp_path / 'ots.py'
    stand_in.write_text(STAND_IN)
    pool.env['BB_OTS'] = f'{sys.executable} {stand_in}'
    pool.add('echo', ECHO_CODE)
    message = re.search(r'Message hash: (0x\w+)',
                        pool.bb('worklog', 'new', 'echo@eng', '--message=a note').stdout)[1]
    step = re.search(r'^Step: (0x\w+)', pool.bb('history').stdout, re.M)[1]
    assert pool.bb('anchor', 'stamp').returncode == 0
    snapshot_path = next((tmp_path / 'bb' / 'sha256').glob('*/*/snapshot.json'))
    snapshot = bb.storage_id_from_path(snapshot_path)

    for full, expected in ((step, f'Step: {step}'), (message, 'a note'), (snapshot, f'Snapshot: {snapshot}')):
        for written in (f'{full}', f'{bb.hash_short(full, 12)}'):
            shown = pool.bb('history', written)
            assert shown.returncode == 0 and expected in shown.stdout, (written, shown.stdout, shown.stderr)
        refused = pool.bb('history', full[2:])
        assert refused.returncode == 1 and f'with 0x: {full}' in refused.stderr

    unknown = pool.bb('history', bb.hash_format_id('0' * 64))
    assert unknown.returncode == 1 and 'No function, step, message, snapshot, mapping or review' in unknown.stderr


def test_a_stored_bare_bb_ref_is_refused_when_loaded():
    code = "def _bb_v_0():\n    return bb.ref('" + bb.hash_format_id('a' * 64)[2:] + "')()"
    with pytest.raises(ValueError, match='stored by an older bb'):
        bb.code_load_refs(ast.parse(code), {})


def test_log_refuses_a_prefix_that_names_several_things(monkeypatch, capsys):
    function, step = bb.hash_format_id('abcdef' + '0' * 58), bb.hash_format_id('abcdef' + '1' * 58)
    monkeypatch.setattr(bb, 'storage_list_functions', lambda: [function])
    monkeypatch.setattr(bb, 'lineage_index', lambda: {'steps': {step: {}}})
    monkeypatch.setattr(bb, 'worklog_list', lambda: [])
    monkeypatch.setattr(bb, 'snapshot_scan', lambda: ({}, []))

    with pytest.raises(SystemExit):
        bb.history_resolve_hash('0xsha256xabcdef')
    told = capsys.readouterr().err
    assert f'function {function}' in told and f'step {step}' in told


def test_log_names_a_mapping(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))

    for written in (f'{mapping}', f'{bb.hash_short(mapping, 12)}'):
        shown = pool.bb('history', written)
        assert shown.returncode == 0, shown.stderr
        for expected in (f'Mapping: {mapping}', f'Function: {full_hash}', 'Name: echo@eng', 'Echo.'):
            assert expected in shown.stdout

    # Both ways: the step names its mapping, the mapping its steps
    log = pool.bb('history', 'echo').stdout
    step = re.search(r'^Step: (0x\w+)', log, re.M)[1]
    assert f'Mapping: {mapping}' in log
    assert f'current  {step}  add echo@eng' in shown.stdout

    draft = tmp_path / 'draft.md'
    assert pool.bb('edit', 'echo@eng', str(draft)).returncode == 0
    draft.write_text(draft.read_text(encoding='utf-8').replace('Echo.', 'Echo again.'), encoding='utf-8')
    res = pool.bb('edit', 'echo@eng', str(draft), '--message=reword')
    assert res.returncode == 0, res.stderr
    assert f'earlier  {step}' in pool.bb('history', f'{mapping}').stdout

    path = tmp_path / 'bb' / bb.hash_path(full_hash) / 'eng' / bb.hash_relative_path(mapping) / 'mapping.json'
    path.write_text(path.read_text(encoding='utf-8').replace('Echo.', 'Other.'), encoding='utf-8')
    assert 'Signed: INVALID' in pool.bb('history', f'{mapping}').stdout


@needs_ssh_keygen
def test_log_names_a_review(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))
    key = tmp_path / 'key'
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    for field, value in (('email', 'a@example.org'), ('signing-key', str(key))):
        assert pool.bb('whoami', field, value).returncode == 0
    subprocess.run([sys.executable, str(BB), 'review', 'do', 'echo@eng'], input='y\ny\ny\ny\n', text=True,
                   capture_output=True, env=pool.env, check=True)
    review = re.search(r'id: (0xsha256x\w{64})', pool.bb('review', 'list', 'echo@eng').stdout)[1]

    for written in (f'{review}', f'{bb.hash_short(review, 12)}'):
        shown = pool.bb('history', written)
        assert shown.returncode == 0, shown.stderr
        for expected in (f'Review: {review}', f'Function: {full_hash}', 'current   trusted  approve'):
            assert expected in shown.stdout, shown.stdout

    # Altered, even into the wrong types, it is still shown, as invalid
    path = tmp_path / 'bb' / bb.hash_path(review) / 'review.json'
    record = json.loads(path.read_text(encoding='utf-8'))
    for altered in (dict(record, reviewer='nobody', public_key=1), dict(record, public_key='x'),
                    dict(record, public_key=''), [record]):
        path.write_text(json.dumps(altered), encoding='utf-8')
        shown = pool.bb('history', f'{review}')
        assert shown.returncode == 0, shown.stderr
        assert 'invalid' in shown.stdout.lower(), shown.stdout
