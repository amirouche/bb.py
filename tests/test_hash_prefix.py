"""0x hashes and prefixes outside bb show."""
import json
import re
import shutil
import subprocess
import sys

from tests.test_import_by_name import BB, Pool, hash_of

ECHO_CODE = 'def echo(a):\n    """Echo."""\n    return a\n'


def saved(result):
    """(function hash, mapping hash) a bb add printed."""
    return hash_of(result), result.stdout.split('Mapping hash:')[1].split()[0].removeprefix('0x')


def test_worklog_attaches_a_translation_given_by_prefixes(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    references = [f'0x{full_hash[:12]}@eng@0x{mapping}', f'0x{full_hash}@eng@0x{mapping[:12]}',
                  f'0x{full_hash[:12]}@eng@0x{mapping[:12]}']

    for reference in references:
        res = pool.bb('worklog', 'new', reference, '-m', 'note')
        assert res.returncode == 0, res.stderr

    # What is stored is the full translation, never the short form
    stored = [json.loads(p.read_text(encoding='utf-8'))
              for p in (tmp_path / 'bb' / 'worklog').glob('*/worklog.json')]
    assert [w['references'] for w in stored] == [[f'{full_hash}@eng@{mapping}']] * 3


def test_worklog_refuses_an_unknown_mapping(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    res = pool.bb('worklog', 'new', f'0x{full_hash}@eng@0x{"0" * 64}', '-m', 'note')
    assert res.returncode != 0
    assert 'Error: Translation not found' in res.stderr


def test_a_full_hash_may_be_uppercase(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    upper = full_hash.upper()
    app = hash_of(pool.add('app', 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    for args in (('show', f'0X{upper}@eng'), ('show', f'0x{upper}@eng@0x{mapping}'),
                 ('worklog', 'new', f'0x{upper}@eng@0x{mapping}', '-m', 'note'), ('log', f'0x{upper}'),
                 ('refactor', f'0x{app.upper()}', f'0x{upper}', f'0x{other.upper()}', f'0x{app.upper()}', '-m', 'swap')):
        res = pool.bb(*args)
        assert res.returncode == 0, (args, res.stderr)


def test_pick_takes_a_0x_prefix(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))
    app = 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n    """App."""\n    return echo(a)\n'
    source = tmp_path / 'app.py'
    source.write_text(app)

    for pick in (f'0x{full_hash[:12]}', f'0X{full_hash[:12].upper()}'):
        res = pool.bb('add', f'{source}@eng', '--pick', f'echo={pick}')
        assert res.returncode == 0, (pick, res.stderr)

    res = pool.bb('add', f'{source}@eng', '--pick', 'echo=0x')
    assert res.returncode != 0
    assert 'expected NAME=HASH' in res.stderr


def test_a_copied_directory_does_not_make_a_prefix_ambiguous(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))
    func_dir = tmp_path / 'bb' / 'pool' / 'functions' / full_hash[:2] / full_hash[2:]
    shutil.copytree(func_dir, func_dir.with_name(func_dir.name + ' (copy)'))

    res = pool.bb('show', f'0x{full_hash[:12]}@eng')
    assert res.returncode == 0, res.stderr
    assert 'def echo(a):' in res.stdout


def test_a_prefix_needs_6_characters_and_may_be_uppercase(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    res = pool.bb('show', f'0x{full_hash[:5]}')
    assert res.returncode != 0
    assert 'too short' in res.stderr
    for prefix in (f'0x{full_hash[:6]}', f'0X{full_hash[:12].upper()}'):
        res = pool.bb('show', f'{prefix}@eng')
        assert res.returncode == 0, (prefix, res.stderr)
    res = pool.bb('show', f'0x{full_hash}0')
    assert res.returncode != 0
    assert 'too long' in res.stderr


def test_refactor_by_prefixes(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    app = hash_of(pool.add('app', 'import bb\necho = bb.resolve("echo")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    res = pool.bb('refactor', f'0x{app[:12]}', f'0x{echo[:12]}', f'0x{other[:12]}', f'0x{app[:12]}', '-m', 'swap')
    assert res.returncode == 0, res.stderr
    assert pool.run(hash_of(res), 1) == '[1]'


def test_review_by_prefix_approves_the_function(tmp_path):
    pool = Pool(tmp_path)
    full_hash, _ = saved(pool.add('echo', ECHO_CODE))

    subprocess.run([sys.executable, str(BB), 'review', f'0x{full_hash[:12]}'], input='y\ny\ny\n', text=True,
                   capture_output=True, env=pool.env, check=True)

    assert 'You: approved' in pool.bb('reviews', f'0x{full_hash}').stdout


def test_rm_by_prefix_removes_that_function_only(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    other = hash_of(pool.add('other', 'def other(a):\n    """Other."""\n    return [a]\n'))

    res = pool.bb('rm', f'0x{echo[:12]}')
    assert res.returncode == 0, res.stderr
    assert pool.bb('show', f'0x{echo}').returncode != 0
    assert pool.bb('show', f'0x{other}').returncode == 0


def test_a_copied_mapping_file_does_not_make_a_prefix_ambiguous(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    lang_dir = tmp_path / 'bb' / 'pool' / 'mappings' / full_hash[:2] / full_hash[2:] / 'eng'
    shutil.copy(lang_dir / f'{mapping}.json', lang_dir / f'{mapping} (copy).json')

    res = pool.bb('show', f'0x{full_hash}@eng@0x{mapping[:12]}')
    assert res.returncode == 0, res.stderr
    assert 'def echo(a):' in res.stdout


def test_a_hash_without_0x_is_refused_and_nothing_is_written(tmp_path):
    pool = Pool(tmp_path)
    result = pool.add('double', 'def double(x):\n    return x * 2\n')
    func_hash, mapping_hash = saved(result)
    full = f'0x{func_hash}'
    for args in (['show', func_hash], ['show', f'{func_hash}@eng'], ['log', func_hash],
                 ['edit', f'{func_hash}@eng', str(tmp_path / 'draft.md')],
                 ['worklog', 'new', f'{func_hash}@eng', '-m', 'no'],
                 ['worklog', 'new', f'{func_hash}@eng@0x{mapping_hash}', '-m', 'no'],
                 ['refactor', func_hash, full, full], ['search', '--uses', func_hash], ['rm', func_hash],
                 ['scratchpad', f'{func_hash}@eng', str(tmp_path / 'pad.md')]):
        refused = pool.bb(*args)
        assert refused.returncode == 1 and f'with 0x: {full}' in refused.stderr, (args, refused.stderr)
    for args in (['show', f'{full}@eng@{mapping_hash}'], ['show', f'{full}@eng@{mapping_hash[:8]}']):
        refused = pool.bb(*args)
        assert refused.returncode == 1 and 'with 0x' in refused.stderr, (args, refused.stderr)
    refused = pool.bb('add', f"{tmp_path / 'double_eng.py'}@eng", '--pick', f'double={func_hash[:12]}')
    assert refused.returncode == 1 and f'double=0x{func_hash[:12]}' in refused.stderr
    assert not (tmp_path / 'draft.md').exists() and not (tmp_path / 'pad.md').exists()
    assert pool.bb('show', full + '@eng').returncode == 0
    assert 'double' in pool.bb('latest', 'double@eng').stdout
    assert 'Worklog' not in pool.bb('worklog', 'list').stdout


def test_markers_carry_0x_and_bare_ones_are_refused(tmp_path):
    pool = Pool(tmp_path)
    full_hash, mapping = saved(pool.add('echo', ECHO_CODE))
    draft, translation = tmp_path / 'draft.md', tmp_path / 'fra.md'
    assert pool.bb('edit', 'echo@eng', str(draft)).returncode == 0
    assert pool.bb('translate', 'echo@eng', 'fra', str(translation)).returncode == 0
    assert '<!-- bb:parent 0x' in draft.read_text()
    assert f'<!-- bb:translate 0x{full_hash}@eng@0x{mapping} fra -->' in translation.read_text()

    draft.write_text(draft.read_text().replace('bb:parent 0x', 'bb:parent ').replace('return a', 'return [a]'))
    refused = pool.bb('edit', 'echo@eng', str(draft), '-m', 'bare')
    assert refused.returncode == 1 and 'bb:parent 0x' in refused.stderr, refused.stderr
    translation.write_text(translation.read_text().replace('0x', ''))
    refused = pool.bb('translate', 'echo@eng', 'fra', str(translation))
    assert refused.returncode == 1 and 'bb:translate' in refused.stderr, refused.stderr


def test_json_output_carries_0x(tmp_path):
    pool = Pool(tmp_path)
    echo, _ = saved(pool.add('echo', ECHO_CODE))
    app = hash_of(pool.add('app', f'import bb\necho = bb.ref("0x{echo}")\n\n\ndef app(a):\n'
                                  '    """App."""\n    return echo(a)\n'))

    for args in (('latest', 'app@eng'), ('caller', f'0x{echo}'), ('tree', f'0x{app}'), ('search', 'app'),
                 ('reviews', f'0x{app}')):
        res = pool.bb(*args, '--json')
        assert res.returncode == 0, (args, res.stderr)
        assert not re.search(r'(?<!0x)(?<![0-9a-f])[0-9a-f]{64}', res.stdout.replace("bb.ref('0x", '')), (args, res.stdout)
