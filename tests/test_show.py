"""Tests for bb show command, including 0x hash prefix and full hash resolution."""
import bb
from tests.test_import_by_name import Pool, hash_of

ECHO_CODE = '''import sys

def echo(args):
    """Print args."""
    print(args)
'''


def test_show_with_0x_hash_prefix_lists_languages(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    # 40-character prefix as in Issue #96
    prefix = bb.hash_short(full_hash, 40)

    show_res = pool.bb('show', f'{prefix}')
    assert show_res.returncode == 0, show_res.stderr
    assert f'Available languages for {full_hash}:' in show_res.stdout
    assert 'eng - 1 mapping(s)' in show_res.stdout


def test_show_with_0x_hash_prefix_and_lang_displays_code(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    prefix = full_hash[:20]

    show_res = pool.bb('show', f'{prefix}@eng')
    assert show_res.returncode == 0, show_res.stderr
    assert 'def echo(args):' in show_res.stdout
    assert 'print(args)' in show_res.stdout


def test_show_with_full_0x_hash(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    # Full 64-char hash with 0x
    show_res = pool.bb('show', f'{full_hash}')
    assert show_res.returncode == 0, show_res.stderr
    assert f'Available languages for {full_hash}:' in show_res.stdout
    assert 'eng - 1 mapping(s)' in show_res.stdout

    # With @eng
    show_res_lang = pool.bb('show', f'{full_hash}@eng')
    assert show_res_lang.returncode == 0, show_res_lang.stderr
    assert 'def echo(args):' in show_res_lang.stdout


def test_show_by_name_or_full_hash(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    # By function name
    show_by_name = pool.bb('show', 'echo@eng')
    assert show_by_name.returncode == 0, show_by_name.stderr
    assert 'def echo(args):' in show_by_name.stdout

    # By full 64-char hash
    show_by_hash = pool.bb('show', f'{full_hash}@eng')
    assert show_by_hash.returncode == 0, show_by_hash.stderr
    assert 'def echo(args):' in show_by_hash.stdout


def test_show_unknown_0x_hash_prefix_error(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    show_res = pool.bb('show', '0xdeadbeef1234')
    assert show_res.returncode != 0
    assert 'Error: No function matches hash prefix: 0xdeadbeef1234' in show_res.stderr


def test_show_unknown_name_says_how_to_search(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    show_res = pool.bb('show', 'nosuchname')
    assert show_res.returncode == 1
    assert show_res.stderr == (
        'No function found with name: nosuchname. '
        'bb search name PREFIX lists the current names starting with PREFIX\n'
    )


def test_show_empty_0x_prefix_error(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    show_res = pool.bb('show', '0x')
    assert show_res.returncode != 0
    assert 'Error: Empty hash prefix: 0x' in show_res.stderr


def test_show_prefix_too_short_error(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    show_res = pool.bb('show', '0x123')
    assert show_res.returncode != 0
    assert 'Error: Hash prefix too short: 0x123 (minimum 6 hex characters)' in show_res.stderr


def test_show_invalid_hex_error(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    show_res = pool.bb('show', '0xxyz123')
    assert show_res.returncode != 0
    assert 'Error: Invalid hex characters in hash: 0xxyz123' in show_res.stderr


def test_show_ambiguous_prefix_cli(tmp_path):
    pool = Pool(tmp_path)
    pool.add('echo', ECHO_CODE)

    # Manually seed two functions sharing the prefix 'abcdef' in the pool
    h1 = bb.hash_format_id('abcdef' + '1' * 58)
    h2 = bb.hash_format_id('abcdef' + '2' * 58)
    func_dir1 = tmp_path / 'bb' / bb.hash_path(h1)
    func_dir2 = tmp_path / 'bb' / bb.hash_path(h2)
    func_dir1.mkdir(parents=True, exist_ok=True)
    func_dir2.mkdir(parents=True, exist_ok=True)
    (func_dir1 / 'function.py').write_text('{}', encoding='utf-8')
    (func_dir2 / 'function.py').write_text('{}', encoding='utf-8')

    show_res = pool.bb('show', '0xabcdef')
    assert show_res.returncode != 0
    assert 'Error: Several functions match hash prefix: 0xabcdef' in show_res.stderr
    assert f'{h1}' in show_res.stderr
    assert f'{h2}' in show_res.stderr


def test_log_with_0x_hash_prefix(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    prefix = bb.hash_short(full_hash, 12)
    log_res = pool.bb('history', f'{prefix}')
    assert log_res.returncode == 0, log_res.stderr
    assert f'Hash: {full_hash}' in log_res.stdout


def test_show_triple_at_with_mapping_prefix(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    assert res.returncode == 0, res.stderr
    full_hash = hash_of(res)

    mappings_dir = tmp_path / 'bb' / bb.hash_path(full_hash) / 'eng'
    mapping_files = list(mappings_dir.glob('*/*/mapping.json'))
    assert len(mapping_files) >= 1
    mapping_hash = bb.storage_id_from_path(mapping_files[0])

    # Test with 8-character prefix of mapping hash
    show_res = pool.bb('show', f'{bb.hash_short(full_hash, 12)}@eng@{bb.hash_short(mapping_hash, 8)}')
    assert show_res.returncode == 0, show_res.stderr
    assert 'def echo(args):' in show_res.stdout


def test_show_triple_at_refuses_a_bad_mapping_prefix(tmp_path):
    pool = Pool(tmp_path)
    res = pool.add('echo', ECHO_CODE)
    full_hash = hash_of(res)
    mapping = res.stdout.split('Mapping hash:')[1].split()[0]

    for bad in ('', '0x', mapping[:1], bb.hash_short(mapping, 5), 'zzzzzz', f'../eng/{mapping}'):
        show_res = pool.bb('show', f'{full_hash}@eng@{bad}')
        assert show_res.returncode != 0, bad
        assert 'Error: Invalid mapping hash' in show_res.stderr, bad
        assert show_res.stdout == '', bad

    for good in (f'{bb.hash_short(mapping, 6)}', mapping.upper()):
        show_res = pool.bb('show', f'{full_hash}@eng@{good}')
        assert show_res.returncode == 0, show_res.stderr
        assert 'def echo(args):' in show_res.stdout


def test_show_triple_at_ambiguous_and_unknown_mapping_prefix(tmp_path):
    pool = Pool(tmp_path)
    full_hash = hash_of(pool.add('echo', ECHO_CODE))
    lang_dir = tmp_path / 'bb' / bb.hash_path(full_hash) / 'eng'
    existing = next(lang_dir.glob('*/*/mapping.json')).read_text(encoding='utf-8')
    twins = [bb.hash_format_id('abcdef' + '1' * 58), bb.hash_format_id('abcdef' + '2' * 58)]
    for twin in twins:
        twin_path = lang_dir / bb.hash_relative_path(twin) / 'mapping.json'
        twin_path.parent.mkdir(parents=True, exist_ok=True)
        twin_path.write_text(existing, encoding='utf-8')

    show_res = pool.bb('show', f'{full_hash}@eng@0xabcdef')
    assert show_res.returncode != 0
    assert 'Error: Several mappings match prefix: 0xabcdef' in show_res.stderr
    assert all(twin in show_res.stderr for twin in twins)

    show_res = pool.bb('show', f'{full_hash}@eng@0xfedcba987654')
    assert show_res.returncode != 0
    assert 'Error: Mapping not found' in show_res.stderr


def test_tree_and_update_of_a_function_with_no_name_left_say_it_was_removed(tmp_path):
    """bb remove NAME@lang can leave a function with no name: no traceback, no advice that cannot help"""
    pool = Pool(tmp_path)
    assert pool.add('double', 'def double(x):\n    return x * 2\n').returncode == 0
    func_hash = pool.bb('search', 'resolve', 'double', '--hash').stdout.strip()
    assert pool.bb('remove', 'double@eng', '--message=x').returncode == 0

    tree = pool.bb('tree', func_hash)
    update = pool.bb('update', func_hash, '--message=x')

    assert (tree.returncode, tree.stdout, tree.stderr) == (0, 'double  [removed]\n', '')
    assert update.returncode == 1 and update.stdout == ''
    assert update.stderr.startswith('Error: double@eng was removed by ') and update.stderr.endswith(': x: nothing to update\n')
