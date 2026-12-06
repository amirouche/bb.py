"""helper_resolve_hash_prefix: each refusal, word for word, and what a prefix resolves to."""
import pytest

import bb
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _pool_add

DOUBLE = 'def double(n):\n    """Twice n."""\n    return n * 2\n'


def refused(capsys, prefix):
    with pytest.raises(SystemExit) as raised:
        bb.helper_resolve_hash_prefix(prefix)
    assert raised.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ''
    return captured.err


@pytest.mark.parametrize('prefix, said', [
    ('0x', 'Empty hash prefix: 0x'),
    ('', 'Empty hash prefix: '),
    ('0xzzzzzzzz', 'Invalid hex characters in hash: 0xzzzzzzzz'),
    ('0x12345', 'Hash prefix too short: 0x12345 (minimum 6 hex characters)'),
    ('0x' + '1' * 65, 'Hash too long: 0x' + '1' * 65),
    ('0x' + '1' * 64, 'Function not found: 0x' + '1' * 64),
    ('0xabcdef', 'No function matches hash prefix: 0xabcdef'),
])
def test_each_refusal_says_what_is_wrong_with_the_prefix(mock_bb_dir, capsys, prefix, said):
    assert refused(capsys, prefix) == f'Error: {said}\n'


def test_six_hex_characters_are_enough_and_sixty_four_are_exact(mock_bb_dir, capsys):
    func = _pool_add(DOUBLE)
    capsys.readouterr()

    assert bb.helper_resolve_hash_prefix(func[:6]) == func
    assert bb.helper_resolve_hash_prefix('0x' + func[:6]) == func
    assert bb.helper_resolve_hash_prefix('0X' + func[:6].upper()) == func
    assert bb.helper_resolve_hash_prefix('0x' + func) == func
    assert bb.helper_resolve_hash_prefix(func.upper()) == func
    assert refused(capsys, '0x' + func[:5]).startswith('Error: Hash prefix too short: ')


def test_several_functions_for_one_prefix_are_listed_in_order(mock_bb_dir, monkeypatch, capsys):


    monkeypatch.setattr(bb, 'storage_list_functions', lambda: ['abcdef' + '2' * 58, 'abcdef' + '1' * 58, 'f' * 64])
    assert refused(capsys, '0xabcdef') == ('Error: Several functions match hash prefix: 0xabcdef\n'
                                           f"  0x{'abcdef' + '1' * 58}\n  0x{'abcdef' + '2' * 58}\n")


def test_a_copy_left_in_the_pool_is_not_a_candidate(mock_bb_dir, monkeypatch, capsys):
    good = 'abcdef' + '1' * 58
    monkeypatch.setattr(bb, 'storage_list_functions', lambda: [good, 'abcdef' + '1' * 58 + '.orig', 'abcdef-copy'])

    assert bb.helper_resolve_hash_prefix('0xabcdef') == good


def test_the_commands_use_it_and_exit_with_the_same_message(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    bad = pool.bb('show', '0x12345')
    assert (bad.returncode, bad.stdout, bad.stderr) == (1, '', 'Error: Hash prefix too short: 0x12345 (minimum 6 hex characters)\n')
    assert pool.bb('show', f'0x{func[:8]}').returncode == 0
