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
    (bb.hash_format_id('1' * 64), 'Function not found: ' + bb.hash_format_id('1' * 64)),
    ('0xabcdef', 'No function matches hash prefix: 0xabcdef'),
    ('0xsha256xabcdef', 'No function matches hash prefix: 0xsha256xabcdef'),
    ('0xsha256x12345', 'Hash prefix too short: 0xsha256x12345 (minimum 6 hex characters)'),
])
def test_each_refusal_says_what_is_wrong_with_the_prefix(mock_bb_dir, capsys, prefix, said):
    assert refused(capsys, prefix) == f'Error: {said}\n'


def test_six_hex_characters_are_enough_and_sixty_four_are_exact(mock_bb_dir, capsys):
    func = _pool_add(DOUBLE)
    capsys.readouterr()

    assert bb.helper_resolve_hash_prefix('0x' + func.split('x', 2)[2][:6]) == func
    assert bb.helper_resolve_hash_prefix(bb.hash_short(func, 6)) == func
    assert bb.helper_resolve_hash_prefix(bb.hash_short(func, 6).upper()) == func
    assert bb.helper_resolve_hash_prefix(func) == func
    assert bb.helper_resolve_hash_prefix(func.upper()) == func
    assert refused(capsys, bb.hash_short(func, 5)).startswith('Error: Hash prefix too short: ')


def test_several_functions_for_one_prefix_are_listed_in_order(mock_bb_dir, monkeypatch, capsys):
    first, second = bb.hash_format_id('abcdef' + '1' * 58), bb.hash_format_id('abcdef' + '2' * 58)
    monkeypatch.setattr(bb, 'storage_list_functions', lambda: [second, first, bb.hash_format_id('f' * 64)])
    for typed in ('0xabcdef', '0xsha256xabcdef'):
        assert refused(capsys, typed) == f'Error: Several functions match hash prefix: {typed}\n  {first}\n  {second}\n'


def test_a_copy_left_in_the_pool_is_not_a_candidate(mock_bb_dir, monkeypatch, capsys):
    good = bb.hash_format_id('abcdef' + '1' * 58)
    monkeypatch.setattr(bb, 'storage_list_functions', lambda: [good, good + '.orig', 'abcdef-copy'])

    assert bb.helper_resolve_hash_prefix('0xabcdef') == good
    assert bb.helper_resolve_hash_prefix('0xsha256xabcdef') == good


def test_the_commands_use_it_and_exit_with_the_same_message(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    bad = pool.bb('show', '0x12345')
    assert (bad.returncode, bad.stdout, bad.stderr) == (1, '', 'Error: Hash prefix too short: 0x12345 (minimum 6 hex characters)\n')
    assert pool.bb('show', f'{bb.hash_short(func, 8)}').returncode == 0
