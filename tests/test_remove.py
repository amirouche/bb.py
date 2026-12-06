"""bb remove: what it says and refuses, for a name in one language and for a whole function."""
import io
from contextlib import redirect_stderr

import pytest

import bb
from tests.test_import_by_name import Pool, hash_of

DOUBLE = 'def double(n):\n    """Twice n."""\n    return n * 2\n'
DOUBLE_FRA = 'def doubler(n):\n    """Deux fois n."""\n    return n * 2\n'


def pool_with_two_languages(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    french = tmp_path / 'doubler_fra.py'
    french.write_text(DOUBLE_FRA)
    assert pool.bb('add', f'{french}@fra').returncode == 0
    return pool, func


def mapping_languages(tmp_path, func):
    directory = tmp_path / 'bb' / 'pool' / 'mappings' / func[:2] / func[2:]
    return sorted(path.name for path in directory.iterdir()) if directory.is_dir() else []


def test_a_language_the_function_has_no_mapping_in_is_refused_and_nothing_is_removed(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    removed = pool.bb('remove', f'0x{func}@fra')

    assert (removed.returncode, removed.stdout) == (1, '')
    assert removed.stderr == f'Error: Language mapping not found: 0x{func}@fra\n'
    assert mapping_languages(tmp_path, func) == ['eng']


def test_removing_one_language_says_what_remains_and_keeps_the_others(tmp_path):
    pool, func = pool_with_two_languages(tmp_path)

    removed = pool.bb('remove', f'0x{func}@fra')

    assert (removed.returncode, removed.stderr) == (0, '')
    assert removed.stdout == f'Removed language mapping: 0x{func}@fra\nRemaining languages: eng\n'
    assert mapping_languages(tmp_path, func) == ['eng']

    last = pool.bb('remove', f'0x{func}@eng')

    assert (last.returncode, last.stderr) == (0, '')
    assert last.stdout == (f'Removed language mapping: 0x{func}@eng\n'
                           f'Note: 0x{func[:12]} has no name left; it stays in the pool (bb remove 0x{func} removes it)\n')
    assert mapping_languages(tmp_path, func) == []
    assert (tmp_path / 'bb' / 'pool' / 'functions' / func[:2] / func[2:] / 'object.json').exists()


def test_removing_a_function_says_which_language_mappings_went_with_it(tmp_path):
    pool, func = pool_with_two_languages(tmp_path)

    removed = pool.bb('remove', f'0x{func}')

    assert (removed.returncode, removed.stderr) == (0, '')
    assert removed.stdout == f'Removed function: 0x{func}\nDeleted 2 language mapping(s): eng, fra\n'
    assert mapping_languages(tmp_path, func) == []
    assert not (tmp_path / 'bb' / 'pool' / 'functions' / func[:2] / func[2:]).exists()


def test_a_function_that_is_not_in_the_pool_is_refused(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    assert pool.bb('remove', f'0x{func}').returncode == 0

    again = pool.bb('remove', f'0x{func}')

    assert (again.returncode, again.stdout, again.stderr) == (1, '', f'Error: Function not found: 0x{func}\n')


def test_a_command_that_needs_a_language_refuses_a_name_without_one(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    removed = pool.bb('remove', f'0x{func}@')

    assert (removed.returncode, removed.stdout) == (1, '')
    assert removed.stderr == f'Error: Missing language suffix: 0x{func}@ (use name@lang or 0x<hash>@lang)\n'
    assert mapping_languages(tmp_path, func) == ['eng']


@pytest.mark.parametrize('lang', [None, ''])
def test_helper_require_language_exits_with_status_1_and_names_the_identifier(lang):
    error = io.StringIO()
    with redirect_stderr(error), pytest.raises(SystemExit) as raised:
        bb.helper_require_language(lang, 'double')
    assert raised.value.code == 1
    assert error.getvalue() == 'Error: Missing language suffix: double (use name@lang or 0x<hash>@lang)\n'


def test_helper_require_language_returns_the_language_it_is_given():
    assert bb.helper_require_language('fra', 'double@fra') == 'fra'
