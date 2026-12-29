"""One damaged mapping file, as anyone sharing the pool could commit it, must not stop other commands."""
import json

import pytest

import bb

from tests.test_import_by_name import Pool


def only_mapping_path(tmp_path):
    """The single English mapping in the flat store's nested layout."""
    [path] = (tmp_path / 'bb' / 'sha256').glob('*/*/eng/*/*/mapping.json')
    return path


DAMAGE = {
    'names are a list': lambda data: dict(data, name_mapping=['x']),
    'a name is null': lambda data: dict(data, name_mapping={'_bb_v_0': None}),
    'no function name': lambda data: dict(data, name_mapping={}),
    'no names at all': lambda data: {k: v for k, v in data.items() if k != 'name_mapping'},
    'not an object': lambda data: ['x'],
    'not JSON': None,
}


@pytest.mark.parametrize('kind', DAMAGE)
def test_a_damaged_mapping_is_skipped_with_a_warning_and_reported_by_validate(tmp_path, kind):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    assert pool.add('double', 'def double(x):\n    return x * 2\n').returncode == 0
    path = only_mapping_path(tmp_path)
    mapping_hash = bb.storage_mapping_identity(path)[2]
    assert pool.add('triple', 'def triple(x):\n    return x * 3\n').returncode == 0
    damage = DAMAGE[kind]
    text = '{not json' if damage is None else json.dumps(damage(json.loads(path.read_text(encoding='utf-8'))))
    path.write_text(text, encoding='utf-8')

    for command in (('search', 'query'), ('audit',), ('history',), ('search', 'resolve', 'triple'),
                    ('glossary', 'synonyms')):
        result = pool.bb(*command)
        assert result.returncode == 0 and 'Traceback' not in result.stderr, (command, result.stderr)
    added = pool.add('half', 'def half(x):\n    return x / 2\n')
    assert added.returncode == 0, added.stderr

    searched = pool.bb('search', 'query')
    assert 'triple' in searched.stdout
    assert searched.stderr.count(f'Warning: skipping mapping {bb.hash_short(mapping_hash, 12)}') == 1, searched.stderr
    assert 'bb validate' in searched.stderr

    validated = pool.bb('validate')
    assert validated.returncode == 1 and 'Traceback' not in validated.stderr, validated.stderr
    assert str(path) in validated.stderr


def test_validate_reports_a_name_that_is_not_an_identifier(tmp_path):
    pool = Pool(tmp_path)
    assert pool.add('double', 'def double(x):\n    return x * 2\n').returncode == 0
    path = only_mapping_path(tmp_path)
    data = json.loads(path.read_text(encoding='utf-8'))
    data['name_mapping']['_bb_v_1'] = 'not a name'
    path.write_text(json.dumps(data), encoding='utf-8')

    validated = pool.bb('validate')

    assert validated.returncode == 1 and 'is not an identifier' in validated.stderr, validated.stderr


@pytest.mark.parametrize('kind', DAMAGE)
def test_a_damaged_mapping_is_yours_to_delete_and_its_name_can_still_be_removed(tmp_path, kind):
    pool = Pool(tmp_path)
    assert pool.add('double', 'def double(x):\n    return x * 2\n').returncode == 0
    path = only_mapping_path(tmp_path)
    func_hash = bb.storage_mapping_identity(path)[0]
    damage = DAMAGE[kind]
    text = '{not json' if damage is None else json.dumps(damage(json.loads(path.read_text(encoding='utf-8'))))
    path.write_text(text, encoding='utf-8')

    validated = pool.bb('validate')
    assert f'; damaged file: {path}\n' in validated.stderr  # bb validate names the file, with its path
    assert validated.stderr.endswith('bb deletes nothing: a damaged file is yours to delete '
                                     '(rm, or git rm when the pool is tracked).\n')
    alone = pool.bb('validate', func_hash)
    assert f'; damaged file: {path}\n' in alone.stderr and alone.stderr.endswith('when the pool is tracked).\n')

    removed = pool.bb('remove', f'{func_hash}@eng', '--message=damaged')

    assert removed.returncode == 0 and 'Traceback' not in removed.stderr, removed.stderr
    assert path.exists()  # bb deletes nothing: the file is yours to delete
    path.unlink()
    validated = pool.bb('validate')
    assert str(path) not in validated.stderr
    assert 'its mapping is not in the pool' not in validated.stderr  # the name ended: its step is not left hanging
