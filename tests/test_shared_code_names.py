"""Two names may share one code: saving one never drops another."""
import time

from tests.test_edit_file import set_code
from tests.test_import_by_name import Pool, hash_of
from tests.test_translate_file import fill


def add(pool, tmp_path, name, lang, body='return t[0]'):
    source = tmp_path / f'{name}.py'
    source.write_text(f'def {name}(t):\n    """{name}."""\n    {body}\n')
    added = pool.bb('add', f'{source}@{lang}')
    assert added.returncode == 0, added.stderr
    return hash_of(added)


def translate(pool, tmp_path, identifier, name):
    leaf = tmp_path / f'{name}.fra.md'
    leaf.unlink(missing_ok=True)
    wrote = pool.bb('translate', identifier, 'fra', str(leaf))
    assert wrote.returncode == 0, wrote.stderr
    source = identifier.split('@')[0]
    fill(leaf, {source: name, 't': 't'} if not source.startswith('0x') else {'year': name, 't': 't'},
         docstring=f'{name}.')
    saved = pool.bb('translate', identifier, 'fra', str(leaf))
    assert saved.returncode == 0, saved.stdout + saved.stderr


def shows(pool, *identifiers):
    return {i: pool.bb('show', i).returncode == 0 for i in identifiers}


def test_adding_the_same_code_keeps_every_name(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'annee', 'fra')
    add(pool, tmp_path, 'year', 'eng')
    add(pool, tmp_path, 'epingle', 'fra')
    assert shows(pool, 'annee@fra', 'year@eng', 'epingle@fra') == \
        {'annee@fra': True, 'year@eng': True, 'epingle@fra': True}


def test_a_new_version_under_another_name_supersedes_nothing(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'annee', 'fra')
    add(pool, tmp_path, 'year', 'eng')
    draft = tmp_path / 'year.md'
    pool.bb('edit', 'year@eng', str(draft))
    set_code(draft, 'def year(t):\n    """year."""\n    return t[1]\n')
    assert pool.bb('edit', 'year@eng', str(draft), '--comment=second').returncode == 0
    add(pool, tmp_path, 'second', 'fra', 'return t[1]')
    assert shows(pool, 'annee@fra', 'second@fra') == {'annee@fra': True, 'second@fra': True}


def test_translating_two_names_of_one_code(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'year', 'eng')
    add(pool, tmp_path, 'century', 'eng')
    translate(pool, tmp_path, 'year@eng', 'annee')
    translate(pool, tmp_path, 'century@eng', 'siecle')
    assert shows(pool, 'annee@fra', 'siecle@fra') == {'annee@fra': True, 'siecle@fra': True}


def test_translating_again_still_renames_and_follows(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'year', 'eng')
    translate(pool, tmp_path, 'year@eng', 'an')
    translate(pool, tmp_path, 'year@eng', 'annee')  # a better name
    assert shows(pool, 'an@fra', 'annee@fra') == {'an@fra': False, 'annee@fra': True}

    draft = tmp_path / 'year.md'
    pool.bb('edit', 'year@eng', str(draft))
    set_code(draft, 'def year(t):\n    """year."""\n    return t[1]\n')
    new = hash_of(pool.bb('edit', 'year@eng', str(draft), '--comment=second'))
    translate(pool, tmp_path, f'0x{new}@eng', 'annee')
    assert 't[1]' in pool.bb('show', 'annee@fra').stdout
    assert 'not yet translated' not in pool.bb('search', 'query', 'annee').stdout


def test_adding_a_lost_name_again_brings_it_back(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'an', 'eng')
    translate(pool, tmp_path, 'an@eng', 'ancien')
    translate(pool, tmp_path, 'an@eng', 'annee')  # supersedes ancien
    time.sleep(1.1)  # a step is dated to the second: within one, this would be the superseded step again
    add(pool, tmp_path, 'ancien', 'fra')
    assert shows(pool, 'ancien@fra', 'annee@fra') == {'ancien@fra': True, 'annee@fra': True}


def test_translating_back_does_not_take_over_an_original_name(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'annee', 'fra')
    add(pool, tmp_path, 'year', 'eng')
    translate(pool, tmp_path, 'year@eng', 'epingle')
    assert shows(pool, 'annee@fra', 'epingle@fra') == {'annee@fra': True, 'epingle@fra': True}


def test_translating_over_two_candidate_names_supersedes_neither(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'year', 'eng')
    add(pool, tmp_path, 'annee', 'fra')
    add(pool, tmp_path, 'epingle', 'fra')
    translate(pool, tmp_path, 'year@eng', 'troisieme')
    assert all(shows(pool, 'annee@fra', 'epingle@fra', 'troisieme@fra').values())


def test_translating_again_renames_after_a_documentation_edit(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, 'year', 'eng')
    translate(pool, tmp_path, 'year@eng', 'an')
    draft = tmp_path / 'an.md'
    pool.bb('edit', 'an@fra', str(draft))
    draft.write_text(draft.read_text().replace('an.', 'Autre texte.'))
    assert pool.bb('edit', 'an@fra', str(draft), '--comment=doc').returncode == 0
    translate(pool, tmp_path, 'year@eng', 'annee')
    assert shows(pool, 'an@fra', 'annee@fra') == {'an@fra': False, 'annee@fra': True}
