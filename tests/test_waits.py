"""A caller of a function whose newer version is not yet translated waits, and is told so."""
import json

from tests.test_edit_file import set_code
from tests.test_import_by_name import Pool, hash_of
from tests.test_translate_file import fill


def caller(pool, tmp_path, name, dep, lang='fra', ref=None, index=0):
    source = tmp_path / f'{name}.py'
    source.write_text(f'import bb\n{dep} = {ref or f"bb.resolve({dep!r})"}\n\n\ndef {name}(texte):\n'
                      f'    """{name}."""\n    return {dep}(texte)[{index}]\n')
    added = pool.bb('add', f'{source}@{lang}')
    assert added.returncode == 0, added.stderr
    return hash_of(added)


def translate(pool, tmp_path, identifier, filename, names):
    leaf = tmp_path / filename
    pool.bb('translate', identifier, 'fra', str(leaf))
    fill(leaf, names, docstring='Analyse.')
    saved = pool.bb('translate', identifier, 'fra', str(leaf))
    assert saved.returncode == 0, saved.stdout + saved.stderr


def results(pool, *args):
    found = json.loads(pool.bb('search', 'query', *args, '--json').stdout)
    return {r['name']: r for r in (found['results'] if isinstance(found, dict) else found)}


def change(pool, tmp_path, identifier, old, new):
    draft = tmp_path / 'change.md'
    draft.unlink(missing_ok=True)
    pool.bb('edit', identifier, str(draft))
    draft.write_text(draft.read_text().replace(old, new))
    saved = pool.bb('edit', identifier, str(draft), '--comment=change')
    assert saved.returncode == 0, saved.stderr


def double_in_two_languages(tmp_path):
    pool = Pool(tmp_path)
    pool.add('double', 'def double(n):\n    """Twice."""\n    return n * 2\n')
    translate(pool, tmp_path, 'double@eng', 'a.fra.md', {'double': 'doubler', 'n': 'nombre'})
    return pool


def test_a_documentation_edit_does_not_hide_a_missing_translation(tmp_path):
    pool = double_in_two_languages(tmp_path)
    change(pool, tmp_path, 'doubler@fra', 'Analyse.', 'Autre texte.')
    change(pool, tmp_path, 'double@eng', 'n * 2', 'n + n')
    assert 'newer version in eng, not yet translated to fra' in pool.bb('search', 'query', 'doubler').stdout


def test_an_edit_of_ones_own_does_not_wait_for_what_it_left(tmp_path):
    pool = double_in_two_languages(tmp_path)
    change(pool, tmp_path, 'doubler@fra', 'nombre * 2', 'nombre << 1')  # newer in French
    assert 'not yet translated to fra' not in pool.bb('search', 'query', 'doubler').stdout


def test_one_waiting_branch_keeps_the_whole_tree_from_updating(tmp_path):
    pool = double_in_two_languages(tmp_path)
    pool.add('triple', 'def triple(n):\n    """Thrice."""\n    return n * 3\n')
    translate(pool, tmp_path, 'triple@eng', 'b.fra.md', {'triple': 'tripler', 'n': 'nombre'})
    source = tmp_path / 'deux.py'
    source.write_text('import bb\ndoubler = bb.resolve("doubler")\ntripler = bb.resolve("tripler")\n\n\n'
                      'def deux(n):\n    """Deux."""\n    return doubler(n) + tripler(n)\n')
    func = hash_of(pool.bb('add', f'{source}@fra'))
    change(pool, tmp_path, 'tripler@fra', 'nombre * 3', 'nombre * 30')  # can be paid
    change(pool, tmp_path, 'double@eng', 'n * 2', 'n * 20')  # waits for French
    pool_files = tmp_path / 'bb' / 'pool'
    before = sorted(pool_files.rglob('*.json'))

    refused = pool.bb('update', 'deux@fra', '--comment=x')
    assert refused.returncode == 1, refused.stdout
    assert 'Nothing saved' in refused.stderr and 'doubler, newer in eng' in refused.stderr, refused.stderr
    assert sorted(pool_files.rglob('*.json')) == before
    assert func in pool.bb('search', 'resolve', 'deux@fra').stdout.replace('0x', '')


def test_callers_wait_for_a_translation(tmp_path):
    pool = Pool(tmp_path)
    old = hash_of(pool.add('parse_date', 'def parse_date(text):\n    """Break."""\n    return text.split("-")\n'))
    translate(pool, tmp_path, 'parse_date@eng', 'a.fra.md', {'parse_date': 'analyser_date', 'text': 'texte'})
    caller(pool, tmp_path, 'annee', 'analyser_date')
    caller(pool, tmp_path, 'siecle', 'annee')  # two levels up
    caller(pool, tmp_path, 'year', 'parse_date', 'eng', index=1)
    caller(pool, tmp_path, 'epingle', 'analyser_date', ref=f"bb.ref('0x{old}')", index=2)
    before = pool.bb('show', 'annee@fra')
    assert before.returncode == 0 and 'waits' not in before.stdout, before.stderr

    draft = tmp_path / 'p.md'
    pool.bb('edit', 'parse_date@eng', str(draft))
    set_code(draft, 'def parse_date(text):\n    """Break."""\n    return text.strip().split("-")\n')
    new = hash_of(pool.bb('edit', 'parse_date@eng', str(draft), '--comment=strip'))

    why = 'analyser_date, newer in eng, not yet translated to fra'
    assert f'# bb: waits: {why}' in pool.bb('show', 'annee@fra').stdout
    assert f'# bb: waits: {why}' in pool.bb('show', 'siecle@fra').stdout
    assert f'waits: uses {why}' in pool.bb('search', 'query', 'annee').stdout
    outdated = results(pool, '--outdated')
    assert outdated['annee']['waits'] and outdated['siecle']['waits']
    assert not outdated['year']['waits']  # English has the newer version: out of date, not waiting
    assert outdated['year']['outdated']
    assert 'epingle' not in outdated  # pinned on purpose
    for name in ('annee', 'siecle'):
        updated = pool.bb('update', f'{name}@fra', '--comment=x')
        assert updated.returncode == 0, updated.stderr
        assert f'waits: {why}' in updated.stdout
        assert 'up to date' not in updated.stdout

    # A draft carrying the note saves unchanged
    kept = tmp_path / 'annee.md'
    pool.bb('edit', 'annee@fra', str(kept))
    assert f'# bb: waits: {why}' in kept.read_text()
    resaved = pool.bb('edit', 'annee@fra', str(kept), '--comment=z')
    assert resaved.returncode == 0, resaved.stderr

    # Translated: ordinary debt, which bb update pays
    translate(pool, tmp_path, f'0x{new}@eng', 'b.fra.md', {'parse_date': 'analyser_date', 'text': 'texte'})
    shown = pool.bb('show', 'annee@fra').stdout
    assert 'out of date' in shown and 'waits' not in shown
    updated = pool.bb('update', 'siecle@fra', '--comment=y')
    assert updated.returncode == 0, updated.stderr
    assert 'waits' not in updated.stdout
    assert not results(pool, 'annee')['annee']['waits']
    assert 'out of date' not in pool.bb('show', 'annee@fra').stdout
