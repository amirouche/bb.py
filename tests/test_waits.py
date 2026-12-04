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
    found = json.loads(pool.bb('search', *args, '--json').stdout)
    return {r['name']: r for r in (found['results'] if isinstance(found, dict) else found)}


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
    new = hash_of(pool.bb('edit', 'parse_date@eng', str(draft), '-m', 'strip'))

    why = 'analyser_date, newer in eng, not yet translated to fra'
    assert f'# bb: waits: {why}' in pool.bb('show', 'annee@fra').stdout
    assert f'# bb: waits: {why}' in pool.bb('show', 'siecle@fra').stdout
    assert f'waits: uses {why}' in pool.bb('search', 'annee').stdout
    outdated = results(pool, '--outdated')
    assert outdated['annee']['waits'] and outdated['siecle']['waits']
    assert not outdated['year']['waits']  # English has the newer version: out of date, not waiting
    assert outdated['year']['outdated']
    assert 'epingle' not in outdated  # pinned on purpose
    for name in ('annee', 'siecle'):
        updated = pool.bb('update', f'{name}@fra', '-m', 'x')
        assert updated.returncode == 0, updated.stderr
        assert f'waits: {why}' in updated.stdout
        assert 'up to date' not in updated.stdout

    # A draft carrying the note saves unchanged
    kept = tmp_path / 'annee.md'
    pool.bb('edit', 'annee@fra', str(kept))
    assert f'# bb: waits: {why}' in kept.read_text()
    resaved = pool.bb('edit', 'annee@fra', str(kept), '-m', 'z')
    assert resaved.returncode == 0, resaved.stderr

    # Translated: ordinary debt, which bb update pays
    translate(pool, tmp_path, f'0x{new}@eng', 'b.fra.md', {'parse_date': 'analyser_date', 'text': 'texte'})
    shown = pool.bb('show', 'annee@fra').stdout
    assert 'out of date' in shown and 'waits' not in shown
    updated = pool.bb('update', 'siecle@fra', '-m', 'y')
    assert updated.returncode == 0, updated.stderr
    assert 'waits' not in updated.stdout
    assert not results(pool, 'annee')['annee']['waits']
    assert 'out of date' not in pool.bb('show', 'annee@fra').stdout
