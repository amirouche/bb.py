"""bb.resolve("NAME@lang") searches one language; drafts add it only for a name not in the caller's."""
from tests.test_import_by_name import Pool, hash_of
from tests.test_translate_file import fill


def save(pool, tmp_path, name, search, lang, index=0):
    source = tmp_path / f'{name}.py'
    source.write_text(f'import bb\ndep = bb.resolve("{search}")\n\n\ndef {name}(t):\n'
                      f'    """{name}."""\n    return dep(t)[{index}]\n')
    return pool.bb('add', f'{source}@{lang}')


def test_a_malformed_search_says_what_resolve_takes(tmp_path):
    pool = Pool(tmp_path)
    for search in ('parse@', 'parse@fr', '@eng', 'two words'):
        refused = save(pool, tmp_path, 'annee', search, 'fra')
        assert refused.returncode == 1, search
        assert f"bb.resolve('{search}'): write \"NAME\" or \"NAME@LANG\"" in refused.stderr, refused.stderr
        assert 'outside its function' not in refused.stderr


def test_resolve_in_a_named_language(tmp_path):
    pool = Pool(tmp_path)
    english = hash_of(pool.add('parse', 'def parse(text):\n    """Split."""\n    return text.split("-")\n'))
    french = tmp_path / 'parse.py'
    french.write_text('def parse(texte):\n    """Coupe."""\n    return texte.split("/")\n')
    other = hash_of(pool.bb('add', f'{french}@fra'))

    # Same name, two functions: the language says which
    added = save(pool, tmp_path, 'annee', 'parse@eng', 'fra')
    assert added.returncode == 0, added.stderr
    assert f'-> 0x{english}' in added.stdout
    added = save(pool, tmp_path, 'jour', 'parse@fra', 'fra', 2)
    assert f'-> 0x{other}' in added.stdout, added.stderr

    # No falling back to another language
    refused = save(pool, tmp_path, 'mois', 'parse@spa', 'fra', 1)
    assert refused.returncode == 1
    assert 'no function called' in refused.stderr and 'spa' in refused.stderr

    # The draft says the language only when the name is not the caller's
    shown = pool.bb('show', 'annee@fra').stdout
    assert "dep = bb.resolve('parse@eng')" in shown
    assert "dep = bb.resolve('parse')" in pool.bb('show', 'jour@fra').stdout

    # Such a draft saves unchanged
    draft = tmp_path / 'annee.md'
    pool.bb('edit', 'annee@fra', str(draft))
    assert "bb.resolve('parse@eng')" in draft.read_text()
    kept = pool.bb('edit', 'annee@fra', str(draft), '--comment=same')
    assert kept.returncode == 0, kept.stderr
    assert 'No changes.' in kept.stdout

    # Translated: the suffix goes, and one typed by hand is not kept
    leaf = tmp_path / 'parse.fra.md'
    pool.bb('translate', f'0x{english}@eng', 'fra', str(leaf))
    fill(leaf, {'parse': 'decoupe', 'text': 'texte'}, docstring='Coupe.')
    saved = pool.bb('translate', f'0x{english}@eng', 'fra', str(leaf))
    assert saved.returncode == 0, saved.stderr
    assert "dep = bb.resolve('decoupe')" in pool.bb('show', 'annee@fra').stdout


def test_scratchpad_reads_the_suffix(tmp_path):
    pool = Pool(tmp_path)
    english = hash_of(pool.add('parse', 'def parse(text):\n    """Split."""\n    return text.split("-")\n'))
    assert save(pool, tmp_path, 'year', 'parse@eng', 'eng').returncode == 0
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    written = pool.bb('scratchpad', 'year@eng', str(pad))
    assert written.returncode == 0, written.stderr

    # bb add takes the same pick for a suffixed reference
    source = tmp_path / 'again.py'
    source.write_text('import bb\ndep = bb.resolve("parse@eng")\n\n\ndef again(t):\n    """A."""\n    return dep(t)[1]\n')
    added = pool.bb('add', f'{source}@eng', f'--pick=parse=0x{english}')
    assert added.returncode == 0, added.stderr

    # A pick is given by the bare name, as the draft's notes say
    pad.write_text(pad.read_text().replace("bb.resolve('parse')", "bb.resolve('parse@eng')"))
    picked = pool.bb('scratchpad', str(pad), '--preview', f'--pick=parse=0x{english}')
    assert picked.returncode == 0, picked.stderr
    assert '(--pick)' in picked.stdout

    # A section named NAME@lang in the file's language is saved before its users, even listed after them
    new = tmp_path / 'new.md'
    new.write_text('# outer\n\n```python def\nimport bb\ninner = bb.resolve("inner@eng")\n\n\n'
                   'def outer(t):\n    """Outer."""\n    return inner(t)\n```\n\n'
                   '# inner\n\n```python def\ndef inner(t):\n    """Inner."""\n    return t\n```\n')
    shown = pool.bb('scratchpad', str(new), '--preview')
    assert 'a function of this file, saved first' in shown.stdout, shown.stdout + shown.stderr
    saved = pool.bb('scratchpad', str(new), '--comment=two')
    assert saved.returncode == 0, saved.stdout + saved.stderr
