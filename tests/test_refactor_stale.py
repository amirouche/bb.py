"""bb edit --refactor over a function edited since the root last saw it."""
from tests.test_edit_file import fork, set_code
from tests.test_import_by_name import Pool, hash_of
from tests.test_translate_file import fill

MID = 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef mid(n):\n    """Mid."""\n    return leaf(n) * {k}\n'


def translate(pool, tmp_path, identifier, filename, names):
    draft = tmp_path / filename
    pool.bb('translate', identifier, 'fra', str(draft))
    fill(draft, names, docstring='Fr.')
    saved = pool.bb('translate', identifier, 'fra', str(draft))
    assert saved.returncode == 0, saved.stdout + saved.stderr


def latest(pool, identifier):
    out = pool.bb('latest', identifier).stdout
    return out.split('Hash:')[1].split()[0].removeprefix('0x')


def french_tree(pool, tmp_path):
    """main -> mid -> leaf, mid and main named in French too, then mid edited in English only."""
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    other = hash_of(pool.edit('other', 'def other(n):\n    """Other."""\n    return n + 10\n'))
    mid1 = hash_of(pool.edit('mid', MID.format(k=2)))
    translate(pool, tmp_path, 'leaf@eng', 'leaf.fra.md', {'leaf': 'feuille', 'n': 'nombre'})
    translate(pool, tmp_path, 'mid@eng', 'mid.fra.md', {'mid': 'milieu', 'n': 'nombre', 'leaf': 'feuille'})
    main = hash_of(pool.edit('main', 'import bb\nmid = bb.resolve("mid")\n\n\ndef main(n):\n    """Main."""\n'
                             '    return mid(n)\n'))
    translate(pool, tmp_path, 'main@eng', 'main.fra.md', {'main': 'principal', 'n': 'nombre', 'mid': 'milieu'})
    mid2 = hash_of(pool.edit('mid', MID.format(k=3)))
    return leaf, other, mid1, mid2, main


def latest(pool, identifier):
    out = pool.bb('latest', identifier).stdout
    return out.split('Hash:')[1].split()[0].removeprefix('0x')


def pool_files(tmp_path):
    return sorted((tmp_path / 'bb' / 'pool').rglob('*.json'))


def refused_without_saving(pool, tmp_path, *args):
    before = pool_files(tmp_path)
    refused = pool.bb('refactor', *args, '--comment=x')
    assert refused.returncode == 1 and 'Nothing saved' in refused.stderr, refused.stdout + refused.stderr
    assert pool_files(tmp_path) == before
    return refused.stderr


def test_bb_refactor_saves_nothing_while_a_translation_is_missing(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    said = refused_without_saving(pool, tmp_path, f'0x{main}', f'0x{leaf}', f'0x{other}')
    assert 'not yet translated to fra' in said, said
    # Translated: every name moves
    translate(pool, tmp_path, 'other@eng', 'other.fra.md', {'other': 'autre', 'n': 'nombre'})
    translate(pool, tmp_path, f'0x{mid2}@eng', 'mid2.fra.md', {'mid': 'milieu', 'n': 'nombre', 'leaf': 'feuille'})
    done = pool.bb('refactor', f'0x{main}', f'0x{leaf}', f'0x{other}', '--comment=other leaf')
    assert done.returncode == 0, done.stderr
    new_main = done.stdout.split('new hash:')[1].split()[0].removeprefix('0x')
    assert latest(pool, 'main@eng') == latest(pool, 'principal@fra') == new_main


def test_edit_refactor_keeps_the_edit_when_the_refactor_is_refused(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    draft = tmp_path / 'leaf.md'
    pool.bb('edit', 'leaf@eng', str(draft))
    set_code(draft, 'def leaf(n):\n    """Leaf."""\n    return n + 10\n')
    saved = pool.bb('edit', 'leaf@eng', str(draft), '--comment=plus ten', '--refactor=main@eng')
    assert saved.returncode == 1, saved.stdout
    assert 'The edit is saved' in saved.stderr and 'To retry' in saved.stderr, saved.stderr
    assert latest(pool, 'main@eng') == latest(pool, 'principal@fra') == main


def test_bb_refactor_refuses_to_rewrite_a_pin_that_moved_on(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    other = hash_of(pool.edit('other', 'def other(n):\n    """Other."""\n    return n + 10\n'))
    mid1 = hash_of(pool.edit('mid', MID.format(k=2)))
    main = hash_of(pool.edit('main', f'import bb\nmid = bb.ref("0x{mid1}")\n\n\ndef main(n):\n    """Main."""\n'
                             '    return mid(n)\n'))
    pool.edit('mid', MID.format(k=3))
    said = refused_without_saving(pool, tmp_path, f'0x{main}', f'0x{leaf}', f'0x{other}')
    assert 'pinned and has moved on' in said, said
    asked = pool.bb('refactor', f'0x{main}', f'0x{leaf}', f'0x{other}', '--comment=x', '--rewrite-pins')
    assert asked.returncode == 0, asked.stderr


def test_bb_refactor_needs_review(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    other = hash_of(pool.edit('other', 'def other(n):\n    """Other."""\n    return n + 10\n'))
    main = hash_of(pool.edit('main', 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef main(n):\n    """Main."""\n'
                             '    return leaf(n)\n'))
    pool.env = {**pool.env, 'BB_STATE_DIRECTORY': str(tmp_path / 'someone-else')}
    said = refused_without_saving(pool, tmp_path, f'0x{main}', f'0x{leaf}', f'0x{other}')
    assert 'review first' in said, said
    forced = pool.bb('refactor', f'0x{main}', f'0x{leaf}', f'0x{other}', '--comment=x', '--dangerously-unreviewed')
    assert forced.returncode == 0, forced.stderr


def test_bb_refactor_saves_nothing_when_each_language_waits(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    other = hash_of(pool.edit('other', 'def other(n):\n    """Other."""\n    return n + 10\n'))
    pool.edit('mid', MID.format(k=2))
    pool.edit('aux', 'def aux(n):\n    """Aux."""\n    return n\n')
    translate(pool, tmp_path, 'leaf@eng', 'leaf.fra.md', {'leaf': 'feuille', 'n': 'nombre'})
    translate(pool, tmp_path, 'mid@eng', 'mid.fra.md', {'mid': 'milieu', 'n': 'nombre', 'leaf': 'feuille'})
    translate(pool, tmp_path, 'aux@eng', 'aux.fra.md', {'aux': 'autrement', 'n': 'nombre'})
    main = hash_of(pool.edit('main', 'import bb\nmid = bb.resolve("mid")\naux = bb.resolve("aux")\n\n\n'
                             'def main(n):\n    """Main."""\n    return aux(mid(n))\n'))
    translate(pool, tmp_path, 'main@eng', 'main.fra.md',
              {'main': 'principal', 'n': 'nombre', 'mid': 'milieu', 'aux': 'autrement'})
    pool.edit('mid', MID.format(k=3))  # newer in English only
    draft = tmp_path / 'autrement.md'  # newer in French only
    pool.bb('edit', 'autrement@fra', str(draft))
    set_code(draft, 'def autrement(nombre):\n    """Fr."""\n    return nombre + 1\n')
    assert pool.bb('edit', 'autrement@fra', str(draft), '--comment=plus un').returncode == 0
    refused = pool.bb('refactor', f'0x{main}', f'0x{leaf}', f'0x{other}', '--comment=other leaf')
    assert refused.returncode == 1, refused.stdout
    assert 'Nothing saved' in refused.stderr, refused.stderr
    assert latest(pool, 'main@eng') == main and latest(pool, 'principal@fra') == main


def current(pool, name):
    out = pool.bb('latest', f'{name}@eng').stdout
    assert f"Current versions of '{name}@eng': 1" in out, out
    return out.split('Hash:')[1].split()[0].removeprefix('0x')


def test_a_refactor_composes_with_an_edit_the_root_does_not_use_yet(tmp_path):
    pool = Pool(tmp_path)
    leaf, mid = tmp_path / 'leaf.md', tmp_path / 'mid.md'
    pool.bb('edit', 'leaf@eng', str(leaf))
    set_code(leaf, 'def leaf(n):\n    """Leaf."""\n    return n + 1\n')
    pool.bb('edit', 'leaf@eng', str(leaf), '--comment=leaf')
    pool.bb('edit', 'mid@eng', str(mid))
    set_code(mid, 'import bb\nleaf = bb.latest("leaf")\n\n\ndef mid(n):\n    """Mid."""\n    return leaf(n) * 2\n')
    pool.bb('edit', 'mid@eng', str(mid), '--comment=mid')
    pool.edit('main', 'import bb\nmid = bb.latest("mid")\n\n\ndef main(n):\n    """Main."""\n    return mid(n)\n')
    # mid changes, saved without --refactor: main still uses the first mid
    set_code(mid, 'import bb\nleaf = bb.latest("leaf")\n\n\ndef mid(n):\n    """Mid."""\n    return leaf(n) * 3\n')
    mid2 = hash_of(pool.bb('edit', 'mid@eng', str(mid), '--comment=times three'))
    # then leaf changes, with --refactor main: mid must not fork
    set_code(leaf, 'def leaf(n):\n    """Leaf."""\n    return n + 10\n')
    saved = pool.bb('edit', 'leaf@eng', str(leaf), '--comment=plus ten', '--refactor=main@eng')
    assert saved.returncode == 0, saved.stderr
    mid3 = current(pool, 'mid')  # one current mid...
    assert mid3 != mid2
    main = current(pool, 'main')
    assert pool.run(main, 1) == '33'  # ...with both changes: (1 + 10) * 3
    assert 'No matches found' in pool.bb('search', 'query', '--diverged').stdout


def test_rm_refuses_a_function_still_in_use(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    user = hash_of(pool.edit('user', 'import bb\nleaf = bb.latest("leaf")\n\n\ndef user(n):\n    """User."""\n    return leaf(n)\n'))
    refused = pool.bb('rm', f'0x{leaf}')
    assert refused.returncode == 1 and f'used by user 0x{user}' in refused.stderr
    assert pool.bb('latest', 'leaf@eng').returncode == 0  # still there
    assert pool.bb('rm', f'0x{user}').returncode == 0  # nothing uses user
    assert pool.bb('rm', f'0x{leaf}').returncode == 0  # and now nothing uses leaf
    assert pool.bb('rm', 'x' * 64).returncode == 1  # a missing function is still an error


def test_bb_refactor_builds_on_the_lineage_the_root_follows_not_on_a_fork_with_the_same_code(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'))
    other = hash_of(pool.edit('other', 'def other(n):\n    """Other."""\n    return n + 10\n'))
    mid_code = 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef mid(n):\n    """Mid."""\n    return leaf(n) * {k}\n'
    mid1 = hash_of(pool.edit('mid', mid_code.format(k=2)))
    main = hash_of(pool.edit('main', 'import bb\nmid = bb.resolve("mid")\n\n\ndef main(n):\n    """Main."""\n'
                             '    return mid(n)\n'))
    mid2 = hash_of(pool.edit('mid', mid_code.format(k=3)))
    # A fork of the new mid goes back to the first mid's code: that code is current again, in another lineage
    back = fork(pool, tmp_path, f'0x{mid2}@eng', mid_code.format(k=2), 'times two after all')
    assert back.returncode == 0 and hash_of(back) == mid1
    done = pool.bb('refactor', f'0x{main}', f'0x{leaf}', f'0x{other}', '--comment=other leaf')
    assert done.returncode == 0, done.stderr
    # main followed mid's own lineage, which is at mid2: the rewrite builds on it
    assert f'using its current version 0x{mid2[:12]}' in done.stdout
    new_main = done.stdout.split('new hash:')[1].split()[0].removeprefix('0x') if 'new hash:' in done.stdout else hash_of(done)
    assert pool.run(new_main, 1) == '33'  # (1 + 10) * 3
    assert 'No matches found' in pool.bb('search', 'query', '--diverged').stdout
