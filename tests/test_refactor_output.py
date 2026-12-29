"""bb refactor: what it refuses and says, which functions it rewrites, and what the new versions keep."""
import pytest

import bb
from tests.conftest import LEAF, user
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _pool_add
from tests.test_refactor_stale import MID, french_tree, translate

OTHER = 'def other(n):\n    """Other."""\n    return n + 10\n'

APP2 = ('import bb\nx = bb.resolve("x")\ny = bb.resolve("y")\n\n\ndef app(n):\n    """APP."""\n'
        '    return x(n) + y(n)\n')


def chain(pool):
    """app -> a -> b -> leaf, and other, which leaf will be swapped for; returns the hashes."""
    leaf = hash_of(pool.edit('leaf', LEAF))
    other = hash_of(pool.edit('other', OTHER))
    b = hash_of(pool.edit('b', user('b', 'leaf', 'leaf(n) * 2')))
    a = hash_of(pool.edit('a', user('a', 'b', 'b(n) + 100')))
    app = hash_of(pool.edit('app', user('app', 'a', 'a(n) - 1')))
    return leaf, other, b, a, app


def diamond(pool):
    """app -> x -> leaf and app -> y -> leaf; (1 + 1) * 2 + (1 + 1) * 3 = 10."""
    leaf = hash_of(pool.edit('leaf', LEAF))
    other = hash_of(pool.edit('other', OTHER))
    x = hash_of(pool.edit('x', user('x', 'leaf', 'leaf(n) * 2')))
    y = hash_of(pool.edit('y', user('y', 'leaf', 'leaf(n) * 3')))
    app = hash_of(pool.edit('app', APP2))
    assert pool.run(app, 1) == '10'
    return leaf, other, x, y, app


def refactor(pool, *hashes, comment='swap'):
    return pool.bb('refactor', *(f'{h}' for h in hashes), f'--message={comment}')


def new_hash(done):
    assert done.returncode == 0, done.stderr
    return done.stdout.rsplit('new hash: ', 1)[1].split()[0]


def test_a_hash_that_is_not_written_as_one_is_refused_for_each_argument(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, b, a, app = chain(pool)
    full = {'what': f'{app}', 'from': f'{leaf}', 'to': f'{other}'}
    for position, name in enumerate(full):
        arguments = list(full.values())
        arguments[position] = 'nope'
        refused = pool.bb('refactor', *arguments, '--message=x')
        assert refused.returncode == 1 and refused.stdout == ''
        assert refused.stderr == f'Error: Invalid {name} hash format. Expected 0x and hex characters. Got: nope\n'
    refused = pool.bb('refactor', *full.values(), 'nope', '--message=x')
    assert refused.returncode == 1
    assert refused.stderr == 'Error: Invalid at hash format. Expected 0x and hex characters. Got: nope\n'


def test_refactor_names_what_is_missing_or_not_in_the_graph_and_saves_nothing(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, b, a, app = chain(pool)
    missing = bb.hash_format_id('ab' * 32)

    def stderr(*hashes):
        refused = refactor(pool, *hashes)
        assert refused.returncode == 1 and refused.stdout == ''
        return refused.stderr

    assert stderr(missing, leaf, other) == f'Error: Function not found: {missing}\n'
    assert stderr(app, leaf, missing) == f'Error: Function not found: {missing}\n'
    assert stderr(app, other, leaf) == f'Error: Function {app} does not depend on {other}\n'
    assert stderr(app, leaf, other, missing) == f'Error: Function not found: {missing}\n'
    assert stderr(b, leaf, other, a) == f'Error: AT function {a} is not in the dependency graph of {b}\n'
    assert stderr(app, leaf, other, other) == f'Error: AT function {other} is not in the dependency graph of {app}\n'
    # No refactor of the root from itself, and none of a function that does not use FROM, from AT's point of view
    side = hash_of(pool.edit('side', user('side', 'other', 'other(n)')))
    top = hash_of(pool.edit('top', 'import bb\nside = bb.resolve("side")\nb = bb.resolve("b")\n\n\ndef top(n):\n'
                            '    """TOP."""\n    return side(n) + b(n)\n'))
    assert stderr(top, leaf, other, side) == (
        f'Error: FROM function {leaf} is not in the dependency graph of AT {side}\n')


def test_a_refactor_says_each_function_it_rewrote_deepest_first_and_what_the_new_ones_do(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, b, a, app = chain(pool)
    assert pool.run(app, 1) == '103'

    done = refactor(pool, app, leaf, other, comment='other leaf')

    assert done.returncode == 0 and done.stderr == ''
    lines = done.stdout.splitlines()
    new_b, new_a, new_app = (hash_of_line for hash_of_line in
                             (line.split('Hash: ')[1] for line in lines if line.startswith('Hash: 0x')))
    assert lines[3:] == [
        'Rewrote 2 function(s) on the way, deepest first:',
        f'  b: {bb.hash_short(b, 12)}... -> {bb.hash_short(new_b, 12)}...',
        f'  a: {bb.hash_short(a, 12)}... -> {bb.hash_short(new_a, 12)}...',
        'Drafts open on these functions are now stale: write them again.',
        f'new hash: {new_app}']
    assert [pool.run(h, 1) for h in (new_b, new_a, new_app)] == ['22', '122', '121']
    for name, old, new in (('b', b, new_b), ('a', a, new_a), ('app', app, new_app)):
        history = pool.bb('history', f'{name}@eng').stdout
        assert f'Refactor: {name}@eng {new}' in history and f'From: {name}@eng {old}' in history
        assert '    other leaf\n' in history
        assert pool.bb('search', 'resolve', f'{name}@eng', '--hash').stdout.strip() == f'{new}'


def test_a_refactor_without_a_comment_saves_without_one(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, b, a, app = chain(pool)

    done = pool.bb('refactor', f'{app}', f'{leaf}', f'{other}')

    assert done.returncode == 0, done.stderr
    assert 'press Enter' not in done.stdout + done.stderr  # asked only at a terminal
    assert pool.run(new_hash(done), 1) == '121'


def test_a_refactor_of_a_function_that_uses_from_directly_rewrites_no_other(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, b, a, app = chain(pool)

    done = refactor(pool, b, leaf, other)

    assert done.returncode == 0 and 'Rewrote' not in done.stdout and 'stale' not in done.stdout
    assert done.stdout.splitlines()[-1] == f'new hash: {new_hash(done)}'
    assert pool.run(new_hash(done), 1) == '22'


@pytest.mark.parametrize('at, expected', [('x', 28), ('y', 37)])
def test_a_surgical_refactor_rewrites_only_the_path_from_at_to_the_root(tmp_path, at, expected):
    pool = Pool(tmp_path)
    leaf, other, x, y, app = diamond(pool)
    chosen, untouched = (x, y) if at == 'x' else (y, x)

    done = refactor(pool, app, leaf, other, chosen)

    lines = done.stdout.splitlines()
    assert done.returncode == 0 and 'Rewrote 1 function(s) on the way, deepest first:' in lines
    [rewritten] = [line for line in lines if line.startswith('  ')]
    assert rewritten.startswith(f'  {at}: {bb.hash_short(chosen, 12)}... -> 0x')
    assert pool.run(new_hash(done), 1) == str(expected)  # the other one still adds one first
    other_name = 'y' if at == 'x' else 'x'
    assert pool.bb('search', 'resolve', f'{other_name}@eng', '--hash').stdout.strip() == f'{untouched}'


def test_a_surgical_refactor_at_the_function_replaced_rewrites_everything_that_uses_it(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, x, y, app = diamond(pool)

    done = refactor(pool, app, leaf, other, leaf)

    assert done.returncode == 0, done.stderr
    assert 'Rewrote 2 function(s) on the way, deepest first:' in done.stdout.splitlines()
    assert pool.run(new_hash(done), 1) == '55'


def test_what_was_edited_since_the_root_saw_it_is_used_and_said_so_exactly(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    other = hash_of(pool.edit('other', OTHER))
    mid1 = hash_of(pool.edit('mid', MID.format(k=2)))
    side1 = hash_of(pool.edit('side', 'def side(n):\n    """Side."""\n    return n\n'))
    main = hash_of(pool.edit('main', 'import bb\nmid = bb.resolve("mid")\nside = bb.resolve("side")\n\n\n'
                             'def main(n):\n    """Main."""\n    return mid(n) + side(n)\n'))
    mid2 = hash_of(pool.edit('mid', MID.format(k=3)))
    side2 = hash_of(pool.edit('side', 'def side(n):\n    """Side."""\n    return n + 1000\n'))
    assert pool.run(main, 1) == '5'

    done = refactor(pool, main, leaf, other)

    assert done.returncode == 0, done.stderr
    new_main = new_hash(done)
    [new_mid] = [line.removeprefix('Hash: ') for line in done.stdout.splitlines()][1:2]
    assert done.stdout.splitlines() == [
        f'  mid: using its current version {bb.hash_short(mid2, 12)}... (the root used {bb.hash_short(mid1, 12)}...)',
        f'Hash: {new_mid}',
        f'  side: using its current version {bb.hash_short(side2, 12)}... (the root used {bb.hash_short(side1, 12)}...)',
        f'Hash: {new_main}',
        'Rewrote 1 function(s) on the way, deepest first:',
        f'  mid: {bb.hash_short(mid2, 12)}... -> {bb.hash_short(new_mid, 12)}...',
        'Drafts open on these functions are now stale: write them again.',
        f'new hash: {new_main}']
    assert pool.run(new_hash(done), 1) == str((1 + 10) * 3 + 1001)


def test_a_pin_that_moved_on_is_named_with_the_advice_and_rewriting_it_is_said(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    other = hash_of(pool.edit('other', OTHER))
    mid1 = hash_of(pool.edit('mid', MID.format(k=2)))
    main = hash_of(pool.edit('main', f'import bb\nmid = bb.ref("{mid1}")\n\n\ndef main(n):\n    """Main."""\n'
                             '    return mid(n)\n'))
    pool.edit('mid', MID.format(k=3))

    refused = refactor(pool, main, leaf, other)

    assert refused.returncode == 1 and refused.stdout == ''
    assert refused.stderr == (
        f'Nothing saved: bb refactor of {bb.hash_short(main, 12)}... needs all of this first.\n'
        f'  mid {bb.hash_short(mid1, 12)}... is pinned and has moved on: bb edit what pins it, or --rewrite-pins '
        f'for a second current version\n')
    done = pool.bb('refactor', f'{main}', f'{leaf}', f'{other}', '--message=x', '--rewrite-pins')
    assert done.returncode == 0 and 'Rewrote 1 function(s) on the way, deepest first:' in done.stdout.splitlines()
    assert pool.run(new_hash(done), 1) == '22'  # the pinned version, rewritten: (1 + 10) * 2


def test_each_translation_that_is_missing_is_listed_and_a_complete_one_moves_every_name(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    header = f'Nothing saved: bb refactor of {bb.hash_short(main, 12)}... needs all of this first.\n'
    newer = '  waits: milieu, newer in eng, not yet translated to fra\n'

    refused = refactor(pool, main, leaf, other)
    assert refused.returncode == 1 and refused.stdout == ''
    assert refused.stderr == header + newer + f'  waits: other {bb.hash_short(other, 12)}..., not yet translated to fra\n'

    translate(pool, tmp_path, 'other@eng', 'other.fra.md', {'other': 'autre', 'n': 'nombre'})
    assert refactor(pool, main, leaf, other).stderr == header + newer

    translate(pool, tmp_path, f'{mid2}@eng', 'mid2.fra.md', {'mid': 'milieu', 'n': 'nombre', 'leaf': 'feuille'})
    done = refactor(pool, main, leaf, other, comment='other leaf')
    assert done.returncode == 0, done.stderr
    assert f'  mid: using its current version {bb.hash_short(mid2, 12)}... (the root used {bb.hash_short(mid1, 12)}...)' in done.stdout
    new_main = new_hash(done)
    # Both names of main moved, each with its own mapping: the French one keeps its names and its docstring
    english, french = (pool.bb('show', f'{name}@{lang}').stdout for name, lang in (('main', 'eng'), ('principal', 'fra')))
    assert 'def main(n):' in english and 'def principal(nombre):' in french and '"""Fr."""' in french
    assert pool.bb('search', 'resolve', 'principal@fra', '--hash').stdout.strip() == f'{new_main}'
    assert pool.bb('search', 'resolve', 'main@eng', '--hash').stdout.strip() == f'{new_main}'
    for name, lang in (('principal', 'fra'), ('main', 'eng')):
        history = pool.bb('history', f'{name}@{lang}').stdout
        assert f'Refactor: {name}@{lang} {new_main}' in history and f'From: {name}@{lang} {main}' in history
        assert '    other leaf\n' in history
    # The aliases of the French mapping point at the French name's new version
    shown = pool.bb('show', 'milieu@fra').stdout
    assert "bb.resolve('autre')" in shown and pool.run(new_main, 1) == '33'




def test_refactor_blockers_asks_for_review_and_for_the_pin_unless_told_otherwise(mock_bb_dir):
    leaf = _pool_add(LEAF)
    other = _pool_add(OTHER)
    code = f"import bb\nleaf = bb.ref('{leaf}')\n\n\ndef main(n):\n    \"\"\"Main.\"\"\"\n    return leaf(n)\n"
    main = _pool_add(code)

    blocked = bb.refactor_blockers(main, leaf, other, [leaf, main])

    # what would be used and is not reviewed: the target and the rewritten root, each with its command
    # Sort the actual type-tagged ids rather than assuming the old digest order.
    missing = sorted((other, main))
    assert blocked['problems'] == ['review first: ' + ', '.join(f'bb review do {h}' for h in missing)]
    assert bb.refactor_blockers(main, leaf, other, [leaf, main], True, False)['problems'] == []
    assert bb.refactor_blockers(main, leaf, other, [leaf, main], unreviewed=True)['problems'] == []
