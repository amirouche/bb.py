"""bb update: what it says it did, what it refuses and why, and what it leaves alone."""
import bb
import re

from tests.test_edit_file import set_code
from tests.test_import_by_name import Pool, hash_of
from tests.conftest import LEAF
from tests.test_refactor_stale import french_tree
from tests.test_restore import QUX
from tests.test_update import MID, TOP, chain

CHECK = '## Checks\n\n### ok\n\n```python def\ndef check(mid):\n    assert mid(1) == 4\n```\n'


def test_update_says_each_function_it_rewrote_and_the_hash_of_the_root(tmp_path):
    pool, v1, v2 = chain(tmp_path)
    mid_old = hash_of(pool.bb('search', 'resolve', 'mid@eng'))
    top_old = hash_of(pool.bb('search', 'resolve', 'top@eng'))

    done = pool.bb('update', 'top@eng')  # no --comment: stdin is closed, so the comment is empty

    assert done.returncode == 0 and done.stderr == ''
    new_mid = hash_of(pool.bb('search', 'resolve', 'mid@eng'))
    new_top = hash_of(pool.bb('search', 'resolve', 'top@eng'))
    assert done.stdout == (
        'Updated 2 function(s), deepest first:\n'
        f'  mid: {bb.hash_short(mid_old, 12)}... -> {bb.hash_short(new_mid, 12)}...\n'
        f'  top: {bb.hash_short(top_old, 12)}... -> {bb.hash_short(new_top, 12)}...\n'
        'Drafts open on these functions are now stale: write them again.\n'
        f'Hash: {new_top}\n')
    assert pool.run(new_top, 1) == '7'  # (1 + 2) * 2 + 1
    history = pool.bb('history', 'mid@eng').stdout
    assert 'Refactor: mid@eng' in history and '\n\n\n' not in history.replace('\n\n    \n', '')


def test_the_comment_given_goes_on_every_new_version_and_a_second_update_has_nothing_to_do(tmp_path):
    pool, v1, v2 = chain(tmp_path)

    done = pool.bb('update', 'top@eng', '--comment=catch up')

    assert done.returncode == 0 and 'Comment (press Enter' not in done.stdout
    for name in ('mid', 'top'):
        assert '    catch up\n' in pool.bb('history', f'{name}@eng').stdout
    again = pool.bb('update', 'top@eng', '--comment=x')
    assert (again.returncode, again.stdout, again.stderr) == (0, 'top is up to date: nothing to save\n', '')
    without = pool.bb('update', 'top')  # the language is the one the function has
    assert (without.returncode, without.stdout) == (0, 'top is up to date: nothing to save\n')


def test_a_function_with_no_name_in_the_language_is_refused_and_nothing_changes(tmp_path):
    pool, v1, v2 = chain(tmp_path)
    before = pool.bb('search', 'resolve', 'top@eng').stdout

    unknown = pool.bb('update', 'top@fra', '--comment=x')
    assert (unknown.returncode, unknown.stdout) == (1, '')
    assert unknown.stderr == "No function found with name: top@fra\n'top' is in eng: translate it with bb translate top@eng fra\n"

    by_hash = pool.bb('update', f'{v2}@fra', '--comment=x')
    assert (by_hash.returncode, by_hash.stdout) == (1, '')
    assert by_hash.stderr == ('Error: qux has no name in fra: nothing to update there '
                              '(bb translate it, or update it in a language it has)\n')
    assert pool.bb('search', 'resolve', 'top@eng').stdout == before


def test_what_is_not_reviewed_stops_the_update_and_says_which_rewrite_needs_it(tmp_path):
    pool, v1, v2 = chain(tmp_path)
    mid_old = hash_of(pool.bb('search', 'resolve', 'mid@eng'))
    pool.env = {**pool.env, 'BB_STATE_DIRECTORY': str(tmp_path / 'someone-else')}

    refused = pool.bb('update', 'top@eng', '--comment=x')

    assert (refused.returncode, refused.stdout) == (1, '')
    lines = refused.stderr.splitlines()
    assert lines[0] == 'Nothing saved: bb update top@eng needs all of this first.'
    assert re.fullmatch(rf'  mid: {bb.hash_short(mid_old, 12)}\.\.\. -> 0xsha256x[0-9a-f]{{12}}\.\.\.', lines[1]), lines[1]
    assert lines[2].startswith('    not run, review first: bb review do 0x')
    assert lines[-1] == 'Translate (bb translate), review (bb review do) or adapt (bb edit) them, then update again.'
    assert pool.bb('search', 'resolve', 'mid@eng').stdout.count(mid_old) == 1  # mid is still the old one
    forced = pool.bb('update', 'top@eng', '--comment=x', '--dangerously-unreviewed')
    assert forced.returncode == 0 and 'Updated 2 function(s)' in forced.stdout


def test_a_check_the_rewrite_would_fail_stops_the_update_and_names_the_function(tmp_path):
    pool = Pool(tmp_path)
    draft = tmp_path / 'qux.md'
    pool.bb('edit', 'qux@eng', str(draft))
    set_code(draft, QUX.format(1))
    pool.bb('edit', 'qux@eng', str(draft), '--comment=v1')
    pool.edit('mid', MID)
    checked = tmp_path / 'mid.md'
    pool.bb('edit', 'mid@eng', str(checked))
    checked.write_text(checked.read_text().replace('## Checks\n', CHECK, 1))
    assert pool.bb('edit', 'mid@eng', str(checked), '--comment=check').returncode == 0
    pool.edit('top', TOP)
    mid = hash_of(pool.bb('search', 'resolve', 'mid@eng'))
    set_code(draft, QUX.format(2))
    pool.bb('edit', 'qux@eng', str(tmp_path / 'qux2.md'))
    pool.bb('edit', 'qux@eng', str(draft), '--comment=v2')

    refused = pool.bb('update', 'top@eng', '--comment=x')

    assert (refused.returncode, refused.stdout) == (1, '')
    lines = refused.stderr.splitlines()
    assert lines[0] == 'Nothing saved: bb update top@eng needs all of this first.'
    assert re.fullmatch(rf'  mid: {bb.hash_short(mid, 12)}\.\.\. -> 0xsha256x[0-9a-f]{{12}}\.\.\.', lines[1]), lines[1]
    assert lines[2] == '    FAIL check: assertion failed: mid(1) == 4 (6 == 4)'
    assert len(lines) == 4
    assert lines[3] == 'Translate (bb translate), review (bb review do) or adapt (bb edit) them, then update again.'
    assert pool.bb('search', 'resolve', 'mid@eng', '--hash').stdout.strip() == f'{mid}'


def test_a_translation_still_to_make_is_waited_for_and_otherwise_the_update_goes_on(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)

    waiting = pool.bb('update', 'principal@fra', '--comment=x')
    assert (waiting.returncode, waiting.stderr) == (0, '')
    assert waiting.stdout == ('main: nothing to save until a translation is made\n'
                              '  waits: milieu, newer in eng, not yet translated to fra\n')

    english = pool.bb('update', 'main@eng', '--comment=x')  # in English there is nothing to wait for
    assert english.returncode == 0 and english.stdout.startswith('Updated 1 function(s), deepest first:\n')


def test_a_pinned_reference_is_kept_and_the_function_is_up_to_date(tmp_path):
    pool = Pool(tmp_path)
    leaf1 = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', f'import bb\nleaf = bb.ref("{leaf1}")\n\n\ndef app(n):\n    """A."""\n    return leaf(n)\n')
    pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 2\n')

    done = pool.bb('update', 'app@eng', '--comment=x')

    assert (done.returncode, done.stdout, done.stderr) == (0, 'app is up to date: nothing to save\n', '')


def qux_pool(tmp_path):
    """qux (version 1) with a new version still to come; returns the pool, the draft of qux and its first hash."""
    pool = Pool(tmp_path)
    draft = tmp_path / 'qux.md'
    pool.bb('edit', 'qux@eng', str(draft))
    set_code(draft, QUX.format(1))
    first = hash_of(pool.bb('edit', 'qux@eng', str(draft), '--comment=v1'))
    return pool, draft, first


def new_qux(pool, tmp_path, k):
    draft = tmp_path / f'qux{k}.md'
    pool.bb('edit', 'qux@eng', str(draft))
    set_code(draft, QUX.format(k))
    return hash_of(pool.bb('edit', 'qux@eng', str(draft), f'--comment=v{k}'))


def lineage_steps(tmp_path):
    """Every lineage step of the pool, {id: record}."""
    import json
    root = tmp_path / 'bb' / 'pool' / 'lineage'
    return {bb.hash_from_path(path.parts[-3], path.parts[-2], path.stem): json.loads(path.read_text(encoding='utf-8')) for path in root.rglob('*.json')}


def test_a_function_reached_twice_is_rewritten_once(tmp_path):
    pool, draft, v1 = qux_pool(tmp_path)
    pool.edit('mid', MID)
    side = 'import bb\nmid = bb.latest("mid")\n\n\ndef {0}(n):\n    """S."""\n    return mid(n) * {1}\n'
    pool.edit('left', side.format('left', 3))
    pool.edit('right', side.format('right', 5))
    both = ('import bb\nleft = bb.latest("left")\nright = bb.latest("right")\n\n\ndef top(n):\n    """Top."""\n'
            '    return left(n) + right(n)\n')
    pool.edit('top', both)
    new_qux(pool, tmp_path, 2)

    done = pool.bb('update', 'top@eng', '--comment=x')

    assert done.returncode == 0, done.stderr
    lines = done.stdout.splitlines()
    assert lines[0] == 'Updated 4 function(s), deepest first:'
    assert [line.split(':')[0].strip() for line in lines[1:5]][0] == 'mid'
    assert sorted(line.split(':')[0].strip() for line in lines[2:4]) == ['left', 'right']
    assert lines[4].startswith('  top:') and lines[5] == 'Drafts open on these functions are now stale: write them again.'
    assert pool.run(lines[6].removeprefix('Hash: '), 1) == str((1 + 2) * 2 * 3 + (1 + 2) * 2 * 5)


def test_names_that_share_the_code_move_with_the_one_updated_and_a_pin_keeps_its_own(tmp_path):
    pool, draft, v1 = qux_pool(tmp_path)
    mid = hash_of(pool.edit('mid', MID))
    twin = pool.edit('twin', MID.replace('def mid(', 'def twin('))
    assert hash_of(twin) == mid  # one code, two names
    pool.edit('top', TOP)
    new_qux(pool, tmp_path, 2)

    done = pool.bb('update', 'top@eng', '--comment=x')

    assert done.returncode == 0, done.stderr
    new_mid = pool.bb('search', 'resolve', 'mid@eng', '--hash').stdout.strip()
    assert new_mid != f'{mid}'
    assert pool.bb('search', 'resolve', 'twin@eng', '--hash').stdout.strip() == new_mid  # it followed the same steps


def test_the_new_versions_keep_their_checks_and_follow_the_steps_they_now_use(tmp_path):
    pool, draft, v1 = qux_pool(tmp_path)
    pool.edit('mid', MID)
    checked = tmp_path / 'mid.md'
    pool.bb('edit', 'mid@eng', str(checked))
    checked.write_text(checked.read_text().replace(
        '## Checks\n', '## Checks\n\n### positive\n\n```python def\ndef check(mid):\n    assert mid(1) > 0\n```\n', 1))
    assert pool.bb('edit', 'mid@eng', str(checked), '--comment=check').returncode == 0
    pool.edit('top', TOP)
    v2 = new_qux(pool, tmp_path, 2)

    done = pool.bb('update', 'top@eng', '--comment=x')

    assert done.returncode == 0, done.stderr
    assert '1 check' in pool.bb('search', 'query', 'mid').stdout
    steps = lineage_steps(tmp_path)
    by_name = {(step['function'], step['name']): step_id for step_id, step in steps.items()}
    new_mid = pool.bb('search', 'resolve', 'mid@eng', '--hash').stdout.strip()
    new_top = pool.bb('search', 'resolve', 'top@eng', '--hash').stdout.strip()
    assert steps[by_name[(new_mid, 'mid')]]['relation'] == 'refactor'
    assert steps[by_name[(new_mid, 'mid')]]['follows'] == {v2: by_name[(v2, 'qux')]}
    assert steps[by_name[(new_top, 'top')]]['follows'] == {new_mid: by_name[(new_mid, 'mid')]}


def test_a_comment_that_is_empty_is_recorded_as_empty(tmp_path):
    pool, draft, v1 = qux_pool(tmp_path)
    pool.edit('mid', MID)
    new_qux(pool, tmp_path, 2)

    assert pool.bb('update', 'mid@eng').returncode == 0

    comments = {s['comment'] for s in lineage_steps(tmp_path).values() if s['relation'] == 'refactor'}
    assert comments == {''}


def test_every_function_that_fails_is_listed_with_its_own_problems_in_order(tmp_path):
    pool, draft, v1 = qux_pool(tmp_path)
    pool.edit('mid', MID)
    checked = tmp_path / 'mid.md'
    pool.bb('edit', 'mid@eng', str(checked))
    checked.write_text(checked.read_text().replace('## Checks\n', CHECK, 1))
    assert pool.bb('edit', 'mid@eng', str(checked), '--comment=check').returncode == 0
    pool.edit('top', TOP)
    top_checked = tmp_path / 'top.md'
    pool.bb('edit', 'top@eng', str(top_checked))
    top_checked.write_text(top_checked.read_text().replace(
        '## Checks\n', '## Checks\n\n### small\n\n```python def\ndef check(top):\n    assert top(1) == 5\n```\n', 1))
    assert pool.bb('edit', 'top@eng', str(top_checked), '--comment=check').returncode == 0
    new_qux(pool, tmp_path, 2)

    refused = pool.bb('update', 'top@eng', '--comment=x')

    assert refused.returncode == 1
    lines = refused.stderr.splitlines()
    heads = [line for line in lines if line.startswith('  ') and not line.startswith('    ')]
    assert [line.split(':')[0].strip() for line in heads] == ['mid']  # top is checked on what mid would have become: it is not tried
    assert all(re.fullmatch(r'  \w+: 0xsha256x[0-9a-f]{12}\.\.\. -> 0xsha256x[0-9a-f]{12}\.\.\.', line) for line in heads)
    assert '    FAIL check: assertion failed: mid(1) == 4 (6 == 4)' in lines
