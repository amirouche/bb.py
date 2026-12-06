"""bb edit: what it refuses and what it says it saved, step by step."""
from tests.test_edit_file import fork, set_code
from tests.test_import_by_name import Pool, hash_of
from tests.test_refactor_output import LEAF, user

LEAF2 = 'def leaf(n):\n    """Leaf."""\n    return n + 2\n'


def test_a_new_function_needs_its_language_and_cannot_be_forked(tmp_path):
    pool = Pool(tmp_path)

    new = pool.bb('edit', 'zed')
    assert (new.returncode, new.stdout) == (1, '')
    assert new.stderr == "Error: 'zed' is a new function: give its language, e.g. bb edit zed@eng\n"

    forked = pool.bb('edit', 'zed@eng', '--fork', str(tmp_path / 'z.md'))
    assert (forked.returncode, forked.stdout) == (1, '')
    assert forked.stderr == "Error: --fork needs an existing function to leave from: 'zed' is a new one\n"
    assert not (tmp_path / 'z.md').exists()


def test_a_function_with_no_mapping_in_the_language_is_sent_to_bb_translate(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))

    done = pool.bb('edit', f'0x{leaf}@fra')

    assert (done.returncode, done.stdout) == (1, '')
    assert done.stderr == f"Error: 0x{leaf[:12]}... has no 'fra' mapping. Translate it first with bb translate.\n"


def test_each_save_says_the_step_it_made_in_the_order_it_made_it(tmp_path):
    pool = Pool(tmp_path)
    first = pool.edit('leaf', LEAF)
    leaf = hash_of(first)
    assert first.stdout == f'No checks.\nHash: 0x{leaf}\n'

    app = pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    app_one = hash_of(app)
    assert app.stdout == f'No checks.\nImport: leaf -> 0x{leaf}\nHash: 0x{app_one}\n'

    newer = hash_of(pool.edit('leaf', LEAF2))
    again = pool.edit('app', user('app', 'leaf', 'leaf(n) + 1'))
    assert again.stdout == (f'No checks.\nImport: leaf -> 0x{newer}\nParent: 0x{app_one}\n'
                            f'Hash: 0x{hash_of(again)}\n')


def test_a_save_that_changes_nothing_or_only_the_words_says_so(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    draft = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(draft)).returncode == 0

    unchanged = pool.bb('edit', 'leaf@eng', str(draft), '--comment=x')
    assert (unchanged.returncode, unchanged.stdout) == (0, 'No checks.\nNo changes.\n')

    set_code(draft, 'def leaf(n):\n    """Leaf, documented."""\n    return n + 1\n')
    words = pool.bb('edit', 'leaf@eng', str(draft), '--comment=docs')
    assert words.stdout == ('No checks.\nDocumentation saved: the code did not change, so the hash stays the same.\n'
                            f'Hash: 0x{leaf}\n')


def test_going_back_to_an_older_version_is_a_restore_and_a_rename_says_the_old_name_is_superseded(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF2))
    draft = tmp_path / 'mine.md'
    pool.bb('edit', 'leaf@eng', str(draft))
    set_code(draft, LEAF)

    restored = pool.bb('edit', 'leaf@eng', str(draft), '--comment=back')

    assert restored.stdout == f'No checks.\nRestored: 0x{one}\nSupersedes: 0x{two}\n'

    renamed = tmp_path / 'renamed.md'
    pool.bb('edit', 'leaf@eng', str(renamed))
    renamed.write_text(renamed.read_text().replace('# leaf', '# sheet', 1))
    set_code(renamed, 'def sheet(n):\n    """Leaf."""\n    return n + 1\n')
    done = pool.bb('edit', 'leaf@eng', str(renamed), '--comment=rename')
    assert done.stdout == ('No checks.\nRenamed: leaf -> sheet (the old name is superseded)\n'
                           f'Documentation saved: the code did not change, so the hash stays the same.\nHash: 0x{one}\n')


def test_a_fork_says_where_it_left_from_and_one_that_changes_only_the_words_is_refused(tmp_path):
    pool = Pool(tmp_path)
    origin = hash_of(pool.edit('leaf', LEAF))
    draft = tmp_path / 'mine.md'
    pool.bb('edit', 'leaf@eng', str(draft))

    unchanged = pool.bb('edit', 'leaf@eng', str(draft), '--fork', '--comment=same')
    assert (unchanged.returncode, unchanged.stdout) == (0, 'No checks.\nNo changes.\n')

    set_code(draft, 'def leaf(n):\n    """Leaf, reworded."""\n    return n + 1\n')
    refused = pool.bb('edit', 'leaf@eng', str(draft), '--fork', '--comment=same')
    assert refused.returncode == 1 and refused.stdout == 'No checks.\n'
    assert refused.stderr == ('Error: a fork is another function: change the code or the checks. Nothing saved.\n')

    set_code(draft, 'def leaf(n):\n    """Leaf."""\n    return n + 7\n')
    forked = pool.bb('edit', 'leaf@eng', str(draft), '--fork')
    assert forked.returncode == 0
    new = hash_of(forked)
    assert forked.stdout == (f'No checks.\nWhy it leaves (press Enter to skip): Forked from: 0x{origin} (still current)\n'
                             f'Hash: 0x{new}\n')


def test_a_comment_is_asked_for_when_it_is_not_given(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    draft = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(draft)).returncode == 0
    set_code(draft, LEAF2)

    asked = pool.bb('edit', 'leaf@eng', str(draft))  # no --comment, and nobody to answer

    assert asked.returncode == 0, asked.stderr
    assert asked.stdout.startswith('No checks.\nComment (press Enter to skip): ')
    given = tmp_path / 'given.md'
    assert pool.bb('edit', 'leaf@eng', str(given)).returncode == 0
    set_code(given, 'def leaf(n):\n    """Leaf."""\n    return n + 3\n')
    assert 'Comment' not in pool.bb('edit', 'leaf@eng', str(given), '--comment=three').stdout


def test_a_draft_older_than_the_function_is_refused_saying_which_version_it_came_from(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    mine = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(mine)).returncode == 0
    marker = mine.read_text().split('<!-- bb:parent ')[1].split(' -->')[0]
    two = hash_of(pool.edit('leaf', LEAF2))
    set_code(mine, 'def leaf(n):\n    """Leaf."""\n    return n + 9\n')

    stale = pool.bb('edit', 'leaf@eng', str(mine), '--comment=x')

    current = pool.bb('search', 'resolve', 'leaf@eng').stdout
    assert (stale.returncode, stale.stdout) == (1, '')
    assert stale.stderr.startswith(f'Error: {mine} was drafted from 0x{one} (step {marker[:14]}...), but the current '
                                   f'version of leaf is 0x{two} (step 0x')
    assert stale.stderr.endswith('...). Nothing saved: write a new draft with bb edit leaf@eng NEW_FILE '
                                 'and make your change there.\n')

    mine.write_text(mine.read_text().replace(f'<!-- bb:parent {marker} -->\n\n', ''))
    unmarked = pool.bb('edit', 'leaf@eng', str(mine), '--comment=x')
    assert unmarked.stderr.startswith(f'Error: {mine} has no bb:parent marker, but the current version of leaf is 0x{two} (step 0x')
    assert current and pool.bb('search', 'resolve', 'leaf@eng').stdout == current  # nothing was saved


def test_a_name_that_two_functions_would_share_on_one_code_is_refused(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    other = hash_of(fork(pool, tmp_path, f'0x{one}@eng', LEAF2, 'plus two'))
    draft = tmp_path / 'again.md'
    assert pool.bb('edit', f'0x{one}@eng', str(draft)).returncode == 0
    set_code(draft, LEAF2)

    refused = pool.bb('edit', f'0x{one}@eng', str(draft), '--comment=same code')

    assert refused.returncode == 1
    assert refused.stderr.startswith(f'Error: leaf@eng is already this code: 0x{other} (')
    assert refused.stderr.endswith('). Two functions called leaf cannot be one code: use that one, or give this one '
                                   'other code or another name. Nothing saved.\n')


def test_a_check_that_fails_keeps_the_draft_and_says_where(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    draft = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(draft)).returncode == 0
    set_code(draft, 'def leaf(n):\n    """Leaf."""\n    return n + 5\n')
    text = draft.read_text()
    check = '### five\n\n```python def\ndef check(leaf):\n    assert leaf(1) == 2\n```\n'
    draft.write_text(text.replace('## Checks\n', '## Checks\n\n' + check, 1))

    done = pool.bb('edit', 'leaf@eng', str(draft), '--comment=five')

    assert done.returncode == 1
    assert done.stdout == 'FAIL check: assertion failed: leaf(1) == 2 (6 == 2)\n1 checks: 1 failed\n'
    assert done.stderr == f'Not saved: fix {draft} and save it again.\n'


def test_a_draft_that_is_only_shown_names_where_a_wrong_pick_was_looked_for(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    pick = '--pick=zzz=0xabcdef'

    in_a_file = pool.bb('edit', 'leaf@eng', str(tmp_path / 'p.md'), '--preview', pick)
    assert in_a_file.returncode == 1
    assert in_a_file.stderr == (f'Error: --pick=zzz=0xabcdef: nothing in {tmp_path / "p.md"} is written '
                                'bb.resolve("zzz"). Nothing saved.\n')
    assert not (tmp_path / 'p.md').exists()
    by_name = pool.bb('edit', 'leaf@eng', '--preview', pick)
    assert by_name.stderr == 'Error: --pick=zzz=0xabcdef: nothing in leaf@eng is written bb.resolve("zzz"). Nothing saved.\n'
    assert by_name.stdout.startswith('# leaf\n\n## Implementation\n\n<!-- bb:parent 0x')


def test_a_hash_without_a_language_is_drafted_in_the_one_the_function_has(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    draft = tmp_path / 'mine.md'

    wrote = pool.bb('edit', f'0x{leaf}', str(draft))

    assert (wrote.returncode, wrote.stdout) == (0, f'Wrote {draft}. Change it, then run the same command again to save it.\n')
    assert draft.read_text().startswith('# leaf\n')


def test_an_edit_that_fails_without_a_file_is_kept_where_bb_keeps_edits(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    bad = tmp_path / 'bad.md'
    assert pool.bb('edit', 'leaf@eng', str(bad)).returncode == 0
    set_code(bad, 'def leaf(n):\n    """Leaf."""\n    return n + 5\n')
    bad.write_text(bad.read_text().replace(
        '## Checks\n', '## Checks\n\n### five\n\n```python def\ndef check(leaf):\n    assert leaf(1) == 2\n```\n', 1))

    done = pool.bb('edit', 'leaf@eng', '--comment=x', editor=f'cp {bad}')

    assert done.returncode == 1
    assert done.stdout == 'FAIL check: assertion failed: leaf(1) == 2 (6 == 2)\n1 checks: 1 failed\n'
    kept = done.stderr.removeprefix('Nothing saved. Your edit is kept in ').strip()
    assert done.stderr.startswith('Nothing saved. Your edit is kept in ') and done.stderr.count('\n') == 1
    assert kept.startswith(str(tmp_path / 'bb' / 'edit' / 'leaf-')) and kept.endswith('.md')
    assert '### five' in open(kept, encoding='utf-8').read()


def test_a_check_is_a_step_of_its_own_and_a_draft_carries_where_it_came_from(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    draft = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(draft)).returncode == 0
    set_code(draft, 'def leaf(n):\n    """Leaf."""\n    return n + 5\n')
    draft.write_text(draft.read_text().replace(
        '## Checks\n', '## Checks\n\n### six\n\n```python def\ndef check(leaf):\n    assert leaf(1) == 6\n```\n', 1))

    saved = pool.bb('edit', 'leaf@eng', str(draft), '--comment=five')

    assert saved.returncode == 0, saved.stderr
    lines = saved.stdout.splitlines()
    assert lines[:2] == ['PASS check', '1 checks: 1 passed']
    assert lines[2].startswith('Check: 0x') and lines[2].endswith(' check') and len(lines[2]) == len('Check: 0x') + 64 + len(' check')
    assert lines[3] == f'Parent: 0x{one}'
    five = lines[4].removeprefix('Hash: 0x')
    again = tmp_path / 'again.md'
    assert pool.bb('edit', 'leaf@eng', str(again)).returncode == 0
    text = again.read_text()
    assert text.count('<!-- bb:parent 0x') == 2  # the implementation's and the check's
    assert pool.bb('search', 'resolve', 'leaf@eng', '--hash').stdout.strip() == f'0x{five}'
