"""bb scratchpad: what it writes, says and refuses, section by section."""

import bb
from tests.test_import_by_name import Pool, hash_of
from tests.conftest import LEAF, user

NOTE = ('<!-- bb: add checks as ### subsections. Each one needs a ```python def block whose function takes the '
        'implementation as its only argument and states what must hold with assert. -->')


def pool_with_app(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    app = hash_of(pool.edit('app', user('app', 'leaf', 'leaf(n)')))
    return pool, leaf, app


def normalized(text, pad):
    return text.replace(str(pad), 'PAD')


def test_a_new_scratchpad_holds_each_function_as_a_section_in_the_order_given(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    pad = tmp_path / 'pad.md'

    preview = pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad), '--preview')
    assert preview.returncode == 0 and not pad.exists()
    assert preview.stderr == f'Nothing saved, nothing written (--preview): without it, this goes into {pad}.\n'

    written = pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad))

    assert written.returncode == 0 and written.stderr == ''
    assert written.stdout == (f'Wrote {pad} with 2 function(s): app, leaf. '
                              'Change it, then run the same command again to save it.\n')
    assert pad.read_text() == preview.stdout  # the same text, as the preview showed it
    text = pad.read_text()
    assert text.startswith('# app\n\n## Implementation\n\n<!-- bb:parent 0xsha256x')
    assert f'\n```\n\n## Checks\n\n{NOTE}\n\n# leaf\n\n## Implementation\n' in text
    assert text.endswith(f'## Checks\n\n{NOTE}\n') and not text.endswith('\n\n')


def test_what_cannot_be_written_or_saved_is_refused_in_so_many_words(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    pad = tmp_path / 'pad.md'
    one_language = ('Error: name every function with one language, e.g. bb scratchpad a@eng b@eng FILE '
                    '(one language per scratchpad)\n')

    for names in (['app'], ['app@eng', 'leaf@fra'], ['app@eng', 'leaf']):
        refused = pool.bb('scratchpad', *names, str(pad))
        assert (refused.returncode, refused.stdout, refused.stderr) == (1, '', one_language)
    comment = pool.bb('scratchpad', 'app@eng', str(pad), '--preview', '--comment=x')
    assert (comment.returncode, comment.stdout) == (1, '')
    assert comment.stderr == 'Error: --preview saves nothing: it goes without --comment\n'
    nothing = pool.bb('scratchpad', str(pad))
    assert (nothing.returncode, nothing.stdout) == (1, '')
    assert nothing.stderr == 'Error: name the functions to write into the scratchpad\n'
    assert not pad.exists()


def test_an_existing_scratchpad_takes_the_language_you_set_and_asks_for_it_otherwise(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    pad = tmp_path / 'pad.md'
    assert pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad)).returncode == 0

    unset = pool.bb('scratchpad', str(pad), '--comment=x')

    assert (unset.returncode, unset.stdout) == (1, '')
    assert unset.stderr == ("Error: give the scratchpad's language with one NAME@lang, or set yours with "
                            "bb whoami language LANG\n")
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    same = pool.bb('scratchpad', str(pad), '--comment=x')
    assert same.returncode == 0 and same.stderr == ''
    assert same.stdout == (f'── leaf\nNo changes.\n── app\nNo changes.\n'
                           f'Scratchpad {pad}: saved nothing; unchanged leaf, app\n')


def test_a_section_is_saved_after_what_it_uses_and_the_report_says_what_each_one_did(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    assert pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad)).returncode == 0
    pad.write_text(pad.read_text().replace('return leaf(n)', 'return leaf(n) + 1'))

    saved = pool.bb('scratchpad', str(pad), '--comment=plus one')

    assert saved.returncode == 0 and saved.stderr == ''
    lines = saved.stdout.splitlines()
    assert lines[:3] == ['── leaf', 'No changes.', '── app']
    assert lines[3] == f'Parent: {app}' and lines[4] == f'Imports: leaf -> {bb.hash_short(leaf, 12)}'
    assert lines[5].startswith('Hash: 0xsha256x') and len(lines) == 7
    assert lines[6] == f'Scratchpad {pad}: saved app; unchanged leaf'
    assert 'bb:parent 0xsha256x' in pad.read_text()  # rewritten as the next edit starts from
    assert '    plus one\n' in pool.bb('history', 'app@eng').stdout

    without = tmp_path / 'again.md'
    assert pool.bb('scratchpad', 'app@eng', str(without)).returncode == 0
    without.write_text(without.read_text().replace('+ 1', '+ 2'))
    asked = pool.bb('scratchpad', str(without))  # no --comment and no terminal: none is asked for
    assert asked.stdout.startswith('── app\n')


def test_a_stale_section_stops_the_save_naming_the_section_and_the_command_to_start_again(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    assert pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad)).returncode == 0
    pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 2\n')
    pad.write_text(pad.read_text().replace('return n + 1', 'return n + 9'))
    before = pad.read_text()

    refused = pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad), '--comment=x')

    assert refused.returncode == 1 and refused.stdout == '── leaf\n'
    error, stopped = refused.stderr.rstrip('\n').split('\n')
    assert error.startswith(f'Error: {pad} (section leaf) was drafted from {leaf} (step 0xsha256x')
    assert error.endswith('...). Nothing saved: write a new draft with bb scratchpad app@eng leaf@eng NEW_FILE and '
                          'make your change there.')
    assert stopped == f'Stopped at leaf: saved nothing; not tried: app. {pad} keeps your text for leaf and those.'
    assert pad.read_text() == before

    shown = pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad), '--preview')
    assert shown.returncode == 0
    assert f'Stale: {pad} (section leaf) was drafted from {leaf} (step 0xsha256x' in shown.stderr
    assert shown.stderr.endswith('Saving is refused: write a new draft and make the change there.\n')


def test_a_check_that_fails_stops_after_its_function_and_the_rest_is_not_tried(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    check = '\n## Checks\n\n### five\n\n```python def\ndef five(leaf):\n    assert leaf(1) == 5\n```\n'
    other = 'def other(n):\n    """Other."""\n    return n\n'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}\n'
                   f'# other\n\n## Implementation\n\n```python def\n{other}```\n')

    stopped = pool.bb('scratchpad', 'leaf@eng', 'other@eng', str(pad), '--comment=x')

    assert stopped.returncode == 1
    assert stopped.stdout == '── leaf\nFAIL five: assertion failed: leaf(1) == 5 (2 == 5)\n1 checks: 1 failed\n'
    assert stopped.stderr == f'Stopped at leaf: saved nothing; not tried: other. {pad} keeps your text for leaf and those.\n'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}')
    alone = pool.bb('scratchpad', 'leaf@eng', str(pad), '--comment=x')
    assert alone.stderr == f'Stopped at leaf: saved nothing. {pad} keeps your text for leaf.\n'


def test_a_section_repeated_as_a_check_is_a_note_and_a_different_one_an_error(tmp_path):
    pool = Pool(tmp_path)
    check = ('\n## Checks\n\n### positive\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n')
    copy = 'def positive(leaf):\n    assert leaf(1) > 0\n'
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}\n'
                   f'# positive\n\n## Implementation\n\n```python def\n{copy}```\n')
    assert pool.bb('whoami', 'language', 'eng').returncode == 0

    saved = pool.bb('scratchpad', str(pad), '--comment=x')

    assert saved.returncode == 0, saved.stderr
    assert saved.stdout.splitlines()[0] == (
        f'Note: positive also stand as checks of the functions above them; they are saved with those functions, '
        f'and their own sections are dropped from {pad}.')
    assert '\n# positive\n' not in pad.read_text()

    pad.write_text(pad.read_text() + '\n# positive\n\n## Implementation\n\n```python def\n'
                   'def positive(leaf):\n    assert leaf(2) > 0\n```\n')
    refused = pool.bb('scratchpad', str(pad), '--comment=y')
    assert refused.returncode == 1 and refused.stdout == ''
    assert refused.stderr == (
        f'Error: positive is in {pad} twice: as a section of its own and as a check of leaf (### positive), and the '
        "two differ. A check is saved with its function: change it under leaf's ## Checks and delete the "
        '# positive section.\n')


def test_a_check_named_as_a_function_is_written_under_the_function_with_a_note(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'first.md'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n\n## Checks\n\n### positive\n\n'
                   '```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n')
    assert pool.bb('scratchpad', 'leaf@eng', str(pad), '--comment=x').returncode == 0

    written = pool.bb('scratchpad', 'leaf@eng', 'positive@eng', str(tmp_path / 'new.md'))

    assert written.stdout == ('Note: positive are checks of functions in the file: they are written under those '
                              "functions' ## Checks, not as sections of their own.\n"
                              f"Wrote {tmp_path / 'new.md'} with 1 function(s): leaf. "
                              'Change it, then run the same command again to save it.\n')


def test_sections_that_use_each_other_or_repeat_are_refused_before_anything_is_saved(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    one = 'import bb\ntwo = bb.resolve("two")\n\n\ndef one(n):\n    """One."""\n    return two(n)\n'
    two = 'import bb\none = bb.resolve("one")\n\n\ndef two(n):\n    """Two."""\n    return one(n)\n'
    block = '# {}\n\n## Implementation\n\n```python def\n{}```\n'
    pad.write_text(block.format('one', one) + '\n' + block.format('two', two))

    cycle = pool.bb('scratchpad', str(pad), '--comment=x')
    assert (cycle.returncode, cycle.stdout) == (1, '')
    assert cycle.stderr == 'Error: these sections use each other, so none can be saved first: one, two\n'

    pad.write_text(block.format('one', 'def one(n):\n    """One."""\n    return n\n') * 2)
    twice = pool.bb('scratchpad', str(pad), '--comment=x')
    assert twice.stderr == f'Error: {pad} has the same function twice\n'


def test_names_with_two_meanings_are_listed_one_per_line_and_preview_says_not_ready(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    here = 'from os import path\n\n\ndef here():\n    """H."""\n    return path.sep\n'
    there = 'from sys import path\n\n\ndef there():\n    """T."""\n    return path[0]\n'
    block = '# {}\n\n## Implementation\n\n```python def\n{}```\n'
    pad.write_text(block.format('here', here) + '\n' + block.format('there', there))

    refused = pool.bb('scratchpad', 'here@eng', str(pad), '--comment=new')

    assert (refused.returncode, refused.stdout) == (1, '')
    assert refused.stderr == (
        f'Error: {pad} gives a name two meanings at the top level of its sections; nothing saved:\n'
        '  path means 2 things: `from os import path` (section here), `from sys import path` (section there)\n'
        'Import one of them under another name (import ... as ...), or rename the function.\n')
    shown = pool.bb('scratchpad', 'here@eng', str(pad), '--preview')
    assert shown.returncode == 0
    assert ('Not ready: path means 2 things: `from os import path` (section here), `from sys import path` '
            '(section there). Saving is refused: import one under another name.\n') in shown.stderr


def test_tree_writes_the_function_first_then_what_it_uses(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    pad = tmp_path / 'tree.md'

    written = pool.bb('scratchpad', '--tree=app@eng', str(pad))

    assert written.returncode == 0, written.stderr
    assert written.stdout == (f'Wrote {pad} with 2 function(s): app, leaf. '
                              'Change it, then run the same command again to save it.\n')
    assert pad.read_text().index('# app') < pad.read_text().index('# leaf')


def test_a_preview_with_nothing_to_choose_says_the_scratchpad_by_name(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    assert pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad)).returncode == 0

    shown = pool.bb('scratchpad', str(pad), '--preview')

    assert shown.returncode == 0
    assert shown.stderr == (f'Nothing saved (--preview).\nEvery name in {pad} means one function: '
                            'saving it as shown asks nothing.\n')
    assert f'# bb: leaf: saved on {bb.hash_short(leaf, 12)}... (the one it follows)\n' in shown.stdout


def test_a_pick_or_a_term_that_nothing_in_the_file_uses_is_refused_by_file(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    assert pool.bb('scratchpad', 'app@eng', 'leaf@eng', str(pad)).returncode == 0

    term = pool.bb('scratchpad', str(pad), '--comment=x', '--term=zzz=none')
    assert (term.returncode, term.stdout) == (1, '')
    assert term.stderr == f'Error: --term=zzz: nothing in {pad} has that name. Nothing saved.\n'
    pick = pool.bb('scratchpad', str(pad), '--comment=x', '--pick=zzz=0xabcdef')
    assert (pick.returncode, pick.stdout) == (1, '')
    assert pick.stderr == (f'Error: --pick=zzz=0xabcdef: nothing in {pad} is written bb.resolve("zzz") '
                           '(it names: leaf). Nothing saved.\n')


def test_a_function_named_twice_is_written_once(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    pad = tmp_path / 't.md'

    written = pool.bb('scratchpad', '--tree=app@eng', 'leaf@eng', str(pad))

    assert written.stdout == (f'Wrote {pad} with 2 function(s): app, leaf. '
                              'Change it, then run the same command again to save it.\n')
    assert pad.read_text().count('\n# leaf\n') == 1


def test_several_sections_that_repeat_checks_are_all_listed_and_dropped(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    checks = ('\n## Checks\n\n### positive\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
              '### small\n\n```python def\ndef small(leaf):\n    assert leaf(1) < 100\n```\n')
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{checks}\n'
                   '# positive\n\n## Implementation\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
                   '# small\n\n## Implementation\n\n```python def\ndef small(leaf):\n    assert leaf(1) < 100\n```\n')

    saved = pool.bb('scratchpad', str(pad), '--comment=x')

    assert saved.returncode == 0, saved.stderr
    lines = saved.stdout.splitlines()
    assert lines[0] == ('Note: positive, small also stand as checks of the functions above them; they are saved with '
                        f'those functions, and their own sections are dropped from {pad}.')
    assert [line for line in lines if line.startswith('── ')] == ['── leaf']
    assert lines[-1] == f'Scratchpad {pad}: saved leaf'
    assert '\n# positive\n' not in pad.read_text() and '\n# small\n' not in pad.read_text()


def test_two_copies_of_a_check_that_differ_only_in_their_words_are_refused(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n\n## Checks\n\n### positive\n\n'
                   'Why it holds.\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
                   '# positive\n\n## Implementation\n\nOther words.\n\n```python def\n'
                   'def positive(leaf):\n    assert leaf(1) > 0\n```\n')

    refused = pool.bb('scratchpad', str(pad), '--comment=x')

    assert refused.returncode == 1 and 'and the two differ.' in refused.stderr
