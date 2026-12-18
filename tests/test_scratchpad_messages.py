"""bb scratchpad: what it opens, says and refuses, section by section."""

import re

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


PAD = re.compile(r'\S*/edit/scratchpad-\w+\.md')


def normalized(text):
    """The path of the scratchpad bb keeps, as PAD."""
    return PAD.sub('PAD', text)


def kept(result):
    """The text of the scratchpad bb kept for a person to find again."""
    return open(PAD.search(result.stderr).group(0)).read()


def test_a_new_scratchpad_holds_each_function_as_a_section_in_the_order_given(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    opened = pool.pad('app@eng', 'leaf@eng')

    assert opened.returncode == 0 and opened.stderr == ''
    text = pool.shown_file.read_text()
    assert text.startswith('# app\n\n## Implementation\n\n<!-- bb:parent 0xsha256x')
    assert f'\n```\n\n## Checks\n\n{NOTE}\n\n# leaf\n\n## Implementation\n' in text
    assert text.endswith(f'## Checks\n\n{NOTE}\n') and not text.endswith('\n\n')
    assert opened.stdout == '── leaf\nNo changes.\n── app\nNo changes.\nScratchpad: saved nothing; unchanged leaf, app\n'


def test_what_cannot_be_opened_or_saved_is_refused_in_so_many_words(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    one_language = ('Error: name every function with one language, e.g. bb scratchpad a@eng b@eng '
                    '(one language per scratchpad)\n')

    for names in (['app'], ['app@eng', 'leaf@fra'], ['app@eng', 'leaf']):
        refused = pool.pad(*names)
        assert (refused.returncode, refused.stdout, refused.stderr) == (1, '', one_language)
    comment = pool.pad('app@eng', '--preview', '--comment=x')
    assert (comment.returncode, comment.stdout) == (1, '')
    assert comment.stderr == 'Error: --preview saves nothing: it goes without --comment\n'
    nothing = pool.bb('scratchpad')
    assert nothing.returncode == 1 and nothing.stdout == ''
    assert 'bb scratchpad' in nothing.stderr


def test_an_editor_that_fails_saves_nothing_and_keeps_the_text(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    failed = pool.bb('scratchpad', 'app@eng', editor='false')

    assert (failed.returncode, failed.stdout) == (1, '')
    assert normalized(failed.stderr) == ('Error: Editor exited with status 1\n'
                                         'Nothing saved. Your scratchpad is kept in PAD\n')
    assert kept(failed).startswith('# app\n')


def test_a_section_is_saved_after_what_it_uses_and_the_report_says_what_each_one_did(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    text = pool.shown('app@eng', 'leaf@eng').replace('return leaf(n)', 'return leaf(n) + 1')

    saved = pool.pad('app@eng', 'leaf@eng', '--comment=plus one', text=text)

    assert saved.returncode == 0 and saved.stderr == ''
    lines = saved.stdout.splitlines()
    assert lines[:3] == ['── leaf', 'No changes.', '── app']
    assert lines[3] == f'Parent: {app}' and lines[4] == f'Imports: leaf -> {bb.hash_short(leaf, 12)}'
    assert lines[5].startswith('Hash: 0xsha256x') and len(lines) == 7
    assert lines[6] == 'Scratchpad: saved app; unchanged leaf'
    assert 'bb:parent 0xsha256x' in pool.shown('app@eng')  # the next edit starts from what was saved
    assert '    plus one\n' in pool.bb('history', 'app@eng').stdout

    asked = pool.pad('app@eng', 'leaf@eng', text=pool.shown('app@eng', 'leaf@eng').replace('leaf(n) + 1', 'leaf(n) + 2'))
    # no --comment and no terminal: none is asked for
    assert asked.returncode == 0 and asked.stdout.startswith('── leaf\nNo changes.\n── app\n')


def test_a_stale_section_stops_the_save_naming_the_section_and_where_the_text_is_kept(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)
    text = pool.shown('app@eng', 'leaf@eng')
    pool.edit('leaf', 'def leaf(n):\n    """Leaf."""\n    return n + 2\n')
    text = text.replace('return n + 1', 'return n + 9')

    refused = pool.pad('app@eng', 'leaf@eng', '--comment=x', text=text)

    assert refused.returncode == 1 and refused.stdout == '── leaf\n'
    error, stopped, where = normalized(refused.stderr).rstrip('\n').split('\n')
    assert error.startswith(f'Error: PAD (section leaf) was drafted from {leaf} (step 0xsha256x')
    assert error.endswith('...). Nothing saved: draft again from the current version with bb scratchpad app@eng leaf@eng and '
                          'make your change there.')
    assert stopped == 'Stopped at leaf: saved nothing; not tried: app. PAD keeps your text for leaf and those.'
    assert where == 'Your scratchpad is kept in PAD'
    assert kept(refused) == text

    shown = pool.pad('app@eng', 'leaf@eng', '--preview', text=text)
    assert shown.returncode == 0
    assert f'Stale: PAD (section leaf) was drafted from {leaf} (step 0xsha256x' in normalized(shown.stderr)
    assert shown.stderr.endswith('Saving is refused: write a new draft and make the change there.\n')


def test_a_check_that_fails_stops_after_its_function_and_the_rest_is_not_tried(tmp_path):
    pool = Pool(tmp_path)
    check = '\n## Checks\n\n### five\n\n```python def\ndef five(leaf):\n    assert leaf(1) == 5\n```\n'
    other = 'def other(n):\n    """Other."""\n    return n\n'
    text = (f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}\n'
            f'# other\n\n## Implementation\n\n```python def\n{other}```\n')

    stopped = pool.pad('leaf@eng', 'other@eng', '--comment=x', text=text)

    assert stopped.returncode == 1
    assert stopped.stdout == '── leaf\nFAIL five: assertion failed: leaf(1) == 5 (2 == 5)\n1 checks: 1 failed\n'
    assert normalized(stopped.stderr) == ('Stopped at leaf: saved nothing; not tried: other. PAD keeps your text for leaf and those.\n'
                                          'Your scratchpad is kept in PAD\n')
    alone = pool.pad('leaf@eng', '--comment=x', text=f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}')
    assert normalized(alone.stderr).startswith('Stopped at leaf: saved nothing. PAD keeps your text for leaf.\n')


def test_a_section_repeated_as_a_check_is_a_note_and_a_different_one_an_error(tmp_path):
    pool = Pool(tmp_path)
    check = ('\n## Checks\n\n### positive\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n')
    copy = 'def positive(leaf):\n    assert leaf(1) > 0\n'
    text = (f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{check}\n'
            f'# positive\n\n## Implementation\n\n```python def\n{copy}```\n')

    saved = pool.pad('leaf@eng', '--comment=x', text=text)

    assert saved.returncode == 0, saved.stderr
    assert normalized(saved.stdout.splitlines()[0]) == (
        'Note: positive also stand as checks of the functions above them; they are saved with those functions, '
        'and their own sections are dropped from PAD.')
    assert '\n# positive\n' not in pool.shown('leaf@eng')

    text = (pool.shown('leaf@eng') + '\n# positive\n\n## Implementation\n\n```python def\n'
            'def positive(leaf):\n    assert leaf(2) > 0\n```\n')
    refused = pool.pad('leaf@eng', '--comment=y', text=text)
    assert refused.returncode == 1 and refused.stdout == ''
    assert normalized(refused.stderr).startswith(
        'Error: positive is in PAD twice: as a section of its own and as a check of leaf (### positive), and the '
        "two differ. A check is saved with its function: change it under leaf's ## Checks and delete the "
        '# positive section.\n')


def test_a_check_named_as_a_function_is_written_under_the_function_with_a_note(tmp_path):
    pool = Pool(tmp_path)
    text = (f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n\n## Checks\n\n### positive\n\n'
            '```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n')
    assert pool.pad('leaf@eng', '--comment=x', text=text).returncode == 0

    written = pool.pad('leaf@eng', 'positive@eng')

    assert written.stdout.startswith('Note: positive are checks of functions in the scratchpad: they are written '
                                     "under those functions' ## Checks, not as sections of their own.\n")
    assert '\n# positive\n' not in pool.shown_file.read_text()


def test_sections_that_use_each_other_or_repeat_are_refused_before_anything_is_saved(tmp_path):
    pool = Pool(tmp_path)
    one = 'import bb\ntwo = bb.resolve("two")\n\n\ndef one(n):\n    """One."""\n    return two(n)\n'
    two = 'import bb\none = bb.resolve("one")\n\n\ndef two(n):\n    """Two."""\n    return one(n)\n'
    block = '# {}\n\n## Implementation\n\n```python def\n{}```\n'

    cycle = pool.pad('one@eng', '--comment=x', text=block.format('one', one) + '\n' + block.format('two', two))
    assert (cycle.returncode, cycle.stdout) == (1, '')
    assert normalized(cycle.stderr).startswith('Error: these sections use each other, so none can be saved first: one, two\n')

    twice = pool.pad('one@eng', '--comment=x', text=block.format('one', 'def one(n):\n    """One."""\n    return n\n') * 2)
    assert normalized(twice.stderr).startswith('Error: PAD has the same function twice\n')


def test_names_with_two_meanings_are_listed_one_per_line_and_preview_says_not_ready(tmp_path):
    pool = Pool(tmp_path)
    here = 'from os import path\n\n\ndef here():\n    """H."""\n    return path.sep\n'
    there = 'from sys import path\n\n\ndef there():\n    """T."""\n    return path[0]\n'
    block = '# {}\n\n## Implementation\n\n```python def\n{}```\n'
    text = block.format('here', here) + '\n' + block.format('there', there)

    refused = pool.pad('here@eng', '--comment=new', text=text)

    assert (refused.returncode, refused.stdout) == (1, '')
    assert normalized(refused.stderr).startswith(
        'Error: PAD gives a name two meanings at the top level of its sections; nothing saved:\n'
        '  path means 2 things: `from os import path` (section here), `from sys import path` (section there)\n'
        'Import one of them under another name (import ... as ...), or rename the function.\n')
    shown = pool.pad('here@eng', '--preview', text=text)
    assert shown.returncode == 0
    assert ('Not ready: path means 2 things: `from os import path` (section here), `from sys import path` '
            '(section there). Saving is refused: import one under another name.\n') in shown.stderr


def test_tree_opens_the_function_first_then_what_it_uses(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    text = pool.shown('--tree', 'app@eng')

    assert text.index('# app') < text.index('# leaf')
    assert text.count('\n# leaf\n') == 1


def test_a_preview_with_nothing_to_choose_says_the_scratchpad_by_name(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    shown = pool.pad('app@eng', 'leaf@eng', '--preview')

    assert shown.returncode == 0
    assert normalized(shown.stderr) == ('Nothing saved (--preview).\nEvery name in PAD means one function: '
                                        'saving it as shown asks nothing.\n')
    assert f'# bb: leaf: saved on {bb.hash_short(leaf, 12)}... (the one it follows)\n' in shown.stdout


def test_a_pick_or_a_term_that_nothing_in_the_scratchpad_uses_is_refused(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    term = pool.pad('app@eng', 'leaf@eng', '--comment=x', '--term=zzz=none')
    assert (term.returncode, term.stdout) == (1, '')
    assert normalized(term.stderr).startswith('Error: --term=zzz: nothing in PAD has that name. Nothing saved.\n')
    pick = pool.pad('app@eng', 'leaf@eng', '--comment=x', '--pick=zzz=0xabcdef')
    assert (pick.returncode, pick.stdout) == (1, '')
    assert normalized(pick.stderr).startswith('Error: --pick=zzz=0xabcdef: nothing in PAD is written bb.resolve("zzz") '
                                              '(it names: leaf). Nothing saved.\n')


def test_a_function_named_twice_is_opened_once(tmp_path):
    pool, leaf, app = pool_with_app(tmp_path)

    assert pool.shown('--tree', 'app@eng', 'leaf@eng').count('\n# leaf\n') == 1


def test_several_sections_that_repeat_checks_are_all_listed_and_dropped(tmp_path):
    pool = Pool(tmp_path)
    checks = ('\n## Checks\n\n### positive\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
              '### small\n\n```python def\ndef small(leaf):\n    assert leaf(1) < 100\n```\n')
    text = (f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n{checks}\n'
            '# positive\n\n## Implementation\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
            '# small\n\n## Implementation\n\n```python def\ndef small(leaf):\n    assert leaf(1) < 100\n```\n')

    saved = pool.pad('leaf@eng', '--comment=x', text=text)

    assert saved.returncode == 0, saved.stderr
    lines = saved.stdout.splitlines()
    assert normalized(lines[0]) == ('Note: positive, small also stand as checks of the functions above them; they are saved with '
                                    'those functions, and their own sections are dropped from PAD.')
    assert [line for line in lines if line.startswith('── ')] == ['── leaf']
    assert lines[-1] == 'Scratchpad: saved leaf'
    assert '\n# positive\n' not in pool.shown('leaf@eng') and '\n# small\n' not in pool.shown('leaf@eng')


def test_two_copies_of_a_check_that_differ_only_in_their_words_are_refused(tmp_path):
    pool = Pool(tmp_path)
    text = (f'# leaf\n\n## Implementation\n\n```python def\n{LEAF}```\n\n## Checks\n\n### positive\n\n'
            'Why it holds.\n\n```python def\ndef positive(leaf):\n    assert leaf(1) > 0\n```\n\n'
            '# positive\n\n## Implementation\n\nOther words.\n\n```python def\n'
            'def positive(leaf):\n    assert leaf(1) > 0\n```\n')

    refused = pool.pad('leaf@eng', '--comment=x', text=text)

    assert refused.returncode == 1 and 'and the two differ.' in refused.stderr
