"""How a draft writes the pool functions it uses, what --preview says saving would do, and what saving refuses."""
import bb
import json
import re

from tests.test_edit_file import fork
from tests.test_import_by_name import Pool, hash_of
from tests.conftest import LEAF, user
from tests.test_refactor_stale import french_tree

LEAF2 = 'def leaf(n):\n    """Leaf."""\n    return n + 2\n'
BODY = 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef app(n):\n    """A."""\n    return leaf(n)\n'
DATE = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ')
ERROR = ('pool functions must be named by bb.resolve("NAME"), naming one function, or by bb.ref("0xsha256x<hash>"):\n')


def dated(text):
    return DATE.sub('DATE', text)


def shown(pool, identifier):
    done = pool.bb('show', identifier)
    assert done.returncode == 0, done.stderr
    return dated(done.stdout)


def preview(pool, tmp_path, body, *options, identifier='app@eng'):
    """The implementation block of the scratchpad `bb scratchpad --preview` prints, and what it said besides."""
    done = pool.pad(identifier, '--preview', *options, text=f'# app\n\n## Implementation\n\n```python def\n{body}```\n')
    assert done.returncode == 0, done.stderr
    block = done.stdout.split('```python def\n')[1].split('```')[0]
    return dated(block), done.stderr


def refused(pool, tmp_path, text, *options):
    source = tmp_path / 'again.py'
    source.write_text(text)
    done = pool.bb('add', f'{source}@eng', '--no-ask', *options)
    assert done.returncode == 1 and done.stdout.split('Mapping hash')[0] == '', done.stdout
    return dated(done.stderr.replace(str(source), 'again.py'))


def test_a_reference_to_what_is_current_is_shown_by_name_and_one_out_of_date_says_so(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n) * 2'))
    expected = ("import bb\nleaf = bb.resolve('leaf')\n\ndef app(n):\n    \"\"\"APP.\"\"\"\n    return leaf(n) * 2\n")
    assert shown(pool, 'app@eng') == expected

    two = hash_of(pool.edit('leaf', LEAF2))

    assert shown(pool, 'app@eng') == expected.replace(
        "leaf = bb", f"# bb: out of date: uses {bb.hash_short(one, 12)}..., saving picks {bb.hash_short(two, 12)}...\nleaf = bb")


def test_a_pinned_reference_stays_a_hash_and_says_what_is_current_only_when_it_is_one_other(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF2))
    pinned = 'import bb\nleaf = bb.ref("{}")\n\n\ndef {}(n):\n    """P."""\n    return leaf(n)\n'
    pool.edit('old', pinned.format(one, 'old'))
    pool.edit('new', pinned.format(two, 'new'))

    assert shown(pool, 'old@eng') == (
        f"import bb\n# bb: pinned; the current leaf is {bb.hash_short(two, 12)}...\nleaf = bb.ref('{one}')\n\n"
        "def old(n):\n    \"\"\"P.\"\"\"\n    return leaf(n)\n")
    assert shown(pool, 'new@eng') == (
        f"import bb\nleaf = bb.ref('{two}')\n\ndef new(n):\n    \"\"\"P.\"\"\"\n    return leaf(n)\n")

    fork(pool, tmp_path, f'{two}@eng', 'def leaf(n):\n    """Leaf."""\n    return n + 3\n', 'plus three')
    assert 'pinned' not in shown(pool, 'old@eng')  # two functions are called leaf now: no one current to name


def test_several_functions_of_one_name_are_listed_with_their_picks_and_the_one_followed(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    two = hash_of(pool.edit('leaf', LEAF2))
    three = hash_of(fork(pool, tmp_path, f'{two}@eng', 'def leaf(n):\n    """Leaf."""\n    return n + 3\n', 'plus three'))

    assert shown(pool, 'app@eng') == (
        "import bb\n"
        f"# bb: out of date: uses {bb.hash_short(one, 12)}..., saving picks {bb.hash_short(two, 12)}...\n"
        f"# bb: 2 functions are called leaf: this follows {bb.hash_short(two, 12)}... and saving keeps to it (--pick follows another)\n"
        f"# bb:   {bb.hash_short(two, 12)}...  followed: DATE unknown eng change\n"
        f"# bb:   {bb.hash_short(three, 12)}...  --pick=leaf={bb.hash_short(three, 12)}: a fork of {bb.hash_short(two, 12)}... (plus three)\n"
        "leaf = bb.resolve('leaf')\n\ndef app(n):\n    \"\"\"APP.\"\"\"\n    return leaf(n)\n")


def test_a_function_that_has_a_name_in_another_language_only_is_written_with_that_language(tmp_path):
    pool = Pool(tmp_path)
    source = tmp_path / 'feuille.py'
    source.write_text('def feuille(n):\n    """F."""\n    return n + 1\n')
    assert pool.bb('add', f'{source}@fra').returncode == 0
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    for name in ('app', 'again'):
        saved = pool.edit(name, f'import bb\nleaf = bb.resolve("feuille")\n\n\ndef {name}(n):\n    """A."""\n    return leaf(n)\n')
        assert saved.returncode == 0, saved.stderr
        assert shown(pool, f'{name}@eng') == (
            f"import bb\nleaf = bb.resolve('feuille@fra')\n\ndef {name}(n):\n    \"\"\"A.\"\"\"\n    return leaf(n)\n")


def test_a_translation_a_reference_waits_for_is_said_above_it(tmp_path):
    pool = Pool(tmp_path)
    french_tree(pool, tmp_path)

    assert shown(pool, 'principal@fra') == (
        "import bb\n# bb: waits: milieu, newer in eng, not yet translated to fra\n"
        "milieu = bb.resolve('milieu')\n\ndef principal(nombre):\n    \"\"\"Fr.\"\"\"\n    return milieu(nombre)\n")


def test_a_reference_inside_the_body_stays_a_hash_and_the_draft_says_how_to_follow_it(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    saved = pool.edit('inner', f'import bb\n\n\ndef inner(n):\n    """I."""\n    return bb.ref("{leaf}")(n)\n')
    assert saved.returncode == 0, saved.stderr

    assert shown(pool, 'inner@eng') == (
        "import bb\n\n# bb: a reference inside the function stays on its version: to follow it, "
        'bind it here (NAME = bb.resolve("NAME")) and use NAME\n'
        f"def inner(n):\n    \"\"\"I.\"\"\"\n    return bb.ref('{leaf}')(n)\n")


def test_preview_says_what_each_binding_would_be_saved_on_and_keeps_the_text_around_it(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    tail = '\n\ndef app(n):\n    """A."""\n    return leaf(n)\n'

    block, said = preview(pool, tmp_path, BODY)
    assert block == f'import bb\n# bb: leaf: saved on {bb.hash_short(one, 12)}... (the only one)\nleaf = bb.resolve("leaf")\n{tail}'
    block, _ = preview(pool, tmp_path, BODY, f'--pick=leaf={bb.hash_short(one, 12)}')
    assert f'# bb: leaf: saved on {bb.hash_short(one, 12)}... (--pick)\n' in block

    # Its own earlier notes are replaced, other comments stay, and each binding gets its own, in place
    block, _ = preview(pool, tmp_path, BODY.replace('leaf = bb', '# note\n# bb: old\n# bb: older\nleaf = bb'))
    assert block.startswith(f'import bb\n# note\n# bb: leaf: saved on {bb.hash_short(one, 12)}... (the only one)\nleaf = bb')
    block, _ = preview(pool, tmp_path, BODY.replace('import bb\n', 'import bb\nother = bb.resolve("leaf")\n'))
    note = f'# bb: leaf: saved on {bb.hash_short(one, 12)}... (the only one)\n'
    assert block.startswith(f'import bb\n{note}other = bb.resolve("leaf")\n{note}leaf = bb.resolve("leaf")\n')


def test_preview_says_what_saving_would_refuse_and_why(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))

    block, said = preview(pool, tmp_path, BODY.replace('"leaf"', '"nothing"'))
    assert '# bb: no function called nothing in eng (nor in your other languages): saving is refused\nleaf = ' in block
    assert 'Not ready: nothing: no function is called so.' in said
    block, _ = preview(pool, tmp_path, BODY.replace('"leaf"', '"nothing@fra"'))
    assert '# bb: no function called nothing in fra: saving is refused\n' in block

    block, said = preview(pool, tmp_path, BODY, '--pick=leaf=0xsha256x' + 'ab' * 6)
    assert block.startswith(
        'import bb\n# bb: --pick=leaf=0xsha256xabababababab names none of the functions called leaf: saving is refused\n'
        f'# bb:   {bb.hash_short(one, 12)}...  --pick=leaf={bb.hash_short(one, 12)}: DATE unknown eng change\nleaf = ')
    assert 'Not ready: leaf: its --pick names none, or several, of the functions called so.' in said

    fork(pool, tmp_path, f'{one}@eng', 'def leaf(n):\n    """Leaf."""\n    return n + 3\n', 'plus three')
    block, _ = preview(pool, tmp_path, BODY.replace('leaf = bb.resolve("leaf")', 'leaf = bb.resolve("leaf")\nz = bb.resolve("nothing")'))
    [first, second, third, nothing] = [line for line in block.splitlines() if line.startswith('# bb')]
    assert first == '# bb: 2 functions answer to leaf: saving needs a --pick'
    assert second.startswith('# bb:   0xsha256x') and third.startswith('# bb:   0xsha256x')
    assert block.splitlines()[block.splitlines().index('leaf = bb.resolve("leaf")') + 1] == (
        '# bb: no function called nothing in eng (nor in your other languages): saving is refused')


def test_a_function_the_same_file_creates_is_said_to_be_saved_first(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'language', 'eng').returncode == 0
    text = ('# outer\n\n```python def\nimport bb\ninner = bb.resolve("inner")\nother = bb.resolve("inner@fra")\n\n\n'
                   'def outer(t):\n    """O."""\n    return inner(t)\n```\n\n'
                   '# inner\n\n```python def\ndef inner(t):\n    """I."""\n    return t\n```\n')
    done = pool.pad('outer@eng', '--preview', text=text)
    assert done.returncode == 0, done.stderr
    assert '# bb: inner: a function of this file, saved first\ninner = bb.resolve("inner")\n' in done.stdout
    assert '# bb: no function called inner in fra: saving is refused\nother = ' in done.stdout


def test_saving_refuses_a_reference_it_cannot_settle_and_says_which_line(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))

    def text(binding, body='leaf(n)', import_line='import bb\n'):
        return f'{import_line}{binding}\n\n\ndef again(n):\n    """A."""\n    return {body}\n'

    hint = ('`from bb.pool import ...` is gone: write `import bb`, then `NAME = bb.resolve("NAME")` (by name) '
            'or `NAME = bb.ref("0xsha256x<hash>")` (an exact version)')
    assert refused(pool, tmp_path, 'from bb.pool import x\n\n\ndef again(n):\n    """A."""\n    return n\n') == (
        f'Error: again.py: {ERROR}  line 1: {hint}\n')
    assert refused(pool, tmp_path, text('', body='bb.resolve("leaf")(n)')) == (
        f'Error: again.py: {ERROR}  line 7: bb.resolve(\'leaf\') is inside the function: bind it above the def '
        f'(NAME = bb.resolve(\'leaf\')) and use NAME\n')
    assert refused(pool, tmp_path, text('leaf = bb.resolve(5)')) == (
        f'Error: again.py: {ERROR}  line 2: bb.resolve(5): write "NAME" or "NAME@LANG" '
        f'(LANG: 3 characters or more, e.g. eng)\n')
    assert refused(pool, tmp_path, text('leaf = bb.resolve("leaf")', import_line='')) == (
        f'Error: again.py: {ERROR}  bb.resolve and bb.ref need `import bb` at the top of the file\n')
    assert refused(pool, tmp_path, text('leaf = bb.resolve("nothing")')) == (
        f"Error: again.py: {ERROR}  line 2: no function called 'nothing' in eng (nor in your other languages)\n")
    assert refused(pool, tmp_path, text('leaf = bb.resolve("nothing@fra")')) == (
        f"Error: again.py: {ERROR}  line 2: no function called 'nothing' in fra\n")
    assert refused(pool, tmp_path, text('leaf = bb.resolve("leaf")'), '--pick=leaf=0xsha256x' + 'ab' * 6) == (
        f"Error: again.py: {ERROR}  line 2: --pick=leaf=0xsha256xabababababab names none of the functions called 'leaf':\n"
        f"    {bb.hash_short(one, 12)}...  --pick=leaf={bb.hash_short(one, 12)}: DATE unknown eng change\n")


def test_several_candidates_without_a_pick_are_listed_with_the_command_that_tells_them_apart(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(fork(pool, tmp_path, f'{one}@eng', 'def leaf(n):\n    """Leaf."""\n    return n + 3\n', 'plus three'))
    # Use the public listing's (created, hash) order; type-tagged ids change ties.
    listed = json.loads(pool.bb('search', 'query', 'leaf', '--json').stdout)
    ordered = [r['hash'] for r in sorted(
        (r for r in listed if r['hash'] in {one, two}),
        key=lambda r: (r['created'], r['hash']), reverse=True)]

    said = refused(pool, tmp_path, 'import bb\nleaf = bb.resolve("leaf")\n\n\ndef again(n):\n    """A."""\n    return leaf(n)\n')

    described = {
        one: f"    {bb.hash_short(one, 12)}...  --pick=leaf={bb.hash_short(one, 12)}: DATE unknown eng change\n",
        two: f"    {bb.hash_short(two, 12)}...  --pick=leaf={bb.hash_short(two, 12)}: a fork of {bb.hash_short(one, 12)}... (plus three)\n",
    }
    assert said == (
        f"Error: again.py: {ERROR}  line 2: 2 functions answer to 'leaf'; say which with --pick "
        f"(bb search query leaf tells them apart):\n"
        + ''.join(described[h] for h in ordered))


def test_two_names_of_one_code_in_one_function_are_refused(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    source = tmp_path / 'feuille.py'
    source.write_text('def feuille(n):\n    """F."""\n    return n + 1\n')
    assert pool.bb('add', f'{source}@fra').returncode == 0

    said = refused(pool, tmp_path, 'import bb\na = bb.resolve("leaf")\nb = bb.resolve("feuille")\n\n\n'
                   'def again(n):\n    """A."""\n    return a(n) + b(n)\n')

    assert said == (f'Error: again.py: feuille and leaf are the same function here (same code, {bb.hash_short(one, 12)}...): '
                    'use one name, or give them different code\n')


def test_the_annotated_source_ends_as_the_source_did(mock_bb_dir):
    import bb
    text = 'import bb\nleaf = bb.resolve("leaf")'
    note = '# bb: no function called leaf in eng (nor in your other languages): saving is refused'

    assert bb.code_annotate_pool_names(text, 'eng') == (f'import bb\n{note}\nleaf = bb.resolve("leaf")', {'leaf': 'none'})
    assert bb.code_annotate_pool_names(text + '\n', 'eng')[0] == f'import bb\n{note}\nleaf = bb.resolve("leaf")\n'
    assert bb.code_annotate_pool_names(text, 'eng', pending=['leaf']) == (
        'import bb\n# bb: leaf: a function of this file, saved first\nleaf = bb.resolve("leaf")', {'leaf': 'pending'})
    assert bb.code_annotate_pool_names('def broken(:', 'eng') == ('def broken(:', {})
    # Only a plain `NAME = bb.resolve(...)` is a binding
    other = 'import bb\na, b = bb.resolve("leaf"), 1\nc = d = bb.resolve("leaf")\nx.y = bb.resolve("leaf")\n'
    assert bb.code_annotate_pool_names(other, 'eng') == (other, {})
