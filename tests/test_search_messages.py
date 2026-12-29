"""bb search query: the header, each field of a result, and what it says about relatives, pins and waits."""
import bb
import json
import re
import shutil

from tests.test_edit_file import fork
from tests.test_import_by_name import Pool, hash_of
from tests.conftest import LEAF, user
from tests.test_refactor_stale import french_tree

LEAF2 = 'def leaf(n):\n    """Leaf, plus two."""\n    return n + 2\n'
DATE = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ')
RULE = '=' * 80


def query(pool, *args):
    done = pool.bb('search', 'query', *args)
    assert done.returncode == 0 and done.stderr == '', done.stderr
    return DATE.sub('DATE', done.stdout)


def blocks(text):
    """The results of a listing, each as its lines, in the order they are listed."""
    return [block.splitlines() for block in text.split('\n\n')[1:] if block.strip()]


def result(name, func, status, *, lang='eng', languages='eng', description=None, extra=(), match=None):
    lines = [f'Name: {name} ({lang})', f'Hash: {func}', 'Created: DATE', f'Languages: {languages}', f'Status: {status}',
             *extra]
    if match:
        lines.append(f'Match: {match}')
    if description:
        lines.append(f'Description: {description}')
    return [*lines, f'View: bb show {func}@{lang}']


def test_the_header_counts_the_matches_and_repeats_what_was_asked_in_order(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    everything = ['leaf', '--untested', '--unreviewed', '--diverged', '--unused', '--outdated', '--pinned', '--compare',
                  f'--uses={bb.hash_short(leaf, 8)}']

    assert query(pool, *everything) == (
        'Search Results (0 matches for: leaf --untested --unreviewed --diverged --unused --outdated --pinned '
        f'--compare --uses={bb.hash_short(leaf, 8)})\n{RULE}\n\nNo matches found\n')
    assert query(pool, 'nothing') == f'Search Results (0 matches for: nothing)\n{RULE}\n\nNo matches found\n'
    assert query(pool, '--outdated') == (
        f'Search Results (0 matches for: --outdated)\n{RULE}\n\nNo matches found: nothing outdated\n')
    assert query(pool).startswith(f'Functions (2 current versions)\n{RULE}\n\nName: ')
    empty = Pool(tmp_path / 'empty')
    (tmp_path / 'empty').mkdir()
    assert query(empty) == f'Functions (0 current versions)\n{RULE}\n\nNothing listed\n'


def test_each_flag_is_named_in_the_header_and_filters_what_it_says(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    draft = tmp_path / 'mine.md'
    assert pool.bb('edit', 'leaf@eng', str(draft)).returncode == 0
    draft.write_text(draft.read_text().replace(
        '## Checks\n', '## Checks\n\n### one\n\n```python def\ndef check_one(leaf):\n    assert leaf(1) == 2\n```\n', 1))
    assert pool.bb('edit', 'leaf@eng', str(draft), '--message=chk').returncode == 0
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))

    for flag, names in (('--untested', ['app']), ('--unused', ['app']), ('--unreviewed', ['leaf', 'check_one', 'app'])):
        listed = query(pool, flag)
        assert listed.startswith(f'Search Results ({len(names)} matches for: {flag})\n{RULE}\n\n')
        assert sorted(b[0] for b in blocks(listed)) == sorted(f'Name: {n} (eng)' for n in names), flag
    for flag in ('--diverged', '--outdated', '--pinned', '--compare'):
        assert query(pool, flag).splitlines()[0].startswith('Search Results (') and f'for: {flag})' in query(pool, flag).splitlines()[0]

    checked = query(pool, 'check_one')
    [block] = blocks(checked)
    assert block[4] == 'Status: is a check, not reviewed' and block[5] == 'Match: name, variables'
    leaf_block = [b for b in blocks(query(pool, 'leaf')) if b[0] == 'Name: leaf (eng)'][0]
    assert leaf_block[4] == 'Status: 1 checks, not reviewed'


def test_a_word_matches_where_it_is_written_and_every_word_must_be_somewhere(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF2))

    [both] = blocks(query(pool, 'LEAF', 'Plus'))
    assert both == result('leaf', leaf, 'no checks, not reviewed', description='Leaf, plus two.',
                          match='name, docstring, variables')
    assert query(pool, 'leaf', 'absent').endswith('No matches found\n')
    assert blocks(query(pool, 'leaf', 'absent')) == [['No matches found']]
    [code] = blocks(query(pool, 'n'))  # one letter: in a variable, in the code
    assert code[5].startswith('Match: ') and 'variables' in code[5]
    [docs] = blocks(query(pool, 'two'))
    assert docs[5] == 'Match: docstring' and docs[0] == 'Name: leaf (eng)'
    assert query(pool, 'two').startswith('Search Results (1 matches for: two)\n')


def test_an_out_of_date_use_and_a_pin_that_moved_on_are_told_and_the_command_to_update_is_given(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    app = hash_of(pool.edit('app', user('app', 'leaf', 'leaf(n)')))
    pinned = f'import bb\nleaf = bb.ref("{one}")\n\n\ndef pinner(n):\n    """P."""\n    return leaf(n) + 1\n'
    pinner = hash_of(pool.edit('pinner', pinned))
    two = hash_of(pool.edit('leaf', LEAF2))

    outdated = query(pool, '--outdated')

    assert outdated == '\n'.join([
        'Search Results (1 matches for: --outdated)', RULE, '',
        *result('app', app, 'no checks, not reviewed, uses 1 out-of-date version(s): leaf',
                description='APP.'), '',
        'To bring them all up to date in one step:', '  bb update app@eng', ''])
    pins = query(pool, '--pinned')
    assert pins.startswith('Search Results (1 matches for: --pinned)\n')
    [block] = blocks(pins)
    assert block == result('pinner', pinner, 'no checks, not reviewed, 1 pinned', description='P.', extra=[
        f'Pinned: leaf {one}, its lineage went on to {bb.hash_short(two, 12)}...'])


def test_two_names_of_one_code_are_told_apart_by_the_name_each_uses_it_as(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    same = hash_of(pool.edit('app', user('app', 'leaf', 'leaf(n)')))
    pinned = f'import bb\nleaf = bb.ref("{one}")\n\n\ndef pinner(n):\n    """P."""\n    return leaf(n)\n'
    assert hash_of(pool.edit('pinner', pinned)) == same
    two = hash_of(pool.edit('leaf', LEAF2))

    # mapping_select breaks ties by mapping hash; type-tagged hashes may select either name.
    mappings = {
        json.loads(path.read_text())['name_mapping']['_bb_v_0']: bb.storage_id_from_path(path)
        for path in (tmp_path / 'bb' / bb.hash_path(same) / 'eng').glob('*/*/mapping.json')
    }
    display = min(mappings, key=mappings.get)

    [block] = blocks(query(pool, '--pinned'))

    assert block == result(display, same, 'no checks, not reviewed, uses 1 out-of-date version(s): leaf (as app@eng), 1 pinned',
                           description='APP.' if display == 'app' else 'P.', extra=[
        f'Pinned: leaf {one}, its lineage went on to {bb.hash_short(two, 12)}..., as pinner@eng'])


def test_a_pin_still_current_says_so(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('leaf', LEAF))
    pinned = f'import bb\nleaf = bb.ref("{one}")\n\n\ndef pinner(n):\n    """P."""\n    return leaf(n) + 1\n'
    pinner = hash_of(pool.edit('pinner', pinned))

    [block] = blocks(query(pool, '--pinned'))

    assert block == result('pinner', pinner, 'no checks, not reviewed, 1 pinned', description='P.',
                           extra=[f'Pinned: leaf {one}, still current'])


def test_functions_with_one_name_are_each_told_about_the_others(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    two = hash_of(pool.edit('leaf', LEAF2))
    three = hash_of(fork(pool, tmp_path, f'{two}@eng', 'def leaf(n):\n    """Leaf."""\n    return n + 3\n', 'plus three'))

    shown = {b[1]: b for b in blocks(query(pool, 'leaf'))}

    assert shown[f'Hash: {three}'][4] == 'Status: no checks, not reviewed, one of 2 called leaf'
    assert shown[f'Hash: {three}'][5] == (
        f'Also leaf: {two}, this one forked from it (plus three), code 75% alike')
    assert shown[f'Hash: {two}'][5] == f'Also leaf: {three}, forked from this one (plus three), code 75% alike'
    compared = {b[1]: b for b in blocks(query(pool, 'leaf', '--compare'))}
    assert compared[f'Hash: {two}'][5].endswith(', code 75% alike, not compared (2 to approve)')
    listed = query(pool, '--all')
    assert listed.startswith('Functions (3 versions, 2 current)\n')
    assert 'Status: no checks, not reviewed, superseded' in listed


def test_a_translation_a_function_waits_for_is_listed_and_updating_it_is_not_offered(tmp_path):
    pool = Pool(tmp_path)
    french_tree(pool, tmp_path)

    outdated = query(pool, '--outdated')

    by_name = {b[0]: b for b in blocks(outdated)}
    assert by_name['Name: milieu (fra)'][4] == 'Status: no checks, not reviewed, newer in eng, not yet translated to fra'
    assert by_name['Name: main (eng)'][4] == (
        'Status: no checks, not reviewed, uses 1 out-of-date version(s): mid (as main@eng), '
        'waits: uses milieu, newer in eng, not yet translated to fra')
    assert outdated.endswith('\nTranslate what these wait for before updating them: main@eng\n')
    assert 'To bring them all up to date' not in outdated
    assert by_name['Name: milieu (fra)'][3] == 'Languages: eng, fra'


def test_the_listing_as_json_has_every_field_of_a_result(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    bare = tmp_path / 'bare.py'
    bare.write_text('def bare(n):\n    return n\n')
    assert pool.bb('add', f'{bare}@eng').returncode == 0

    found = json.loads(pool.bb('search', 'query', '--json').stdout)

    [first] = [r for r in found if r['name'] == 'leaf']
    assert first | {'created': 'DATE'} == {
        'hash': f'{leaf}', 'name': 'leaf', 'lang': 'eng', 'languages': ['eng'], 'created': 'DATE', 'author': 'unknown',
        'parent': None, 'current': True, 'removed': [], 'diverged': False, 'outdated': [], 'outdated_as': {}, 'aliases': {}, 'behind': [],
        'untranslated': [], 'waits': [], 'pinned': [], 'pins': [], 'forks': 1, 'relatives': [], 'checks': 0,
        'is_check': False, 'reviewed': False, 'callers': 0, 'description': 'Leaf.', 'match': []}
    [second] = [r for r in found if r['name'] == 'bare']
    assert second['description'] == '' and second['match'] == []


def test_a_result_says_who_saved_it_where_it_came_from_and_what_it_waits_for(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'name', 'Ada').returncode == 0 and pool.bb('whoami', 'email', 'ada@example.org').returncode == 0
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    found = {(r['name'], r['lang']): r for r in json.loads(pool.bb('search', 'query', '--json').stdout)}

    mid = found[('mid', 'eng')]
    assert (mid['hash'], mid['parent'], mid['author'], mid['callers'], mid['languages']) == (
        f'{mid2}', f'{mid1}', 'Ada <ada@example.org>', 0, ['eng'])
    assert mid['aliases'] == {f'{leaf}': 'leaf'}
    milieu = found[('milieu', 'fra')]
    assert (milieu['hash'], milieu['parent'], milieu['callers'], milieu['languages']) == (f'{mid1}', None, 1, ['eng', 'fra'])
    assert milieu['untranslated'] == [['eng', 'fra']] and milieu['aliases'] == {f'{leaf}': 'feuille'}
    top = found[('main', 'eng')]
    assert top['outdated'] == [f'{mid1}'] and top['outdated_as'] == {f'{mid1}': ['main@eng']}
    assert top['aliases'] == {f'{mid1}': 'mid'} and top['untranslated'] == []
    assert [(w['hash'], w['name'], w['newer'], w['lang']) for w in top['waits']] == [(f'{mid1}', 'milieu', 'eng', 'fra')]
    assert found[('leaf', 'eng')]['callers'] == 2 and found[('leaf', 'eng')]['forks'] == 1


def test_a_word_is_shown_in_the_language_it_matched_and_names_where_it_was_found(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)
    draft = tmp_path / 'prose.md'
    assert pool.bb('edit', 'other@eng', str(draft)).returncode == 0
    draft.write_text(draft.read_text().replace('## Implementation\n', '## Implementation\n\nPlain prose about zanzibar.\n', 1))
    assert pool.bb('edit', 'other@eng', str(draft), '--message=prose').returncode == 0

    [french] = blocks(query(pool, 'feuille'))
    assert french == result('feuille', leaf, 'no checks, not reviewed', lang='fra', languages='eng, fra', description='Fr.',
                            match='name, variables')
    [prose] = blocks(query(pool, 'zanzibar'))
    assert prose[5] == 'Match: docs' and prose[0] == 'Name: other (eng)'
    shown = {b[0]: b for b in blocks(query(pool, 'n', '+'))}
    assert shown['Name: leaf (eng)'][5] == 'Match: variables, code'
    assert shown['Name: other (eng)'][5] == 'Match: docs, variables, code'
    assert len(shown) == 2


def test_uses_lists_what_imports_the_function_under_the_name_it_goes_by(tmp_path):
    pool = Pool(tmp_path)
    leaf, other, mid1, mid2, main = french_tree(pool, tmp_path)

    users = query(pool, f'--uses={bb.hash_short(leaf, 8)}')
    assert users.splitlines()[0] == f'Search Results (2 matches for: --uses={bb.hash_short(leaf, 8)})'
    assert sorted(b[0] for b in blocks(users)) == ['Name: mid (eng)', 'Name: milieu (fra)']
    assert [b[0] for b in blocks(query(pool, f'--uses={bb.hash_short(mid1, 8)}'))] == ['Name: main (eng)']
    assert blocks(query(pool, f'--uses={bb.hash_short(mid2, 8)}')) == [['No matches found']]


def test_a_function_whose_mapping_files_are_lost_is_listed_without_a_name_or_a_command_to_view_it(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    shutil.rmtree(tmp_path / 'bb' / bb.hash_path(leaf) / 'eng')  # by hand: bb remove deletes nothing

    listed = query(pool, '--all')

    assert listed == '\n'.join([
        'Functions (1 versions, 1 current)', RULE, '', 'Name: (no name left)', f'Hash: {leaf}', 'Created: DATE',
        'Languages: ', 'Status: no checks, not reviewed', '', ''])
    [record] = json.loads(pool.bb('search', 'query', '--all', '--json').stdout)
    assert (record['hash'], record['name'], record['lang'], record['languages']) == (f'{leaf}', None, None, [])
    assert 'its mapping is not in the pool' in pool.bb('validate').stderr


def test_all_counts_the_versions_listed_and_how_many_are_current(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)
    pool.edit('leaf', LEAF2)
    pool.edit('other', 'def other(n):\n    """Other."""\n    return n\n')
    assert pool.bb('remove', 'other@eng', '--message=x').returncode == 0

    assert query(pool).splitlines()[0] == 'Functions (1 current versions)'
    assert query(pool, '--all').splitlines()[0] == 'Functions (3 versions, 1 current)'
    assert query(pool, 'leaf', '--all').splitlines()[0] == 'Search Results (2 matches for: leaf)'
