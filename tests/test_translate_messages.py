"""bb translate: what it refuses and says, what a translation file holds, and how a file is read."""
import re

import pytest

import bb
from tests.test_internals import _pool_add
from tests.test_translate_file import fill
from tests.test_translate_tree import tree

HASH = bb.hash_format_id('a' * 64)
SOURCE = 'def total(items, rate):\n    """Sum, with tax."""\n    return sum(items) * rate\n'


def refused(pool, *args):
    done = pool.bb(*args)
    assert done.returncode == 1 and done.stdout == '', done.stdout
    return done.stderr


def test_translate_needs_a_source_language_a_target_of_three_characters_and_no_recursion_with_a_file(tmp_path):
    pool, _ = tree(tmp_path)
    draft = str(tmp_path / 'a.md')

    assert refused(pool, 'translate', 'app', 'fra', draft) == 'Error: Missing @lang suffix. Use format: identifier@source_lang\n'
    assert refused(pool, 'translate', '--tree', 'app', 'fra', draft) == 'Error: Missing @lang suffix. Use format: ROOT@source_lang\n'
    assert refused(pool, 'translate', 'app@eng', 'fr', draft) == 'Error: Target language code must be 3-256 characters. Got: fr\n'
    assert refused(pool, 'translate', 'app@eng', 'x' * 257, draft).startswith('Error: Target language code must be 3-256 characters. Got: xxx')
    assert refused(pool, 'translate', 'app@eng', 'fra', draft, '--recursive') == (
        'Error: --recursive does not go with FILE: translate one function per file\n')
    assert not (tmp_path / 'a.md').exists()
    long = 'x' * 256
    assert pool.bb('translate', 'app@eng', long, draft).returncode == 0  # the longest there is


def test_the_file_bb_writes_for_a_function_holds_its_source_names_aliases_and_two_empty_sections(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 'label.md'

    wrote = pool.bb('translate', 'label@eng', 'fra', str(draft))

    assert wrote.stdout == f'Wrote {draft}. Fill it in, then run the same command again to save it.\n'
    label, money = hashes['label'], hashes['money']
    mapping = re.search(r'@eng@(0xsha256x[0-9a-f]{64}) fra', draft.read_text()).group(1)
    assert draft.read_text() == (
        '# Translate label from eng into fra\n\n'
        f'<!-- bb:translate {label}@eng@{mapping} fra -->\n\n'
        'Fill in each name after `->`, then the docstring and the documentation in fra,\n'
        'and run the same bb translate command again to save. The code does not change.\n\n'
        '## Source (eng)\n\n```python\nimport bb\n'
        f"money = bb.ref('{money}')\n\n"
        'def label(cents):\n    """A price label."""\n    return \'Price: \' + money(cents)\n```\n\n'
        '## Names\n\n- label -> \n- cents -> \n\n'
        f'## Aliases\n\n- money ({bb.hash_short(money, 12)}...) -> \n\n'
        '## Docstring (fra)\n\n\n## Documentation (fra)\n\n')
    # What the dependency is already called in the target language is filled in
    leaf = tmp_path / 'money.md'
    pool.bb('translate', 'money@eng', 'fra', str(leaf))
    fill(leaf, {'money': 'argent', 'cents': 'centimes'})
    assert pool.bb('translate', 'money@eng', 'fra', str(leaf)).returncode == 0
    draft.unlink()
    pool.bb('translate', 'label@eng', 'fra', str(draft))
    assert f'- money ({bb.hash_short(money, 12)}...) -> argent\n' in draft.read_text()


def test_saving_a_translation_says_its_hash_mapping_and_name(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 'money.md'
    pool.bb('translate', 'money@eng', 'fra', str(draft))
    fill(draft, {'money': 'argent', 'cents': 'centimes'}, docstring='Fr.', documentation='Doc fr.')

    saved = pool.bb('translate', 'money@eng', 'fra', str(draft), '--comment=c')

    assert saved.returncode == 0, saved.stderr
    assert re.fullmatch(f'Translation: {hashes["money"]}@fra@0xsha256x[0-9a-f]{{64}}\nName: argent@fra\n', saved.stdout), saved.stdout


def test_a_file_that_is_not_this_translation_is_refused_with_why(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 'money.md'
    pool.bb('translate', 'money@eng', 'fra', str(draft))
    text = draft.read_text()
    fill(draft, {'money': 'print', 'cents': 'centimes'})
    assert pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr == (
        f"Error: {draft}: the translation is not complete:\n  'print' would hide a Python built-in or bb\nNothing saved.\n")

    other = re.sub(r'bb:translate 0xsha256x[0-9a-f]{64}@', 'bb:translate ' + bb.hash_format_id('b' * 64) + '@', text, count=1)
    draft.write_text(other)
    assert pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr == (
        f"Error: {draft}: the file translates {bb.hash_short(bb.hash_format_id('b' * 64), 12)}...@eng into fra, not this function and these languages\nNothing saved.\n")
    draft.write_text(text.replace(' fra -->', ' spa -->', 1))
    assert 'not this function and these languages' in pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr
    draft.write_text(re.sub(r'@eng@0xsha256x[0-9a-f]{64}', '@fra@' + bb.hash_format_id('c' * 64), text, count=1))
    assert 'not this function and these languages' in pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr
    draft.write_text(re.sub(r'@eng@0xsha256x[0-9a-f]{64}', '@eng@' + bb.hash_format_id('c' * 64), text, count=1))
    assert pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr == (
        f'Error: {draft}: the eng translation changed since the file was written: write a new file\nNothing saved.\n')
    draft.write_text(re.sub(r'<!-- bb:translate [^>]*-->\n', '', text))
    assert pool.bb('translate', 'money@eng', 'fra', str(draft)).stderr == (
        f'Error: {draft}: no <!-- bb:translate 0x<hash>@lang@0x<mapping> lang --> line: start from the file bb '
        'translate writes\nNothing saved.\n')


def test_a_tree_file_says_how_many_functions_it_holds_and_what_is_already_translated(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 'app.md'

    wrote = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))

    assert wrote.stdout == (f'Wrote {draft} with 3 function(s) to translate. Fill it in, then run the same command '
                            'again to save them.\n')
    text = draft.read_text()
    assert text.startswith(
        '<!-- bb:translate-tree app@eng fra -->\n\nTranslate 3 function(s) from eng into fra. In each section, fill in every\n'
        'name after `->`, then the docstring and the documentation. The first Names line of a section\n'
        "is that function's fra name, and every caller uses it: there are no aliases to fill in.\n"
        'Run the same bb translate --tree command again to save them all. The code does not change.\n\n# ')
    assert text.endswith('\n') and not text.endswith('\n\n')
    assert 'Fill in each name after' not in text and '# Translate ' not in text.split('\n\n# ', 1)[1]
    assert text.count('## Source (eng)') == 3 and text.count('<!-- bb:translate 0xsha256x') == 3

    leaf = tmp_path / 'money.md'
    pool.bb('translate', 'money@eng', 'fra', str(leaf))
    fill(leaf, {'money': 'argent', 'cents': 'centimes'})
    saved_leaf = pool.bb('translate', '--tree', 'money@eng', 'fra', str(leaf))
    assert saved_leaf.returncode == 0, saved_leaf.stderr
    draft.unlink()
    again = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    assert again.stdout == (f'Wrote {draft} with 2 function(s) to translate (1 already in fra). Fill it in, then run '
                            'the same command again to save them.\n')
    assert 'Already in fra, used as they are: money -> argent\n\n# ' in draft.read_text()


def test_a_tree_that_is_all_translated_says_so_and_a_bad_file_lists_every_problem(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 'app.md'
    pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    text = draft.read_text()
    filled = text
    for source, target in {'app': 'appli', 'label': 'appli', 'money': 'argent', 'cents': 'centimes'}.items():
        filled = filled.replace(f'- {source} -> \n', f'- {source} -> {target}\n')
    draft.write_text(filled)

    shared = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))

    assert shared.returncode == 1 and shared.stdout == ''
    assert shared.stderr.splitlines()[0] == f'Error: {draft}: nothing saved; fix these and run the command again:'
    assert "  'appli' is given to app, label" in shared.stderr.splitlines()
    assert sum("is given to two names" in line for line in shared.stderr.splitlines()) == 0
    # A section deleted is named; the others are still read
    kept = filled.replace(f'<!-- bb:translate {hashes["money"]}', '<!-- gone')
    draft.write_text(kept.replace('- label -> appli', '- label -> etiquette'))
    missing = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    assert '  money: no section (write a new file)\n' in missing.stderr
    assert all(not line.startswith('  money: ') or 'no section' in line for line in missing.stderr.splitlines())

    # Everything saved: said once, in the order of the tree; asking again finds nothing to do
    draft.write_text(filled.replace('- label -> appli', '- label -> etiquette'))
    saved = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    assert saved.returncode == 0, saved.stderr
    names = dict(re.findall(r'(\w+) -> (\w+)', saved.stdout.split(': ', 1)[1]))
    assert names == {'app': 'appli', 'money': 'argent', 'label': 'etiquette'}
    assert saved.stdout.startswith('Saved 3 translation(s) into fra: ')
    nothing = pool.bb('translate', '--tree', 'app@eng', 'fra', str(tmp_path / 'new.md'))
    assert nothing.stdout == 'Nothing to translate: app@eng and everything it uses are already in fra.\n'
    assert not (tmp_path / 'new.md').exists()


MARKER = f'<!-- bb:translate {HASH}@eng@{bb.hash_format_id("b" * 64)} fra -->'


def split(*parts):
    return bb.translate_tree_split('\n'.join(parts))


def test_a_tree_file_is_split_at_its_markers_without_the_next_sections_heading_or_blank_lines():
    one, two, three = (f'<!-- bb:translate {bb.hash_format_id(c * 64)}@eng@{bb.hash_format_id("d" * 64)} fra -->' for c in 'abc')

    sections = split('intro', '', '# first', '', one, 'body one', '', '', '# second', '', two, 'body two', '', '# third',
                     three, 'body three', '')

    # blank lines before a heading are kept, the heading and the blank lines between it and its marker are not
    assert sections == {bb.hash_format_id('a' * 64): f'{one}\nbody one\n\n', bb.hash_format_id('b' * 64): f'{two}\nbody two\n',
                        bb.hash_format_id('c' * 64): f'{three}\nbody three\n'}
    # a line that only looks like a heading is kept, and so is a section with nothing after its marker
    assert split(one, 'text', '#notaheading', two, 'last') == {bb.hash_format_id('a' * 64): f'{one}\ntext\n#notaheading', bb.hash_format_id('b' * 64): f'{two}\nlast'}
    assert split(one, 'text', '# heading', two) == {bb.hash_format_id('a' * 64): f'{one}\ntext', bb.hash_format_id('b' * 64): two}
    assert split(one, two) == {bb.hash_format_id('a' * 64): one, bb.hash_format_id('b' * 64): two}
    assert split(one, '', two) == {bb.hash_format_id('a' * 64): one, bb.hash_format_id('b' * 64): two}
    assert split('no marker at all') == {}


@pytest.fixture
def total(mock_bb_dir):
    return _pool_add(SOURCE)


def render(func):
    return bb.translate_render_file(func, 'eng', 'fra')


def parse(func, text):
    return bb.translate_parse_file(text, func, 'eng', 'fra')


def filled(func, names='- total -> somme\n- items -> articles\n- rate -> taux\n', tail=''):
    text = render(func)
    text = re.sub(r'## Names\n\n(- .*\n)+', '## Names\n\n' + names, text)
    return text + tail


def test_a_file_that_is_filled_in_is_read_into_a_mapping(total):
    parsed = parse(total, filled(total).replace('## Docstring (fra)\n\n', '## Docstring (fra)\n\nSomme.\n')
                   .replace('## Documentation (fra)\n\n', '## Documentation (fra)\n\nProse.\n'))

    assert parsed['name_mapping'] == {'_bb_v_0': 'somme', '_bb_v_1': 'articles', '_bb_v_2': 'taux'}
    assert (parsed['alias_mapping'], parsed['docstring'], parsed['markdown']) == ({}, 'Somme.', 'Prose.')
    assert parsed['source_mapping'] == bb.mapping_select(total, 'eng')
    # Names are read as Python reads identifiers
    assert parse(total, filled(total, '- total -> ｓｏｍｍｅ\n- items -> articles\n- rate -> taux\n'))['name_mapping']['_bb_v_0'] == 'somme'


@pytest.mark.parametrize('names, problem', [
    ('- total -> somme\n- items -> articles\n', "Names: 'rate' is missing"),
    ('- total -> somme\n- items -> articles\n- rate -> \n', "Names: 'rate' has no fra name"),
    ('- total -> somme\n- items -> articles\n- rate -> 2x\n', "Names: '2x' is not a valid name\n  Names: 'rate' is missing"),
    ('- total -> somme\n- items -> articles\n- rate -> class\n', "Names: 'class' is not a valid name\n  Names: 'rate' is missing"),
    ('- total -> somme\n- items -> articles\n- rate -> taux\n- extra -> plus\n', "Names: 'extra' is not in the function"),
    ('- total -> somme\n- items -> somme\n- rate -> taux\n', "'somme' is given to two names"),
    ('- total -> somme\n- items -> bb\n- rate -> taux\n', "'bb' would hide a Python built-in or bb"),
    ('- total -> len\n- items -> articles\n- rate -> taux\n', "'len' would hide a Python built-in or bb"),
])
def test_every_name_that_is_missing_or_wrong_is_said_in_the_list_of_problems(total, names, problem):
    with pytest.raises(ValueError) as refused:
        parse(total, filled(total, names))

    assert str(refused.value) == f'the translation is not complete:\n  {problem}'


def test_all_the_problems_of_a_file_come_together_each_name_said_once(total):
    with pytest.raises(ValueError) as refused:
        parse(total, filled(total, '- total -> 1\n- items -> \n'))

    assert str(refused.value).splitlines() == [
        'the translation is not complete:', "  Names: '1' is not a valid name", "  Names: 'items' has no fra name",
        "  Names: 'total' is missing", "  Names: 'rate' is missing"]


def test_a_fenced_block_in_the_text_does_not_end_the_section_it_is_in(total):
    docstring = 'Sum.\n\n```\n## Names\n- total -> hidden\n```\n'
    text = filled(total).replace('## Docstring (fra)\n\n', f'## Docstring (fra)\n\n{docstring}\n')

    parsed = parse(total, text)
    assert parsed['name_mapping']['_bb_v_0'] == 'somme' and '## Names\n- total -> hidden' in parsed['docstring']

    # A fence closed by a longer one of the same kind, then the next section; another kind does not close it
    longer = text.replace('```\n## Names', '```\n## Names').replace('hidden\n```', 'hidden\n`````')
    assert parse(total, longer.replace('Sum.\n', 'Sum.\n'))['docstring'].endswith('`````')
    docs = filled(total).replace('## Docstring (fra)\n\n', '## Docstring (fra)\n\n```\ncode\n`````\n\n') \
        .replace('## Documentation (fra)\n\n', '## Documentation (fra)\n\nDoc.\n')
    assert parse(total, docs)['markdown'] == 'Doc.'
    tilde = filled(total).replace('## Docstring (fra)\n\n', '## Docstring (fra)\n\n```\n~~~\n## Documentation (fra)\nHidden\n```\n\n') \
        .replace('## Documentation (fra)\n\n', '## Documentation (fra)\n\nDoc.\n')
    assert parse(total, tilde)['markdown'] == 'Doc.'


def test_a_function_with_prose_keeps_it_in_the_file(mock_bb_dir):
    prepared = bb.code_prepare_source(SOURCE, 'eng')
    func = bb.code_compute_function_hash(prepared['normalized_code'])
    bb.object_save(func, prepared['normalized_code'])
    mapping = bb.mapping_save(func, 'eng', 'Sum, with tax.', prepared['name_mapping'], {}, markdown='Some prose.\n')
    bb.lineage_save(None, func, 'eng', mapping, 'add')

    text = bb.translate_render_file(func, 'eng', 'fra')

    assert '```\n\nSome prose.\n\n## Names\n' in text
    assert text.startswith('# Translate total from eng into fra\n')


def fill_tree(path, names):
    text = path.read_text()
    for source, target in names.items():
        text = text.replace(f'- {source} -> \n', f'- {source} -> {target}\n')
    path.write_text(text)


def test_a_sense_picked_for_a_name_the_file_does_not_use_is_refused_naming_the_file(tmp_path):
    pool, _ = tree(tmp_path)
    sense = re.search(r'(0xsha256x[0-9a-f]{64})', pool.bb('glossary', 'new', 'inutile@fra', 'a name nobody uses').stdout).group(1)
    single, many = tmp_path / 'm.md', tmp_path / 't.md'
    pool.bb('translate', 'money@eng', 'fra', str(single))
    fill(single, {'money': 'argent', 'cents': 'centimes'})
    pool.bb('translate', '--tree', 'app@eng', 'fra', str(many))
    fill_tree(many, {'app': 'appli', 'label': 'etiquette', 'money': 'argent', 'cents': 'centimes'})

    for file, command in ((single, ('translate', 'money@eng', 'fra')), (many, ('translate', '--tree', 'app@eng', 'fra'))):
        done = pool.bb(*command, str(file), f'--term=inutile={bb.hash_short(sense, 12)}')
        assert (done.returncode, done.stdout) == (1, '')
        assert done.stderr == f'Error: --term=inutile: nothing in {file} has that name. Nothing saved.\n'
    assert pool.bb('search', 'resolve', 'argent@fra').returncode == 1  # nothing was saved


def test_a_tree_file_names_each_problem_after_the_function_it_is_in_and_saves_nothing(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 't.md'
    pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    fill_tree(draft, {'app': 'appli', 'label': 'etiquette', 'money': 'argent'})  # no name for cents anywhere

    done = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))

    assert done.returncode == 1 and done.stdout == ''
    assert done.stderr.splitlines()[0] == f'Error: {draft}: nothing saved; fix these and run the command again:'
    assert sorted(done.stderr.splitlines()[1:]) == [
        "  app: Names: 'cents' has no fra name", "  label: Names: 'cents' has no fra name",
        "  money: Names: 'cents' has no fra name"]
    assert 'the translation is not complete' not in done.stderr
    assert pool.bb('search', 'resolve', 'appli@fra').returncode == 1


def test_a_tree_section_gets_the_names_the_other_sections_gave_to_what_it_uses(tmp_path):
    pool, hashes = tree(tmp_path)
    draft = tmp_path / 't.md'
    pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft))
    fill_tree(draft, {'app': 'appli', 'label': 'etiquette', 'money': 'argent', 'cents': 'centimes'})

    done = pool.bb('translate', '--tree', 'app@eng', 'fra', str(draft), '--comment=tree')

    assert done.returncode == 0, done.stderr
    assert 'etiquette(centimes)' in pool.bb('show', 'appli@fra').stdout
    shown = pool.bb('show', 'etiquette@fra').stdout
    assert "argent = bb.resolve('argent')" in shown and 'def etiquette(centimes):' in shown
    history = pool.bb('history', 'etiquette@fra').stdout
    assert '    tree\n' in history


def answered(pool, answers, *args):
    """bb translate without a file, its questions answered from a pipe (no terminal)."""
    import subprocess
    import sys

    from tests.test_import_by_name import BB
    return subprocess.run([sys.executable, str(BB), 'translate', *args], input=answers, capture_output=True, text=True,
                          env=pool.env)


def test_translating_by_answers_asks_for_a_comment_only_at_a_terminal_and_takes_the_one_given(tmp_path):
    from tests.test_import_by_name import Pool
    pool = Pool(tmp_path)
    assert pool.add('double', 'def double(n):\n    """Twice n."""\n    return n * 2\n').returncode == 0

    # No terminal: the names and the docstring are read, and what follows them is not taken for a comment
    done = answered(pool, 'doubler\nm\nDeux fois m.\nnot a comment\n', 'double@eng', 'fra')

    assert done.returncode == 0, done.stderr
    assert 'Optional comment' not in done.stdout + done.stderr
    history = pool.bb('history', 'doubler@fra').stdout
    assert 'Translate: doubler@fra' in history and 'not a comment' not in history

    given = answered(pool, 'verdoppeln\nm\nZweimal m.\n', 'double@eng', 'deu', '--comment=for Berlin')

    assert given.returncode == 0, given.stderr
    assert '    for Berlin\n' in pool.bb('history', 'verdoppeln@deu').stdout
