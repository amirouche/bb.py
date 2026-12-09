"""bb scratchpad: several functions in one file, written when missing, saved when present."""
import bb
from tests.test_import_by_name import Pool

MONEY = 'def money(cents):\n    """Cents as dollars."""\n    return f"${cents / 100:.2f}"\n'
LABEL = 'import bb\nmoney = bb.resolve("money")\n\n\ndef label(cents):\n    """A price label."""\n    return "Price: " + money(cents)\n'
BADGE = 'def badge(text):\n    """A badge."""\n    return "[" + text + "]"\n'


def latest(pool, name):
    return pool.bb('search', 'resolve', f'{name}@eng', '--hash').stdout.split()


def test_write_then_save_unchanged_then_edit_two_of_three(tmp_path):
    pool = Pool(tmp_path)
    for name, code in (('money', MONEY), ('label', LABEL), ('badge', BADGE)):
        pool.edit(name, code)
    pad = tmp_path / 'pad.md'
    written = pool.bb('scratchpad', 'money@eng', 'label@eng', 'badge@eng', str(pad))
    assert 'Wrote' in written.stdout and [ln for ln in pad.read_text().split('\n') if ln.startswith('# ')] == \
        ['# money', '# label', '# badge']
    again = pool.bb('scratchpad', 'money@eng', 'label@eng', 'badge@eng', str(pad), '--comment=same')
    assert 'saved nothing; unchanged money, label, badge' in again.stdout
    before = latest(pool, 'badge')
    text = pad.read_text().replace("cents / 100:.2f", "cents / 100:.1f").replace("'Price: '", "'Cost: '")
    pad.write_text(text)
    saved = pool.bb('scratchpad', 'money@eng', 'label@eng', 'badge@eng', str(pad), '--comment=two')
    assert saved.returncode == 0, saved.stderr
    assert 'saved money, label; unchanged badge' in saved.stdout
    assert latest(pool, 'badge') == before
    # label was saved after money and uses its new version
    assert f"Imports: money -> {bb.hash_short(latest(pool, 'money')[0], 12)}" in saved.stdout
    assert 'No checks.' not in saved.stdout


def test_a_new_function_in_the_file_is_saved_before_what_uses_it(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# label\n\n## Implementation\n\n```python def\n{LABEL}```\n\n'
                   f'# money\n\n## Implementation\n\n```python def\n{MONEY}```\n')
    saved = pool.bb('scratchpad', 'label@eng', str(pad), '--comment=new')
    assert saved.returncode == 0, saved.stderr
    assert saved.stdout.index('── money') < saved.stdout.index('── label')
    assert latest(pool, 'money') and latest(pool, 'label')
    assert 'bb:parent' in pad.read_text()  # rewritten in stored form, ready for the next edit


def test_a_stale_section_stops_the_save_and_keeps_the_rest_as_written(tmp_path):
    pool = Pool(tmp_path)
    for name, code in (('money', MONEY), ('label', LABEL), ('badge', BADGE)):
        pool.edit(name, code)
    pad = tmp_path / 'pad.md'
    pool.bb('scratchpad', 'badge@eng', 'money@eng', 'label@eng', str(pad))
    pool.edit('label', LABEL.replace('Price', 'Total'))  # label changes after the scratchpad was written
    pad.write_text(pad.read_text().replace("'[' + text", "'<' + text").replace("'Price: '", "'Due: '"))
    result = pool.bb('scratchpad', 'badge@eng', 'money@eng', 'label@eng', str(pad), '--comment=try')
    assert result.returncode == 1
    assert 'Stopped at label: saved badge; unchanged money' in result.stderr
    assert "'Due: '" in pad.read_text()  # the refused section keeps the text written


def test_a_check_without_assert_is_refused(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    check = ('\n## Checks\n\n### check_money\n\n```python def\ndef check_money(money):\n'
             '    """Two decimals."""\n    return money(150) == "$1.50"\n```\n')
    pad.write_text(f'# money\n\n## Implementation\n\n```python def\n{MONEY}```\n{check}')
    result = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=try')
    assert result.returncode == 1
    assert "check 'check_money' has no assert" in result.stderr
    assert not latest(pool, 'money')


def test_a_failing_check_stops_and_names_the_section(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    check = ('\n## Checks\n\n### check_money\n\n```python def\ndef check_money(money):\n'
             '    """Two decimals."""\n    assert money(150) == "$1.5"\n```\n')
    pad.write_text(f'# money\n\n## Implementation\n\n```python def\n{MONEY}```\n{check}\n'
                   f'# badge\n\n## Implementation\n\n```python def\n{BADGE}```\n')
    result = pool.bb('scratchpad', 'money@eng', 'badge@eng', str(pad), '--comment=try')
    assert result.returncode == 1 and 'Stopped at money' in result.stderr
    assert "FAIL check_money: assertion failed: money(150) == '$1.5' ('$1.50' == '$1.5')" in result.stdout
    assert not latest(pool, 'badge')  # not tried
    # The reason is the failing check: no "unchanged" line contradicts it
    assert 'unchanged' not in result.stderr and 'Not saved: fix' not in result.stderr
    assert 'Stopped at money: saved nothing; not tried: badge.' in result.stderr


def test_a_removed_section_is_not_saved_and_languages_cannot_mix(tmp_path):
    pool = Pool(tmp_path)
    for name, code in (('money', MONEY), ('badge', BADGE)):
        pool.edit(name, code)
    pad = tmp_path / 'pad.md'
    pool.bb('scratchpad', 'money@eng', 'badge@eng', str(pad))
    text = pad.read_text()
    pad.write_text(text[:text.index('# badge')].replace(':.2f', ':.3f'))
    saved = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=one')
    assert 'saved money' in saved.stdout and latest(pool, 'badge')
    mixed = pool.bb('scratchpad', 'money@eng', 'badge@fra', str(tmp_path / 'x.md'))
    assert mixed.returncode == 1 and 'one language per scratchpad' in mixed.stderr


def test_tree_opens_a_function_and_all_it_uses_and_one_section_is_an_edit_file(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('money', MONEY)
    pool.edit('label', LABEL)
    pad = tmp_path / 'tree.md'
    pool.bb('scratchpad', '--tree=label@eng', str(pad))
    assert [ln for ln in pad.read_text().split('\n') if ln.startswith('# ')] == ['# label', '# money']
    one = tmp_path / 'one.md'
    edit = tmp_path / 'edit.md'
    pool.bb('scratchpad', 'money@eng', str(one))
    pool.bb('edit', 'money@eng', str(edit))
    assert one.read_text() == edit.read_text()


def test_saving_an_existing_scratchpad_needs_no_names(tmp_path):
    pool = Pool(tmp_path)
    pool.bb('whoami', 'language', 'eng')
    pool.edit('money', MONEY)
    pad = tmp_path / 'pad.md'
    pool.bb('scratchpad', 'money@eng', str(pad))
    pad.write_text(pad.read_text().replace(':.2f', ':.3f'))
    saved = pool.bb('scratchpad', str(pad), '--comment=no names')
    assert saved.returncode == 0 and 'saved money' in saved.stdout, saved.stderr


def test_a_section_that_is_only_a_code_block_is_its_implementation(tmp_path):
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# money\n\n```python def\n{MONEY}```\n\n# badge\n\n```python def\n{BADGE}```\n')
    saved = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=bare')
    assert saved.returncode == 0, saved.stderr
    assert latest(pool, 'money') and latest(pool, 'badge')
    assert '## Implementation' in pad.read_text()  # rewritten in the full form


def test_update_brings_the_root_up_to_date_after_the_save(tmp_path):
    pool = Pool(tmp_path)
    app = 'import bb\nlabel = bb.resolve("label")\n\n\ndef app(cents):\n    """The app."""\n    return label(cents)\n'
    for name, code in (('money', MONEY), ('label', LABEL), ('app', app)):
        pool.edit(name, code)
    pad = tmp_path / 'pad.md'
    pool.bb('scratchpad', 'money@eng', str(pad))
    pad.write_text(pad.read_text().replace(':.2f', ':.1f'))
    saved = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=one decimal')
    assert saved.returncode == 0, saved.stderr
    saved = pool.bb('update', 'app@eng', '--comment=one decimal')
    assert saved.returncode == 0, saved.stderr
    assert 'Updated 2 function(s)' in saved.stdout
    assert 'nothing outdated' in pool.bb('search', 'query', '--outdated').stdout


CHECKED = ('# money\n\n## Implementation\n\n```python def\n' + MONEY + '```\n\n## Checks\n\n### check_money\n\n'
           '```python def\ndef check_money(money):\n    """Two decimals."""\n    assert money(150) == "$1.50"\n```\n')


def test_a_check_is_written_under_its_function_only(tmp_path):
    pool = Pool(tmp_path)
    first = tmp_path / 'first.md'
    first.write_text(CHECKED)
    assert pool.bb('scratchpad', 'money@eng', str(first), '--comment=checked').returncode == 0
    pad = tmp_path / 'pad.md'
    written = pool.bb('scratchpad', 'money@eng', 'check_money@eng', str(pad))
    assert 'check_money are checks of functions in the file' in written.stdout
    assert '\n# check_money\n' not in pad.read_text() and '### check_money' in pad.read_text()


def test_a_check_also_written_as_its_own_section_is_saved_once(tmp_path):
    pool = Pool(tmp_path)
    first = tmp_path / 'first.md'
    first.write_text(CHECKED)
    assert pool.bb('scratchpad', 'money@eng', str(first), '--comment=checked').returncode == 0
    # A writer adds the check as a section of its own too, the same text: saved once, the copy dropped
    pad = tmp_path / 'pad.md'
    pool.bb('scratchpad', 'money@eng', str(pad))
    copy = pad.read_text().split('### check_money')[1].split('```python def')[1].split('```')[0]
    pad.write_text(pad.read_text().replace('Cents as dollars', 'Cents shown as dollars')
                   + f'\n# check_money\n\n## Implementation\n\n```python def{copy}```\n')
    saved = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=doc')
    assert saved.returncode == 0, saved.stderr
    assert 'their own sections are dropped' in saved.stdout and '\n# check_money\n' not in pad.read_text()
    # Two copies that differ are refused before anything is saved
    pad.write_text(pad.read_text().replace('Cents shown as dollars', 'Cents in dollars')
                   + '\n# check_money\n\n## Implementation\n\n```python def\ndef check_money(money):\n'
                   '    """Other."""\n    assert money(1) == "$0.01"\n```\n')
    refused = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=two copies')
    assert refused.returncode == 1 and 'the two differ' in refused.stderr
    assert 'Cents shown as dollars' in pool.bb('show', 'money@eng').stdout  # nothing saved


CLASHES = {
    'two imports': 'from os import path\nfrom sys import path\n\n\ndef where():\n    """W."""\n    return path\n',
    'import and function': 'import json\n\n\ndef json():\n    """J."""\n    return 1\n',
    'import and pool function': 'import bb\nimport helper\nhelper = bb.resolve("helper")\n\n\ndef user():\n'
                                '    """U."""\n    return helper()\n',
    'import as': 'import os\nimport sys as os\n\n\ndef where():\n    """W."""\n    return os\n',
}


def test_a_function_whose_top_level_binds_a_name_twice_is_refused(tmp_path):
    """Imports are stored sorted: of two that bind one name, the one that wins could change"""
    from tests.test_import_by_name import Pool
    pool = Pool(tmp_path)
    assert pool.add('helper', 'def helper():\n    """H."""\n    return 1\n').returncode == 0
    for name, source in CLASHES.items():
        refused = pool.add(name.replace(' ', '_'), source)
        assert refused.returncode == 1 and 'binds a name to two things' in refused.stderr, (name, refused.stderr)
        assert 'Hash:' not in refused.stdout
    assert '`from os import path` and `from sys import path`' in pool.add('again', CLASHES['two imports']).stderr
    # The same thing twice is no clash: one module, whatever submodules are named
    fine = pool.add('fine', 'import os\nimport os.path\nimport json\nimport json\nfrom os import path\n\n\n'
                            'def fine():\n    """F."""\n    return os, json, path\n')
    assert fine.returncode == 0, fine.stderr


def section(name, code, check=''):
    return f'# {name}\n\n## Implementation\n\n```python def\n{code}```\n' + check


def test_a_scratchpad_whose_sections_give_a_name_two_meanings_is_refused(tmp_path):
    """The file reads as one text: a top-level name means one thing in every section"""
    pool = Pool(tmp_path)
    pad = tmp_path / 'pad.md'
    here = 'from os import path\n\n\ndef here():\n    """H."""\n    return path.sep\n'
    there = 'from sys import path\n\n\ndef there():\n    """T."""\n    return path[0]\n'
    pad.write_text(section('here', here) + '\n' + section('there', there))
    refused = pool.bb('scratchpad', 'here@eng', str(pad), '--comment=new')
    assert refused.returncode == 1, refused.stdout
    assert 'path means 2 things: `from os import path` (section here), `from sys import path` (section there)' \
        in refused.stderr
    assert not latest(pool, 'here') and not latest(pool, 'there')  # nothing saved, not even the first
    # --preview says so without refusing to show
    shown = pool.bb('scratchpad', 'here@eng', str(pad), '--preview')
    assert shown.returncode == 0 and 'Not ready: path means 2 things' in shown.stderr

    # An import under the name of a function of the file, or of a pool name another section uses
    pad.write_text(section('money', MONEY) + '\n' + section('label', LABEL) + '\n'
                   + section('rich', 'import money\n\n\ndef rich():\n    """R."""\n    return money\n'))
    refused = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=new')
    assert refused.returncode == 1 and 'money means' in refused.stderr and '`import money` (section rich)' in refused.stderr
    assert not latest(pool, 'money')

    # A check's imports count too
    check = ('\n## Checks\n\n### here_is_a_separator\n\n```python def\nfrom sys import path\n\n\n'
             'def here_is_a_separator(here):\n    """It is one character."""\n    assert len(here()) == 1 and path\n```\n')
    pad.write_text(section('here', here, check))
    refused = pool.bb('scratchpad', 'here@eng', str(pad), '--comment=new')
    assert refused.returncode == 1 and '(section here, check here_is_a_separator)' in refused.stderr

    # The same import everywhere, and a function used from the pool by its neighbours, are one meaning each
    both = 'import os\n\n\ndef {0}():\n    """D."""\n    return os.sep\n'
    pad.write_text(section('money', MONEY) + '\n' + section('label', LABEL) + '\n'
                   + section('one', both.format('one')) + '\n' + section('two', both.format('two')))
    saved = pool.bb('scratchpad', 'money@eng', str(pad), '--comment=new')
    assert saved.returncode == 0, saved.stderr
    assert 'saved money, label, one, two' in saved.stdout
