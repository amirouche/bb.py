"""bb history: each kind of record as it is printed, and the views of one record."""
import json
import re

import pytest

import bb
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _become, _pool_add, needs_ssh_keygen
from tests.conftest import LEAF

DATE = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ')
RULE = '=' * 80
LEAF_TWO = 'def leaf(n):\n    """Leaf two.\n\n    More."""\n    return n + 2\n'


def history(pool, *args, normalize=True):
    done = pool.bb('history', *args)
    assert done.returncode == 0 and done.stderr == '', done.stderr
    return DATE.sub('DATE', done.stdout) if normalize else done.stdout


def ids(text, label, following=None):
    pattern = rf'^{label}: (0xsha256x\w+)\n' + (following or '')
    return re.findall(pattern, text, re.M)


@pytest.fixture
def pool(tmp_path):
    made = Pool(tmp_path)
    assert made.bb('whoami', 'name', 'Ada').returncode == 0
    assert made.bb('whoami', 'email', 'ada@example.org').returncode == 0
    return made


def test_every_kind_of_record_is_printed_with_its_fields(pool):
    leaf = hash_of(pool.edit('leaf', LEAF))
    mapping = ids(history(pool), 'Mapping', 'Of')[0]
    assert pool.bb('worklog', 'new', f'{leaf}@eng@{mapping}', '--message=note one').returncode == 0
    sense = pool.bb('glossary', 'new', 'amount@eng', 'A sum of money').stdout.split('Sense: ')[1].split()[0]

    text = history(pool)

    [step] = ids(text, 'Step')
    [message] = ids(text, 'Message')
    worklog = re.search(r'^Worklog: (\S+)', text, re.M).group(1)
    assert text.startswith(f'Pool History (1 functions, 1 lineage step, 1 worklogs, 1 mapping, 1 sense, 1 message)\n{RULE}\n\n')
    for record in (
        f'Sense: {sense}\nMeaning: amount@eng: A sum of money\nDate: DATE\n',
        f'Message: {message}\nOf: worklog {worklog} (eng)\nDate: DATE\n',
        f'Hash: {leaf}\nNames: leaf@eng\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n',
        f'Step: {step}\nAdd: leaf@eng {leaf}\nMapping: {mapping}\nDate: DATE\nAuthor: Ada <ada@example.org>\n\n    change\n',
        f'Mapping: {mapping}\nOf: leaf@eng {leaf}\nDate: DATE\n',
        f'Worklog: {worklog}\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n'
        f'Attached: {leaf}@eng@{mapping}\n\n    note one\n',
    ):
        assert f'\n{record}\n' in text, record


def test_records_are_listed_newest_first_and_each_view_keeps_only_what_it_concerns(pool):
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF_TWO))
    text = history(pool)
    [newer] = re.findall(r'^Step: (0xsha256x\w+)\nEdit: ', text, re.M)
    [older] = re.findall(r'^Step: (0xsha256x\w+)\nAdd: ', text, re.M)

    by_name = history(pool, 'leaf@eng')
    assert by_name.startswith(f'History of leaf@eng (2 functions, 2 lineage steps, 0 worklogs, 2 mappings)\n{RULE}\n\n')
    assert history(pool, 'leaf').startswith('History of leaf (2 functions, 2 lineage steps, 0 worklogs, 2 mappings)\n')
    one_function = history(pool, f'{two}')
    assert one_function.startswith(f'History of {two} (1 functions, 1 lineage step, 0 worklogs, 1 mapping)\n')
    assert f'Step: {newer}\nEdit: leaf@eng {two}\nFrom: leaf@eng {one}\n' in one_function
    assert f'Step: {older}' not in one_function and f'Hash: {one}' not in one_function
    one_step = history(pool, f'{older}')
    assert one_step.startswith(f'History of {older} (0 functions, 1 lineage step, 0 worklogs, 1 mapping)\n')
    assert 'Hash: 0x' not in one_step and f'Add: leaf@eng {one}' in one_step
    for missing, said in (('nothing@eng', 'No history for nothing@eng'),
                          (bb.hash_format_id('ab' * 32), 'No function, step, message, snapshot, mapping or review matches ' + bb.hash_format_id('ab' * 32))):
        done = pool.bb('history', missing)
        assert (done.returncode, done.stdout, done.stderr) == (1, '', f'Error: {said}\n')


def test_a_worklog_message_is_shown_with_its_worklog_and_a_sense_with_its_meaning(pool):
    leaf = hash_of(pool.edit('leaf', LEAF))
    mapping = ids(history(pool), 'Mapping', 'Of')[0]
    assert pool.bb('worklog', 'new', f'{leaf}@eng@{mapping}', '--message=note one').returncode == 0
    sense = pool.bb('glossary', 'new', 'amount@eng', 'A sum of money').stdout.split('Sense: ')[1].split()[0]
    text = history(pool)
    [message] = ids(text, 'Message')
    worklog = re.search(r'^Worklog: (\S+)', text, re.M).group(1)

    shown_raw = history(pool, f'{message}', normalize=False)
    shown = DATE.sub('DATE', shown_raw)

    header = f'History of {message} (0 functions, 1 worklogs, 1 message)\n{RULE}\n\n'
    message_entry = f'Message: {message}\nOf: worklog {worklog} (eng)\nDate: DATE\n\n'
    worklog_entry = (f'Worklog: {worklog}\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n'
                     f'Attached: {leaf}@eng@{mapping}\n\n    note one\n\n')
    message_date = re.search(rf'^Message: {re.escape(message)}\nOf: [^\n]+\nDate: ({DATE.pattern})$',
                             shown_raw, re.M).group(1)
    worklog_date = re.search(rf'^Worklog: {re.escape(worklog)}\nDate: ({DATE.pattern})$', shown_raw, re.M).group(1)
    # Use the real dates: equal timestamps are tie-broken by the type-tagged ids.
    entries = sorted(((message_date, message, message_entry), (worklog_date, worklog, worklog_entry)),
                     key=lambda entry: entry[:2], reverse=True)
    assert shown == header + ''.join(entry[2] for entry in entries)
    assert history(pool, f'{sense}') == f'Sense: {sense}\nMeaning: amount@eng: A sum of money\nDate: DATE\n'
    by_name = history(pool, 'leaf')
    assert f'Message: {message}' in by_name and f'Worklog: {worklog}' in by_name
    assert 'Sense: 0x' not in by_name


def test_a_mapping_is_shown_with_its_function_name_comment_docstring_and_the_steps_using_it(pool):
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF_TWO))
    text = history(pool)
    newer_mapping, older_mapping = ids(text, 'Mapping', 'Of')[0], ids(text, 'Mapping', 'Of')[1]
    steps = {s: re.search(rf'^Step: {s}\n(\w+): ', text, re.M).group(1) for s in ids(text, 'Step')}
    [edit_step] = [s for s, kind in steps.items() if kind == 'Edit']
    [add_step] = [s for s, kind in steps.items() if kind == 'Add']
    [mapping_of_two] = [m for m in (newer_mapping, older_mapping)
                        if f'Mapping: {m}\nOf: leaf@eng {two}' in text]

    shown = history(pool, f'{mapping_of_two}')

    assert shown == (f'Mapping: {mapping_of_two}\nFunction: {two}\nName: leaf@eng\nDate: DATE\nComment:\n    change\n'
                     f'Docstring:\n    Leaf two.\n\n    More.\nSteps:\n'
                     f'    current  {edit_step}  edit leaf@eng  DATE  Ada <ada@example.org>\n')
    older = history(pool, f'{older_mapping if older_mapping != mapping_of_two else newer_mapping}')
    assert older.startswith('Mapping: 0xsha256x') and f'Function: {one}\n' in older
    assert f'    current  {add_step}' not in older and f'    earlier  {add_step}  add leaf@eng' in older


def test_a_mapping_no_step_uses_says_so_and_one_that_is_altered_says_invalid(mock_bb_dir, capsys):
    func = _pool_add(LEAF)
    orphan = bb.mapping_save(func, 'eng', 'Again.', {'_bb_v_0': 'again', '_bb_v_1': 'n'}, {})
    capsys.readouterr()

    bb.command_history(f'{orphan}')

    shown = DATE.sub('DATE', capsys.readouterr().out)
    assert shown == (f'Mapping: {orphan}\nFunction: {func}\nName: again@eng\nDate: DATE\nDocstring:\n    Again.\n'
                     'Steps: none\n')

    path = bb.storage_mapping_path(func, 'eng', orphan)
    data = json.loads(path.read_text(encoding='utf-8'))
    data['docstring'] = 'Tampered.'
    path.write_text(json.dumps(data), encoding='utf-8')
    bb.storage_cache_clear()
    bb.command_history(f'{orphan}')
    assert DATE.sub('DATE', capsys.readouterr().out) == (
        f'Mapping: {orphan}\nFunction: {func}\nName: again@eng\nDate: DATE\n'
        'Signed: INVALID (altered, or not signed by the key it names)\nDocstring:\n    Tampered.\nSteps: none\n')


@needs_ssh_keygen
def test_a_review_is_printed_with_who_signed_it_and_one_that_is_not_readable_says_so(mock_bb_dir, monkeypatch, tmp_path, capsys):
    func = _pool_add(LEAF)
    _become(monkeypatch, tmp_path, 'alice')
    path = bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)
    review_id = bb.storage_id_from_path(path)
    capsys.readouterr()

    bb.command_history()

    text = DATE.sub('DATE', capsys.readouterr().out)
    assert (f'\nReview: {review_id}\nOf: {func}\n'
            f'current   trusted  approve  alice <alice@example.org>  DATE  fine\n'
            f'    id: {review_id}\n    acknowledged: correctness, performance, readability, security\nDate: DATE\n\n') in text
    path.write_text('not json', encoding='utf-8')
    bb.storage_cache_clear()
    bb.command_history()
    assert 'Signed: INVALID (not a readable review)' in capsys.readouterr().out
