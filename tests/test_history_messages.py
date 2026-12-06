"""bb history: each kind of record as it is printed, and the views of one record."""
import json
import re

import pytest

import bb
from tests.test_import_by_name import Pool, hash_of
from tests.test_internals import _become, _pool_add, needs_ssh_keygen
from tests.test_refactor_output import LEAF

DATE = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ')
RULE = '=' * 80
LEAF_TWO = 'def leaf(n):\n    """Leaf two.\n\n    More."""\n    return n + 2\n'


def history(pool, *args):
    done = pool.bb('history', *args)
    assert done.returncode == 0 and done.stderr == '', done.stderr
    return DATE.sub('DATE', done.stdout)


def ids(text, label, following=None):
    pattern = rf'^{label}: 0x(\w+)\n' + (following or '')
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
    assert pool.bb('worklog', 'new', f'0x{leaf}@eng@0x{mapping}', '--message=note one').returncode == 0
    sense = pool.bb('glossary', 'new', 'amount@eng', 'A sum of money').stdout.split('Sense: 0x')[1].split()[0]

    text = history(pool)

    [step] = ids(text, 'Step')
    [message] = ids(text, 'Message')
    worklog = re.search(r'^Worklog: (\S+)', text, re.M).group(1)
    assert text.startswith(f'Pool History (1 functions, 1 lineage step, 1 worklogs, 1 mapping, 1 sense, 1 message)\n{RULE}\n\n')
    for record in (
        f'Sense: 0x{sense}\nMeaning: amount@eng: A sum of money\nDate: DATE\n',
        f'Message: 0x{message}\nOf: worklog {worklog} (eng)\nDate: DATE\n',
        f'Hash: 0x{leaf}\nNames: leaf@eng\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n',
        f'Step: 0x{step}\nAdd: leaf@eng 0x{leaf}\nMapping: 0x{mapping}\nDate: DATE\nAuthor: Ada <ada@example.org>\n\n    change\n',
        f'Mapping: 0x{mapping}\nOf: leaf@eng 0x{leaf}\nDate: DATE\n',
        f'Worklog: {worklog}\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n'
        f'Attached: 0x{leaf}@eng@0x{mapping}\n\n    note one\n',
    ):
        assert f'\n{record}\n' in text, record


def test_records_are_listed_newest_first_and_each_view_keeps_only_what_it_concerns(pool):
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF_TWO))
    text = history(pool)
    [newer] = re.findall(r'^Step: 0x(\w+)\nEdit: ', text, re.M)
    [older] = re.findall(r'^Step: 0x(\w+)\nAdd: ', text, re.M)

    by_name = history(pool, 'leaf@eng')
    assert by_name.startswith(f'History of leaf@eng (2 functions, 2 lineage steps, 0 worklogs, 2 mappings)\n{RULE}\n\n')
    assert history(pool, 'leaf').startswith('History of leaf (2 functions, 2 lineage steps, 0 worklogs, 2 mappings)\n')
    one_function = history(pool, f'0x{two}')
    assert one_function.startswith(f'History of 0x{two} (1 functions, 1 lineage step, 0 worklogs, 1 mapping)\n')
    assert f'Step: 0x{newer}\nEdit: leaf@eng 0x{two}\nFrom: leaf@eng 0x{one}\n' in one_function
    assert f'Step: 0x{older}' not in one_function and f'Hash: 0x{one}' not in one_function
    one_step = history(pool, f'0x{older}')
    assert one_step.startswith(f'History of 0x{older} (0 functions, 1 lineage step, 0 worklogs, 1 mapping)\n')
    assert 'Hash: 0x' not in one_step and f'Add: leaf@eng 0x{one}' in one_step
    for missing, said in (('nothing@eng', 'No history for nothing@eng'),
                          ('0x' + 'ab' * 32, 'No function, step, message, snapshot, mapping or review matches 0x' + 'ab' * 32)):
        done = pool.bb('history', missing)
        assert (done.returncode, done.stdout, done.stderr) == (1, '', f'Error: {said}\n')


def test_a_worklog_message_is_shown_with_its_worklog_and_a_sense_with_its_meaning(pool):
    leaf = hash_of(pool.edit('leaf', LEAF))
    mapping = ids(history(pool), 'Mapping', 'Of')[0]
    assert pool.bb('worklog', 'new', f'0x{leaf}@eng@0x{mapping}', '--message=note one').returncode == 0
    sense = pool.bb('glossary', 'new', 'amount@eng', 'A sum of money').stdout.split('Sense: 0x')[1].split()[0]
    text = history(pool)
    [message] = ids(text, 'Message')
    worklog = re.search(r'^Worklog: (\S+)', text, re.M).group(1)

    shown = history(pool, f'0x{message}')

    assert shown == (f'History of 0x{message} (0 functions, 1 worklogs, 1 message)\n{RULE}\n\n'
                     f'Message: 0x{message}\nOf: worklog {worklog} (eng)\nDate: DATE\n\n'
                     f'Worklog: {worklog}\nDate: DATE\nAuthor: Ada <ada@example.org>\nLanguages: eng\n'
                     f'Attached: 0x{leaf}@eng@0x{mapping}\n\n    note one\n\n')
    assert history(pool, f'0x{sense}') == f'Sense: 0x{sense}\nMeaning: amount@eng: A sum of money\nDate: DATE\n'
    by_name = history(pool, 'leaf')
    assert f'Message: 0x{message}' in by_name and f'Worklog: {worklog}' in by_name
    assert 'Sense: 0x' not in by_name


def test_a_mapping_is_shown_with_its_function_name_comment_docstring_and_the_steps_using_it(pool):
    one = hash_of(pool.edit('leaf', LEAF))
    two = hash_of(pool.edit('leaf', LEAF_TWO))
    text = history(pool)
    newer_mapping, older_mapping = ids(text, 'Mapping', 'Of')[0], ids(text, 'Mapping', 'Of')[1]
    steps = {s: re.search(rf'^Step: 0x{s}\n(\w+): ', text, re.M).group(1) for s in ids(text, 'Step')}
    [edit_step] = [s for s, kind in steps.items() if kind == 'Edit']
    [add_step] = [s for s, kind in steps.items() if kind == 'Add']
    [mapping_of_two] = [m for m in (newer_mapping, older_mapping)
                        if f'Mapping: 0x{m}\nOf: leaf@eng 0x{two}' in text]

    shown = history(pool, f'0x{mapping_of_two}')

    assert shown == (f'Mapping: 0x{mapping_of_two}\nFunction: 0x{two}\nName: leaf@eng\nDate: DATE\nComment:\n    change\n'
                     f'Docstring:\n    Leaf two.\n\n    More.\nSteps:\n'
                     f'    current  0x{edit_step}  edit leaf@eng  DATE  Ada <ada@example.org>\n')
    older = history(pool, f'0x{older_mapping if older_mapping != mapping_of_two else newer_mapping}')
    assert older.startswith('Mapping: 0x') and f'Function: 0x{one}\n' in older
    assert f'    current  0x{add_step}' not in older and f'    earlier  0x{add_step}  add leaf@eng' in older


def test_a_mapping_no_step_uses_says_so_and_one_that_is_altered_says_invalid(mock_bb_dir, capsys):
    func = _pool_add(LEAF)
    orphan = bb.mapping_save(func, 'eng', 'Again.', {'_bb_v_0': 'again', '_bb_v_1': 'n'}, {})
    capsys.readouterr()

    bb.command_history(f'0x{orphan}')

    shown = DATE.sub('DATE', capsys.readouterr().out)
    assert shown == (f'Mapping: 0x{orphan}\nFunction: 0x{func}\nName: again@eng\nDate: DATE\nDocstring:\n    Again.\n'
                     'Steps: none\n')

    [path] = [p for p in (bb.storage_mapping_directory(func) / 'eng').glob(f'{orphan}.json')]
    data = json.loads(path.read_text(encoding='utf-8'))
    data['docstring'] = 'Tampered.'
    path.write_text(json.dumps(data), encoding='utf-8')
    bb.storage_cache_clear()
    bb.command_history(f'0x{orphan}')
    assert DATE.sub('DATE', capsys.readouterr().out) == (
        f'Mapping: 0x{orphan}\nFunction: 0x{func}\nName: again@eng\nDate: DATE\n'
        'Signed: INVALID (altered, or not signed by the key it names)\nDocstring:\n    Tampered.\nSteps: none\n')


@needs_ssh_keygen
def test_a_review_is_printed_with_who_signed_it_and_one_that_is_not_readable_says_so(mock_bb_dir, monkeypatch, tmp_path, capsys):
    func = _pool_add(LEAF)
    _become(monkeypatch, tmp_path, 'alice')
    path = bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)
    capsys.readouterr()

    bb.command_history()

    text = DATE.sub('DATE', capsys.readouterr().out)
    assert (f'\nReview: 0x{path.stem}\nOf: 0x{func}\n'
            f'current   trusted  approve  alice <alice@example.org>  DATE  fine\n'
            f'    id: 0x{path.stem}\n    acknowledged: correctness, readability, security\nDate: DATE\n\n') in text
    path.write_text('not json', encoding='utf-8')
    bb.storage_cache_clear()
    bb.command_history()
    assert 'Signed: INVALID (not a readable review)' in capsys.readouterr().out
