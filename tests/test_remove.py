"""bb remove: a name ends with a 'remove' step, nothing is deleted, and what follows it stands in the way."""
import io
import json
from contextlib import redirect_stderr

import pytest

import bb
from tests.conftest import LEAF, user
from tests.test_edit_file import fork, set_code
from tests.test_import_by_name import Pool, hash_of

DOUBLE = 'def double(n):\n    """Twice n."""\n    return n * 2\n'
DOUBLE_FRA = 'def doubler(n):\n    """Deux fois n."""\n    return n * 2\n'
WHO = 'Ada <ada@example.org>'


def pool_with_two_languages(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))
    french = tmp_path / 'doubler_fra.py'
    french.write_text(DOUBLE_FRA)
    assert pool.bb('add', f'{french}@fra').returncode == 0
    return pool, func


def ada(tmp_path):
    pool = Pool(tmp_path)
    assert pool.bb('whoami', 'name', 'Ada').returncode == 0
    assert pool.bb('whoami', 'email', 'ada@example.org').returncode == 0
    return pool


def files(tmp_path):
    """Every file of the pool with its content: what a removal must leave as it is."""
    root = tmp_path / 'bb' / 'pool'
    return {str(path.relative_to(root)): path.read_bytes() for path in root.rglob('*') if path.is_file()}


def steps(tmp_path):
    """Every lineage step of the pool, {id: record}."""
    root = tmp_path / 'bb' / 'pool' / 'lineage'
    return {path.parent.name + path.stem: json.loads(path.read_text(encoding='utf-8')) for path in root.rglob('*.json')}


def removed_on(pool, name):
    """'NAME was removed by Ada <...> on DATE', the date read from bb history."""
    history = pool.bb('history', name).stdout
    date = history.split('\nRemove: ')[1].split('\nDate: ')[1].split('\n')[0]
    return f'{name} was removed by {WHO} on {date}'


def test_removing_a_name_ends_it_with_a_step_and_deletes_nothing(tmp_path):
    pool = ada(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    before = files(tmp_path)
    [first] = steps(tmp_path)

    removed = pool.bb('remove', 'leaf@eng', '--comment=a duplicate')

    assert (removed.returncode, removed.stderr) == (0, '')
    assert removed.stdout == (f'Removed: leaf@eng 0x{leaf}\n'
                              f'No name left: 0x{leaf[:12]}... stays in the pool, out of use (bb history 0x{leaf})\n')
    after = files(tmp_path)
    assert {path: after[path] for path in before} == before  # nothing deleted, nothing rewritten
    [(step_id, step)] = [(i, s) for i, s in steps(tmp_path).items() if s['relation'] == 'remove']
    assert (step['from'], step['function'], step['lang'], step['name'], step['comment']) == (
        first, leaf, 'eng', 'leaf', 'a duplicate')
    assert step['mapping'] == steps(tmp_path)[first]['mapping'] and 'follows' not in step
    assert step['metadata']['name'] == 'Ada' and step['metadata']['email'] == 'ada@example.org'
    assert set(after) - set(before) == {f'lineage/{step_id[:2]}/{step_id[2:]}.json'}


def test_a_removed_name_has_no_current_version_and_every_report_says_who_removed_it(tmp_path):
    pool = ada(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    assert pool.bb('remove', 'leaf@eng', '--comment=a duplicate').returncode == 0
    said = removed_on(pool, 'leaf@eng') + ': a duplicate'

    resolved = pool.bb('search', 'resolve', 'leaf@eng')
    assert (resolved.returncode, resolved.stdout) == (1, '')
    assert resolved.stderr == f'No function found with name: leaf@eng\n{said}\n'
    shown = pool.bb('show', 'leaf@eng')
    assert (shown.returncode, shown.stderr) == (1, f'No function found with name: leaf@eng\n{said}\n')
    assert pool.bb('search', 'query').stdout.startswith('Functions (0 current versions)\n')
    listed = pool.bb('search', 'query', '--all').stdout
    assert listed.startswith('Functions (1 versions, 0 current)\n')
    assert f'Name: leaf (eng)\nHash: 0x{leaf}\n' in listed
    assert f'Status: no checks, not reviewed, removed\nRemoved: {said}\n' in listed
    [record] = json.loads(pool.bb('search', 'query', '--all', '--json').stdout)
    assert (record['current'], record['removed']) == (False, [said])
    by_hash = pool.bb('show', f'0x{leaf}@eng')
    assert by_hash.returncode == 0 and by_hash.stdout == f'# bb: {said}\ndef leaf(n):\n    """Leaf."""\n    return n + 1\n'
    assert pool.bb('tree', f'0x{leaf}').stdout == 'leaf — Leaf.  [removed]\n'
    history = pool.bb('history', f'0x{leaf}').stdout
    assert f'\nRemove: leaf@eng 0x{leaf}\nFrom: leaf@eng 0x{leaf}\n' in history and '\n    a duplicate\n' in history
    update = pool.bb('update', f'0x{leaf}', '--comment=x')
    assert (update.returncode, update.stdout, update.stderr) == (1, '', f'Error: {said}: nothing to update\n')
    assert pool.bb('validate').returncode == 0


def test_removing_one_language_leaves_the_names_of_the_others(tmp_path):
    pool, func = pool_with_two_languages(tmp_path)

    removed = pool.bb('remove', f'0x{func}@fra', '--comment=x')

    assert (removed.returncode, removed.stderr) == (0, '')
    assert removed.stdout == f'Removed: doubler@fra 0x{func}\nStill called: double@eng\n'
    assert pool.bb('search', 'resolve', 'double@eng', '--hash').stdout.strip() == f'0x{func}'
    assert pool.bb('search', 'resolve', 'doubler@fra').returncode == 1

    again = pool.bb('remove', f'0x{func}@fra', '--comment=x')
    assert (again.returncode, again.stdout) == (1, '')
    assert again.stderr.startswith(f'Error: 0x{func} has no current name in fra: nothing to remove\n'
                                   '  doubler@fra was removed by ')


def test_removing_a_function_removes_every_name_it_has_and_its_files_stay(tmp_path):
    pool, func = pool_with_two_languages(tmp_path)
    before = files(tmp_path)

    removed = pool.bb('remove', f'0x{func}', '--comment=gone')

    assert (removed.returncode, removed.stderr) == (0, '')
    assert sorted(removed.stdout.splitlines()[:2]) == [f'Removed: double@eng 0x{func}', f'Removed: doubler@fra 0x{func}']
    assert removed.stdout.splitlines()[2:] == [
        f'No name left: 0x{func[:12]}... stays in the pool, out of use (bb history 0x{func})']
    after = files(tmp_path)
    assert {path: after[path] for path in before} == before
    assert sorted(s['lang'] for s in steps(tmp_path).values() if s['relation'] == 'remove') == ['eng', 'fra']
    assert {s['comment'] for s in steps(tmp_path).values() if s['relation'] == 'remove'} == {'gone'}

    again = pool.bb('remove', f'0x{func}', '--comment=x')
    assert (again.returncode, again.stdout) == (1, '')
    assert again.stderr.startswith(f'Error: 0x{func} has no current name: nothing to remove\n  double')


def test_a_name_without_a_language_removes_every_name_of_the_function(tmp_path):
    pool, func = pool_with_two_languages(tmp_path)

    removed = pool.bb('remove', 'double', '--comment=x')

    assert removed.returncode == 0, removed.stderr
    assert pool.bb('search', 'query').stdout.startswith('Functions (0 current versions)\n')


def test_a_name_current_functions_follow_is_not_removed_and_they_are_listed(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    app = hash_of(pool.edit('app', user('app', 'leaf', 'leaf(n)')))
    other = hash_of(pool.edit('other', user('other', 'leaf', 'leaf(n) + 1')))
    before = files(tmp_path)

    for identifier in ('leaf@eng', f'0x{leaf}@eng', f'0x{leaf}', 'leaf'):
        refused = pool.bb('remove', identifier, '--comment=x')
        assert (refused.returncode, refused.stdout) == (1, '')
        assert refused.stderr.splitlines()[0] == f'Error: leaf@eng (0x{leaf}) is still followed; nothing removed:'
        assert sorted(refused.stderr.splitlines()[1:3]) == sorted([f'  used by app@eng 0x{app}',
                                                                   f'  used by other@eng 0x{other}'])
        assert refused.stderr.splitlines()[3:] == ['Change those references (bb edit) or pin them with bb.ref first.']
    assert files(tmp_path) == before

    assert pool.bb('remove', 'app@eng', '--comment=x').returncode == 0
    assert pool.bb('remove', 'other@eng', '--comment=x').returncode == 0
    assert pool.bb('remove', 'leaf@eng', '--comment=x').returncode == 0  # nothing current follows it now


def test_a_pinned_use_and_an_older_version_do_not_stand_in_the_way(tmp_path):
    pool = Pool(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    pinned = f'import bb\nleaf = bb.ref("0x{leaf}")\n\n\ndef pinner(n):\n    """P."""\n    return leaf(n)\n'
    pinner = hash_of(pool.edit('pinner', pinned))
    pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    pool.edit('app', 'def app(n):\n    """APP."""\n    return n\n')  # app no longer uses leaf

    removed = pool.bb('remove', 'leaf@eng', '--comment=x')

    assert removed.returncode == 0, removed.stderr
    assert pool.run(pinner, 1) == '2'  # what uses it by hash keeps running
    shown = pool.bb('show', 'pinner@eng').stdout
    assert f"leaf = bb.ref('0x{leaf}')" in shown


def test_a_fork_stays_when_what_it_left_is_removed_and_the_name_then_means_the_fork(tmp_path):
    pool = Pool(tmp_path)
    origin = hash_of(pool.edit('leaf', LEAF))
    forked = hash_of(fork(pool, tmp_path, f'0x{origin}@eng', LEAF.replace('+ 1', '+ 3'), 'plus three'))

    by_name = pool.bb('remove', 'leaf@eng', '--comment=x')
    assert by_name.returncode == 1 and by_name.stderr.startswith("Error: 2 functions answer to 'leaf@eng'.")

    removed = pool.bb('remove', f'0x{origin}@eng', '--comment=x')

    assert removed.returncode == 0, removed.stderr
    assert pool.bb('search', 'resolve', 'leaf@eng', '--hash').stdout.strip() == f'0x{forked}'
    saved = pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    assert saved.returncode == 0 and f'Import: leaf -> 0x{forked}\n' in saved.stdout
    # and removing the fork leaves what it left alone
    other = Pool(tmp_path / 'second')
    (tmp_path / 'second').mkdir()
    origin = hash_of(other.edit('leaf', LEAF))
    forked = hash_of(fork(other, tmp_path / 'second', f'0x{origin}@eng', LEAF.replace('+ 1', '+ 3'), 'plus three'))
    assert other.bb('remove', f'0x{forked}@eng', '--comment=x').returncode == 0
    assert other.bb('search', 'resolve', 'leaf@eng', '--hash').stdout.strip() == f'0x{origin}'


def test_saving_a_removed_name_again_starts_a_new_lineage_and_an_older_draft_is_refused(tmp_path):
    pool = ada(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    old = tmp_path / 'old.md'
    assert pool.bb('edit', 'leaf@eng', str(old)).returncode == 0
    by_hash = tmp_path / 'by_hash.md'
    assert pool.bb('edit', f'0x{leaf}@eng', str(by_hash)).returncode == 0
    assert pool.bb('remove', 'leaf@eng', '--comment=x').returncode == 0
    said = removed_on(pool, 'leaf@eng') + ': x'

    set_code(old, LEAF.replace('+ 1', '+ 9'))
    stale = pool.bb('edit', 'leaf@eng', str(old), '--comment=y')
    assert (stale.returncode, stale.stdout) == (1, '')
    assert stale.stderr.startswith(f'Error: {old} was drafted from 0x{leaf} (step 0x')
    assert f'but leaf has no version ({said}). Nothing saved' in stale.stderr

    set_code(by_hash, LEAF.replace('+ 1', '+ 9'))
    continued = pool.bb('edit', f'0x{leaf}@eng', str(by_hash), '--comment=y')
    assert continued.returncode == 1
    assert continued.stderr == (f'Error: {said}. Nothing saved: a removed name is not continued. bb edit leaf@eng '
                                f'starts it again, and bb edit 0x{leaf}@eng FILE --fork leaves from what it was.\n')

    forked = pool.bb('edit', f'0x{leaf}@eng', str(by_hash), '--comment=y', '--fork')
    assert forked.returncode == 0, forked.stderr
    assert f'Forked from: 0x{leaf} (removed)\n' in forked.stdout
    assert pool.bb('remove', 'leaf@eng', '--comment=the fork too').returncode == 0

    again = pool.edit('leaf', LEAF)  # the same code under the same name: a new lineage
    assert again.returncode == 0, again.stderr
    added = [s for s in steps(tmp_path).values() if s['relation'] == 'add' and s['function'] == leaf]
    assert len(added) == 2 and all(s['from'] is None for s in added)
    assert pool.bb('search', 'resolve', 'leaf@eng', '--hash').stdout.strip() == f'0x{leaf}'


def test_a_name_saved_again_with_the_same_code_is_current_and_no_report_calls_it_removed(tmp_path):
    pool = ada(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    assert pool.bb('remove', 'leaf@eng', '--comment=x').returncode == 0

    again = pool.edit('leaf', LEAF)  # at once: the same record but for its date, which is after the removal

    assert again.returncode == 0, again.stderr
    assert len(steps(tmp_path)) == 3
    assert pool.bb('show', 'leaf@eng').stdout == LEAF
    assert pool.bb('show', f'0x{leaf}@eng').stdout == LEAF
    assert pool.bb('tree', 'leaf@eng').stdout == 'leaf — Leaf.\n'
    listed = pool.bb('search', 'query', '--all').stdout
    assert listed.startswith('Functions (1 versions, 1 current)\n')
    assert 'Status: no checks, not reviewed\n' in listed and 'Removed:' not in listed
    [record] = json.loads(pool.bb('search', 'query', '--all', '--json').stdout)
    assert (record['current'], record['removed']) == (True, [])
    saved = pool.edit('app', user('app', 'leaf', 'leaf(n)'))
    assert saved.returncode == 0, saved.stderr
    assert pool.bb('show', 'app@eng').stdout.startswith("import bb\nleaf = bb.resolve('leaf')\n")
    assert 'Remove: leaf@eng' in pool.bb('history', 'leaf@eng').stdout  # the history still tells it


def test_a_new_reference_to_a_removed_name_is_refused_saying_who_removed_it(tmp_path):
    pool = ada(tmp_path)
    pool.edit('leaf', LEAF)
    assert pool.bb('remove', 'leaf@eng', '--comment=x').returncode == 0
    said = removed_on(pool, 'leaf@eng') + ': x'
    source = tmp_path / 'app.py'
    source.write_text(user('app', 'leaf', 'leaf(n)'))

    refused = pool.bb('add', f'{source}@eng', '--no-ask')

    assert refused.returncode == 1
    assert refused.stderr.endswith(f"  line 2: no function called 'leaf' in eng (nor in your other languages)\n    {said}\n")
    pad = tmp_path / 'pad.md'
    pad.write_text(f'# app\n\n## Implementation\n\n```python def\n{user("app", "leaf", "leaf(n)")}```\n')
    preview = pool.bb('scratchpad', 'app@eng', str(pad), '--preview')
    assert ('# bb: no function called leaf in eng (nor in your other languages): saving is refused\n'
            f'# bb: {said}\nleaf = bb.resolve("leaf")\n') in preview.stdout


def test_without_a_comment_or_a_terminal_none_is_asked_for_and_none_is_recorded(tmp_path):
    pool = Pool(tmp_path)
    pool.edit('leaf', LEAF)

    removed = pool.bb('remove', 'leaf@eng')  # no terminal: the question would land in what a script reads

    assert (removed.returncode, removed.stderr) == (0, '')
    assert removed.stdout.startswith('Removed: leaf@eng 0x')
    assert [s['comment'] for s in steps(tmp_path).values() if s['relation'] == 'remove'] == ['']


def test_a_language_the_function_has_no_name_in_is_refused(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    removed = pool.bb('remove', f'0x{func}@fra', '--comment=x')

    assert (removed.returncode, removed.stdout) == (1, '')
    assert removed.stderr == f'Error: 0x{func} has no current name in fra: nothing to remove\n'
    assert not [s for s in steps(tmp_path).values() if s['relation'] == 'remove']


def test_a_function_that_is_not_in_the_pool_is_refused(tmp_path):
    pool = Pool(tmp_path)
    pool.add('double', DOUBLE)
    missing = 'ab' * 32

    refused = pool.bb('remove', f'0x{missing}', '--comment=x')

    assert (refused.returncode, refused.stdout, refused.stderr) == (1, '', f'Error: Function not found: 0x{missing}\n')


def test_a_command_that_needs_a_language_refuses_a_name_without_one(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(pool.add('double', DOUBLE))

    removed = pool.bb('remove', f'0x{func}@', '--comment=x')

    assert (removed.returncode, removed.stdout) == (1, '')
    assert removed.stderr == f'Error: Missing language suffix: 0x{func}@ (use name@lang or 0x<hash>@lang)\n'
    assert pool.bb('search', 'resolve', 'double@eng').returncode == 0


def test_a_removal_next_to_an_edit_by_someone_else_leaves_the_name_at_their_version(mock_bb_dir):
    """Two pools merged: one removed the name, the other edited it from the same step"""
    from tests.conftest import code, dated, make
    first, mapping, step = make(code(1))
    second, _, edit = make(code(2), previous=step, relation='edit', day=3)
    bb.lineage_save(step, first, 'eng', mapping, 'remove', 'mine', metadata=dated(2), follows={})

    assert bb.lineage_current_steps('eng', 'one') == [edit]
    assert bb.helper_find_heads_by_name('one', 'eng')[0] == [second]
    assert bb.lineage_removal(step) is not None and bb.lineage_removal(edit) is None
    assert bb.lineage_end_steps(first, 'eng') == [edit]


def test_nothing_is_saved_after_a_remove_step_but_a_fork(mock_bb_dir):
    from tests.conftest import code, dated, make
    func, mapping, step = make(code(1))
    removal = bb.lineage_save(step, func, 'eng', mapping, 'remove', 'why', metadata=dated(2), follows={})
    assert bb.lineage_index()['steps'][removal]['relation'] == 'remove'
    assert bb.lineage_steps_on(func) == [step] and bb.lineage_current_steps(function=func) == []
    assert bb.lineage_removals(func) == [removal] == bb.lineage_removed_called('one', 'eng')
    assert bb.lineage_describe_removal(removal) == 'one@eng was removed by x <x@example.org> on 2026-01-02T00:00:00Z: why'

    with pytest.raises(ValueError, match='^nothing comes after a removed name: one@eng was removed by x'):
        bb.lineage_save(step, func, 'eng', mapping, 'document', metadata=dated(3))
    with pytest.raises(ValueError, match='^nothing comes after a removed name'):
        bb.lineage_save(step, func, 'eng', mapping, 'remove', metadata=dated(3), follows={})
    other, other_mapping, _ = make(code(2))
    forked = bb.lineage_save(step, other, 'eng', other_mapping, 'fork', 'leaves', metadata=dated(3))
    assert forked in bb.lineage_index()['forks'][step]


@pytest.mark.parametrize('lang', [None, ''])
def test_helper_require_language_exits_with_status_1_and_names_the_identifier(lang):
    error = io.StringIO()
    with redirect_stderr(error), pytest.raises(SystemExit) as raised:
        bb.helper_require_language(lang, 'double')
    assert raised.value.code == 1
    assert error.getvalue() == 'Error: Missing language suffix: double (use name@lang or 0x<hash>@lang)\n'


def test_helper_require_language_returns_the_language_it_is_given():
    assert bb.helper_require_language('fra', 'double@fra') == 'fra'


@pytest.mark.parametrize('terminal, answer, asked, comment', [
    ((True, True), '  a duplicate ', ['Why? '], 'a duplicate'),
    ((True, False), 'never read', [], ''),  # output piped: the question would be part of it
    ((False, True), 'never read', [], ''),  # input piped: its next line is not an answer
])
def test_a_comment_is_asked_for_only_where_the_question_is_seen_and_answered(monkeypatch, terminal, answer, asked, comment):
    questions = []
    monkeypatch.setattr(bb.sys.stdin, 'isatty', lambda: terminal[0], raising=False)
    monkeypatch.setattr(bb.sys.stdout, 'isatty', lambda: terminal[1], raising=False)
    monkeypatch.setattr('builtins.input', lambda question='': questions.append(question) or answer)

    assert bb.helper_ask_comment('Why? ') == comment
    assert questions == asked


def test_a_comment_question_left_unanswered_at_a_terminal_is_no_comment(monkeypatch):
    def closed(question=''):
        raise EOFError

    monkeypatch.setattr(bb, 'helper_at_terminal', lambda: True)
    monkeypatch.setattr('builtins.input', closed)

    assert bb.helper_ask_comment('Why? ') == ''


def test_translating_the_code_of_a_removed_name_by_hash_says_so_and_a_live_name_says_nothing(tmp_path):
    from tests.test_translate_file import fill
    pool = ada(tmp_path)
    leaf = hash_of(pool.edit('leaf', LEAF))
    draft = tmp_path / 'leaf.fra.md'

    live = pool.bb('translate', 'leaf@eng', 'fra', str(draft))
    assert (live.returncode, live.stderr) == (0, '')
    draft.unlink()
    assert pool.bb('remove', 'leaf@eng', '--comment=a duplicate').returncode == 0
    said = removed_on(pool, 'leaf@eng') + ': a duplicate'

    by_name = pool.bb('translate', 'leaf@eng', 'fra', str(draft))
    assert by_name.returncode == 1 and said in by_name.stderr and 'Note:' not in by_name.stderr

    wrote = pool.bb('translate', f'0x{leaf}@eng', 'fra', str(draft))
    assert wrote.returncode == 0 and wrote.stderr == f'Note: {said}; translating its code anyway\n'
    assert wrote.stdout == f'Wrote {draft}. Fill it in, then run the same command again to save it.\n'

    fill(draft, {'leaf': 'feuille', 'n': 'nombre'})
    saved = pool.bb('translate', f'0x{leaf}@eng', 'fra', str(draft))
    assert saved.returncode == 0 and saved.stderr == f'Note: {said}; translating its code anyway\n'
    assert 'Name: feuille@fra' in saved.stdout
