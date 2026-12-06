"""bb review do: what it shows, asks and says, answer by answer."""
import json
import sys

import pytest

import bb
from tests.test_internals import _become, _pool_add, needs_ssh_keygen

RULE = '=' * 80
DASHES = '-' * 80
ONE = 'def one(n):\n    """One."""\n    return n + 1\n'
TWO = 'import bb\none = bb.latest("one")\n\n\ndef two(n):\n    """Two."""\n    return one(n) * 2\n'
NOTE = 'Note: no signing key, so your verdicts stay private (bb whoami signing-key PATH).'
BANNER = [
    'Interactive Function Review', RULE, '{todo}', '{done}', '',
    'Dependencies and checks come first. For each function, read the code',
    'and its checks, run the checks if you want to, then answer for its',
    'security, correctness, readability: yes to all approves it.',
    "Press 'y' for yes, 'n' for no, 'q' to quit; after a no, 'r' rejects, 's' skips.", RULE, '']


def banner(todo, done):
    return [line.format(todo=f'Functions to review: {todo}', done=f'Already reviewed: {done}') for line in BANNER]


@pytest.fixture
def reviewer(mock_bb_dir, monkeypatch):
    """Answers for bb review do, in order; the questions asked are collected in `asked`."""
    asked, answers = [], iter(())

    def give(*given):
        nonlocal answers
        answers = iter(given)

    def ask(prompt=''):
        asked.append(prompt)
        answer = next(answers)
        if answer is EOFError:
            raise EOFError
        return answer

    monkeypatch.setattr('builtins.input', ask)
    monkeypatch.setattr(sys.stdin, 'isatty', lambda: True, raising=False)
    give.asked = asked
    return give


def add(tmp_path, code, name):
    """bb add, so that names the code uses are resolved; returns the hash."""
    path = tmp_path / f'{name}.py'
    path.write_text(code, encoding='utf-8')
    bb.code_add(f'{path}@eng')
    return bb.helper_parse_identifier(f'{name}@eng')[0]


def function_screen(position, total, name, func, code, dependencies):
    return [f'[{position}/{total}] Function: {name} (eng)', f'Hash: 0x{func}', DASHES, *code.rstrip('\n').split('\n'),
            DASHES, *dependencies, '']


def test_a_review_shows_each_function_with_what_it_depends_on_and_approves_it(reviewer, capsys, tmp_path):
    one, two = add(tmp_path, ONE, 'one'), add(tmp_path, TWO, 'two')
    capsys.readouterr()
    reviewer(*['y'] * 6)

    bb.command_review('0x' + two, '')

    shown_two = TWO.replace('one = bb.latest("one")', f"one = bb.ref('0x{one}')").replace('\n\n\n', '\n\n')
    assert capsys.readouterr().out.splitlines() == [
        NOTE, '', *banner(2, 0),
        *function_screen(1, 2, 'one', one, ONE, ['Dependencies: None']), '✓ Function approved.', RULE, '',
        *function_screen(2, 2, 'two', two, shown_two, ['Dependencies: 1', f'  - 0x{one[:12]}... [✓]']),
        '✓ Function approved.', RULE, '', 'Review complete!', 'Total reviewed: 2 function(s)']
    assert [q.split(':')[0] for q in reviewer.asked] == ['Security', 'Correctness', 'Readability'] * 2
    assert bb.review_load_state() == {one, two}


def test_a_dependency_not_yet_approved_is_marked_so(reviewer, capsys, tmp_path):
    one, two = add(tmp_path, ONE, 'one'), add(tmp_path, TWO, 'two')
    capsys.readouterr()
    reviewer('y', 'y', 'y', 'q')

    bb.command_review('0x' + two, '')

    out = capsys.readouterr().out.splitlines()
    assert out[out.index('Dependencies: 1') + 1] == f'  - 0x{one[:12]}... [✓]'

    bb.review_save_state(set())
    reviewer('n', 's', 'q')  # one is skipped, two is shown with it unapproved
    bb.command_review('0x' + two, '')

    out = capsys.readouterr().out.splitlines()
    assert out[out.index('Dependencies: 1') + 1] == f'  - 0x{one[:12]}... [not approved]'
    assert 'Dependencies: None' in out and 'Review paused. Progress saved (0 functions reviewed).' in out
    assert bb.review_load_state() == set()


def test_what_is_already_reviewed_is_said_and_nothing_is_asked(reviewer, capsys):
    one = _pool_add(ONE)
    reviewer('y', 'y', 'y')
    bb.command_review('0x' + one, '')
    capsys.readouterr()

    bb.command_review('0x' + one, '')

    assert capsys.readouterr().out.splitlines() == [
        NOTE, '', 'Everything here is already reviewed.', f'To reset review state, delete: {bb.review_state_path()}', '',
        'No checks.']
    assert len(reviewer.asked) == 3


def test_a_no_asks_whether_to_reject_or_skip_and_a_quit_stops_the_review(reviewer, capsys):
    one = _pool_add(ONE)

    reviewer('y', 'n', 's')
    bb.command_review('0x' + one, '')
    out = capsys.readouterr().out.splitlines()
    assert out[-5:] == ['✗ Function not approved.', RULE, '', 'Review complete!', 'Total reviewed: 0 function(s)']
    assert reviewer.asked[-1].startswith('Not acknowledged: correctness. Reject this function, or skip it? [r/s/q]')

    reviewer('n', 'r')
    bb.command_review('0x' + one, '')
    out = capsys.readouterr().out.splitlines()
    assert out[-5:] == ['✗ Function rejected.', RULE, '', 'Review complete!', 'Total reviewed: 0 function(s)']
    assert bb.review_load_rejections() == {one}

    reviewer('q')
    bb.command_review('0x' + one, '')
    out = capsys.readouterr().out.splitlines()
    assert out[-2:] == ['Review paused. Progress saved (0 functions reviewed).',
                        'Run the command again to continue from where you left off.']
    assert 'Review complete!' not in out

    reviewer('y', 'y', 'y')
    bb.command_review('0x' + one, '')
    out = capsys.readouterr().out.splitlines()
    assert out[-5:] == ['✓ Function approved.', RULE, '', 'Review complete!', 'Total reviewed: 1 function(s)']
    assert bb.review_load_rejections() == set() and bb.review_load_state() == {one}


def test_without_input_the_review_stops_and_says_so(reviewer, capsys):
    one = _pool_add(ONE)
    reviewer('y', EOFError)

    bb.command_review('0x' + one, '')

    out = capsys.readouterr().out.splitlines()
    assert out[-2:] == ['', 'Non-interactive mode - stopping here. Approvals so far are saved.']
    assert 'Review complete!' not in out and bb.review_load_state() == set()


def test_altered_functions_are_each_named_and_nothing_is_reviewed(reviewer, capsys, tmp_path):
    one, two = add(tmp_path, ONE, 'one'), add(tmp_path, TWO, 'two')
    for func in (one, two):
        path = bb.storage_object_path(func)
        data = json.loads(path.read_text(encoding='utf-8'))
        data['normalized_code'] += '\n'
        path.write_text(json.dumps(data), encoding='utf-8')
    bb.storage_cache_clear()

    with pytest.raises(SystemExit) as exit_info:
        bb.command_review('0x' + two, '')

    assert exit_info.value.code == 1
    err = capsys.readouterr().err.splitlines()
    assert err == [f'Error: 0x{one[:12]}... does not match its stored code (the object was altered); '
                   f'refusing to show or approve it.',
                   f'Error: 0x{two[:12]}... does not match its stored code (the object was altered); '
                   f'refusing to show or approve it.',
                   'Nothing reviewed: 2 of 2 function(s) here altered. Restore them (git), then review again.']
    assert reviewer.asked == []


def test_a_function_without_a_mapping_to_show_is_skipped_with_a_warning(reviewer, capsys, tmp_path):
    one, two = add(tmp_path, ONE, 'one'), add(tmp_path, TWO, 'two')
    for path in (bb.storage_mapping_directory(one) / 'eng').glob('*.json'):
        path.unlink()
    reviewer('y', 'y', 'y')

    bb.command_review('0x' + two, '')

    captured = capsys.readouterr()
    assert captured.err == f'Warning: 0x{one} has no language mapping to show; skipped.\n'
    out = captured.out.splitlines()
    assert out[out.index('Already reviewed: 0') - 1] == 'Functions to review: 2'
    assert [line for line in out if line.startswith('[')] == ['[2/2] Function: two (eng)']
    assert out[-2:] == ['Review complete!', 'Total reviewed: 1 function(s)']


def test_the_function_is_read_in_your_first_language_it_has(reviewer, capsys, tmp_path):
    func = _pool_add(ONE)
    french = bb.code_prepare_source('def un(n):\n    """Un."""\n    return n + 1\n', 'fra')
    bb.mapping_save(func, 'fra', french['docstring'], french['name_mapping'], french['alias_mapping'])
    bb.storage_write_config({'user': {'name': 'x', 'email': 'x@example.org', 'signing_key': '', 'languages': ['fra', 'eng']}})
    reviewer('q')

    bb.command_review('0x' + func, '')

    assert '[1/1] Function: un (fra)' in capsys.readouterr().out.splitlines()


@needs_ssh_keygen
def test_the_reviews_peers_have_shared_are_listed_with_their_verdict_and_whether_they_count(reviewer, capsys, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    alice_key = _become(monkeypatch, tmp_path, 'alice')
    bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)
    bb.review_publish(func, 'reject', 'on second thought')
    _become(monkeypatch, tmp_path, 'bob')
    reviewer('q')

    bb.command_review('0x' + func, '')
    untrusted = capsys.readouterr().out.splitlines()
    assert 'Shared reviews: 2' in untrusted
    assert sorted(line for line in untrusted if line.startswith('  - untrusted')) == [
        '  - untrusted approve (not counted) by alice <alice@example.org>',
        '  - untrusted reject (not counted) by alice <alice@example.org>']  # only a trusted review can count

    bb.command_trust_add('alice@example.org', str(alice_key) + '.pub')
    reviewer('q')
    bb.command_review('0x' + func, '')
    trusted = capsys.readouterr().out.splitlines()
    assert sorted(line for line in trusted if line.startswith('  - trusted')) == [
        '  - trusted approve (not counted) by alice <alice@example.org>',
        '  - trusted reject by alice <alice@example.org>']

    [review] = [p for p in bb.storage_get_review_directory().rglob('*.json') if '"approve"' in p.read_text(encoding='utf-8')]
    data = json.loads(review.read_text(encoding='utf-8'))
    data.pop('reviewer')
    review.write_text(json.dumps(data), encoding='utf-8')
    reviewer('q')
    bb.command_review('0x' + func, '')
    assert '  - invalid approve (not counted) by  <>' in capsys.readouterr().out.splitlines()


@needs_ssh_keygen
def test_with_a_signing_key_there_is_no_note_and_the_verdict_is_published(reviewer, capsys, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    capsys.readouterr()
    reviewer('y', 'y', 'y')

    bb.command_review('0x' + func, '')

    out = capsys.readouterr().out.splitlines()
    assert NOTE not in out and out[0] == 'Interactive Function Review'
    assert out[-5:] == ['✓ Function approved and signed review published.', RULE, '', 'Review complete!',
                        'Total reviewed: 1 function(s)']

    other = _pool_add('def three(n):\n    """Three."""\n    return n + 3\n')
    capsys.readouterr()
    reviewer('n', 'r')
    bb.command_review('0x' + other, '')
    assert '✗ Function rejected and signed review published.' in capsys.readouterr().out.splitlines()
