"""bb review do: the optional comment asked after the verdict; it is no acknowledgement and counts for nothing."""
import json
import sys

import pytest

import bb
from tests.test_internals import _become, _pool_add, needs_ssh_keygen

ONE = 'def one(n):\n    """One."""\n    return n + 1\n'
ASK = 'Comment, optional (one line; -e for $EDITOR; Enter for none): '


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


def reviews(func):
    return [json.loads(p.read_text(encoding='utf-8'))
            for p in sorted((bb.storage_get_review_directory() / bb.hash_path(func)).rglob('*.json'))]


@needs_ssh_keygen
def test_a_comment_typed_after_the_four_answers_goes_into_the_approval(reviewer, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    reviewer('y', 'y', 'y', 'y', '  reads well, no I/O  ')

    bb.command_review(func)

    assert [q.split(':')[0] for q in reviewer.asked] == ['Security', 'Correctness', 'Readability', 'Performance', ASK.split(':')[0]]
    assert reviewer.asked[-1] == ASK
    [record] = reviews(func)
    assert record['verdict'] == 'approve' and record['comment'] == 'reads well, no I/O'
    assert record['ack'] == sorted(bb.REVIEW_ACKS)
    capsys.readouterr()
    bb.command_reviews(func)
    assert 'reads well, no I/O' in capsys.readouterr().out


@needs_ssh_keygen
def test_a_comment_goes_into_a_rejection_too(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    reviewer('y', 'n', 'r', 'it returns n + 1 where its name says one')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['verdict'] == 'reject' and record['comment'] == 'it returns n + 1 where its name says one'
    assert record['ack'] == ['security']


@needs_ssh_keygen
def test_enter_leaves_no_comment_and_so_does_the_end_of_input(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    reviewer('y', 'y', 'y', 'y', '')
    bb.command_review(func)
    [record] = reviews(func)
    assert record['comment'] == ''

    other = _pool_add('def two(n):\n    """Two."""\n    return n + 2\n')
    reviewer('y', 'y', 'y', 'y', EOFError)
    bb.command_review(other)
    [record] = reviews(other)
    assert record['verdict'] == 'approve' and record['comment'] == ''


@needs_ssh_keygen
def test_a_function_skipped_with_a_comment_gets_a_note_and_without_one_nothing(reviewer, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    reviewer('y', 'y', 'n', 's', '')
    bb.command_review(func)
    assert reviews(func) == []  # skipped without a word: nothing is published
    assert 'Comment kept' not in capsys.readouterr().out

    reviewer('y', 'y', 'n', 's', 'I skip: I do not read Python 2 idioms')
    bb.command_review(func)

    [note] = reviews(func)
    assert note['verdict'] == 'comment' and note['comment'] == 'I skip: I do not read Python 2 idioms'
    assert note['ack'] == ['correctness', 'security']
    out = capsys.readouterr().out.splitlines()
    assert '✗ Function not approved.' in out and 'Comment kept in a signed note.' in out
    assert bb.review_load_state() == set() and bb.review_load_rejections() == set()

    reviewer('y', 'y', 'n', 's', 'I skip: I do not read Python 2 idioms')
    bb.command_review(func)
    assert len(reviews(func)) == 1  # the same note again writes nothing


@needs_ssh_keygen
def test_a_note_never_counts_and_never_retires_a_verdict(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    alice_key = _become(monkeypatch, tmp_path, 'alice')
    bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)
    bb.review_publish(func, 'comment', 'but look at line 2')
    bb.review_publish(func, 'comment', 'and later again')
    _become(monkeypatch, tmp_path, 'bob')
    bb.command_trust_add('alice@example.org', str(alice_key) + '.pub')

    shared = bb.review_list_shared(func)

    assert sorted((r['verdict'], r['current']) for r in shared) == [('approve', True), ('comment', False), ('comment', False)]
    assert bb.review_approvals([func]) == {func}  # her approval still stands for bob
    notes = [bb.review_lines(func, r)[0] for r in shared if r['verdict'] == 'comment']
    assert all(line.startswith('note ') for line in notes)

    _become(monkeypatch, tmp_path, 'carol')
    bb.command_trust_add('alice@example.org', str(alice_key) + '.pub')
    func2 = _pool_add('def two(n):\n    """Two."""\n    return n + 2\n')
    _become(monkeypatch, tmp_path, 'alice')
    bb.review_publish(func2, 'comment', 'only a note')
    _become(monkeypatch, tmp_path, 'carol')
    assert bb.review_approvals([func2]) == set()  # a note alone approves nothing


@needs_ssh_keygen
def test_a_comment_makes_no_partial_approval_count(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    alice_key = _become(monkeypatch, tmp_path, 'alice')
    bb.review_publish(func, 'approve', 'looks fine, thoroughly', ack=['security', 'correctness', 'readability'])
    _become(monkeypatch, tmp_path, 'bob')
    bb.command_trust_add('alice@example.org', str(alice_key) + '.pub')

    assert bb.review_approvals([func]) == set()  # three acknowledgements are too few, whatever the comment says


@needs_ssh_keygen
def test_a_note_needs_its_comment(mock_bb_dir, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')

    with pytest.raises(ValueError, match='a note needs a comment'):
        bb.review_publish(func, 'comment', '')


def test_with_a_comment_given_nothing_is_asked_and_it_goes_with_every_function(reviewer):
    func = _pool_add(ONE)
    reviewer('y', 'y', 'y', 'y')

    bb.command_review(func, 'one text for all')

    assert [q.split(':')[0] for q in reviewer.asked] == ['Security', 'Correctness', 'Readability', 'Performance']
    assert bb.review_load_state() == {func}


def test_without_a_signing_key_a_skip_with_a_comment_says_it_was_not_kept(reviewer, capsys):
    func = _pool_add(ONE)
    reviewer('n', 's', 'because')

    bb.command_review(func)

    out = capsys.readouterr().out
    assert 'Comment not kept: a note is signed, so it needs your signing key and email.' in out


@needs_ssh_keygen
def test_dash_e_opens_the_editor_for_a_longer_comment(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    editor = tmp_path / 'editor.sh'
    editor.write_text('#!/bin/sh\nprintf "first line\\nsecond line\\n# ignored\\n" > "$1"\n', encoding='utf-8')
    editor.chmod(0o755)
    monkeypatch.setenv('EDITOR', str(editor))
    reviewer('y', 'y', 'y', 'y', '-e')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['verdict'] == 'approve' and record['comment'] == 'first line\nsecond line'


@needs_ssh_keygen
def test_an_editor_that_fails_leaves_no_comment_and_the_verdict_stands(reviewer, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    monkeypatch.setenv('EDITOR', 'false')
    reviewer('y', 'y', 'y', 'y', '-e')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['verdict'] == 'approve' and record['comment'] == ''
    assert 'Warning: no comment: Editor exited with status 1' in capsys.readouterr().err


def test_when_input_is_not_a_terminal_no_comment_is_asked(reviewer, monkeypatch):
    func = _pool_add(ONE)
    monkeypatch.setattr(sys.stdin, 'isatty', lambda: False, raising=False)
    reviewer('y', 'y', 'y', 'y')  # what `yes | bb review do` gives: the fifth question would not be answered

    bb.command_review(func)

    assert [q.split(':')[0] for q in reviewer.asked] == ['Security', 'Correctness', 'Readability', 'Performance']
    assert bb.review_load_state() == {func}
