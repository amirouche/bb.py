"""bb review do: one message for the whole review, from the editor or --message, stored in each signed review."""
import json
import sys

import pytest

import bb
from tests.test_internals import _become, _pool_add, needs_ssh_keygen

ONE = 'def one(n):\n    """One."""\n    return n + 1\n'
TWO = 'import bb\none = bb.latest("one")\n\n\ndef two(n):\n    """Two."""\n    return one(n) * 2\n'


@pytest.fixture
def reviewer(mock_bb_dir, monkeypatch):
    """Answers for bb review do, in order; the questions asked are collected in `asked`."""
    asked, answers = [], iter(())

    def give(*given):
        nonlocal answers
        answers = iter(given)

    def ask(prompt=''):
        asked.append(prompt)
        return next(answers)

    monkeypatch.setattr('builtins.input', ask)
    monkeypatch.setattr(sys.stdin, 'isatty', lambda: True, raising=False)
    give.asked = asked
    return give


def editor(monkeypatch, tmp_path, text):
    """An $EDITOR that writes text, and keeps what the file held when it opened."""
    script = tmp_path / 'editor.sh'
    script.write_text(f'#!/bin/sh\ncp "$1" "{tmp_path}/opened.txt"\nprintf %s "$MESSAGE" > "$1"\n', encoding='utf-8')
    script.chmod(0o755)
    monkeypatch.setenv('EDITOR', str(script))
    monkeypatch.setenv('MESSAGE', text)
    return tmp_path / 'opened.txt'


def add(tmp_path, code, name):
    """bb add, so that names the code uses are resolved; returns the hash."""
    path = tmp_path / f'{name}.py'
    path.write_text(code, encoding='utf-8')
    bb.code_add(f'{path}@eng')
    return bb.helper_parse_identifier(f'{name}@eng')[0]


def reviews(func):
    """The shared review records for one function in the flat namespace."""
    found = []
    for path in bb.storage_review_paths():
        try:
            record = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(record, dict) and record.get('function') == func:
            found.append(record)
    return found


@needs_ssh_keygen
def test_the_message_is_written_in_the_editor_after_the_last_question_and_goes_into_every_review(reviewer, monkeypatch, tmp_path):
    _become(monkeypatch, tmp_path, 'alice')
    opened = editor(monkeypatch, tmp_path, 'audit before 0.9\nread on the train\n# not kept\n')
    one, two = add(tmp_path, ONE, 'one'), add(tmp_path, TWO, 'two')
    reviewer(*['y'] * 8)
    asked_when_editor_opened = []
    real = bb.review_ask_message
    monkeypatch.setattr(bb, 'review_ask_message',
                        lambda *a: asked_when_editor_opened.append(len(reviewer.asked)) or real(*a))

    bb.command_review(two)

    assert len(reviewer.asked) == 8  # the editor is not an input() question
    assert asked_when_editor_opened == [8]  # it opens once, after every question
    assert '  one (eng)' in opened.read_text(encoding='utf-8') and '  two (eng)' in opened.read_text(encoding='utf-8')
    for func in (one, two):
        [record] = reviews(func)
        assert record['verdict'] == 'approve' and record['message'] == 'audit before 0.9\nread on the train'
        assert record['ack'] == sorted(bb.REVIEW_ACKS)  # a message is no acknowledgement


@needs_ssh_keygen
def test_a_rejection_carries_the_message_too(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    editor(monkeypatch, tmp_path, 'it does not do what its name says')
    reviewer('y', 'n', 'r')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['verdict'] == 'reject' and record['message'] == 'it does not do what its name says'


@needs_ssh_keygen
def test_message_wins_over_the_editor_and_the_editor_does_not_open(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    opened = editor(monkeypatch, tmp_path, 'from the editor')
    reviewer('y', 'y', 'y', 'y')

    bb.command_review(func, 'from the command line')

    assert not opened.exists()
    [record] = reviews(func)
    assert record['message'] == 'from the command line'


@needs_ssh_keygen
def test_nothing_written_in_the_editor_is_no_message(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    editor(monkeypatch, tmp_path, '')
    reviewer('y', 'y', 'y', 'y')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['message'] == ''


@needs_ssh_keygen
def test_an_editor_that_fails_leaves_no_message_and_the_review_goes_on(reviewer, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    monkeypatch.setenv('EDITOR', 'false')
    reviewer('y', 'y', 'y', 'y')

    bb.command_review(func)

    [record] = reviews(func)
    assert record['verdict'] == 'approve' and record['message'] == ''
    assert 'Warning: no message: Editor exited with status 1' in capsys.readouterr().err


def test_without_a_terminal_no_editor_opens(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    opened = editor(monkeypatch, tmp_path, 'never')
    monkeypatch.setattr(sys.stdin, 'isatty', lambda: False, raising=False)
    reviewer('y', 'y', 'y', 'y')  # what `yes | bb review do` gives

    bb.command_review(func)

    assert not opened.exists() and bb.review_load_state() == {func}


def test_what_is_already_reviewed_asks_for_no_message(reviewer, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    reviewer('y', 'y', 'y', 'y')
    bb.command_review(func, '')
    opened = editor(monkeypatch, tmp_path, 'never')

    bb.command_review(func)

    assert not opened.exists()


@needs_ssh_keygen
def test_a_message_makes_no_partial_approval_count(mock_bb_dir, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    alice_key = _become(monkeypatch, tmp_path, 'alice')
    bb.review_publish(func, 'approve', 'looks fine, thoroughly', ack=['security', 'correctness', 'readability'])
    _become(monkeypatch, tmp_path, 'bob')
    bb.command_trust_add('alice@example.org', str(alice_key) + '.pub')

    assert bb.review_approvals([func]) == set()  # three acknowledgements are too few, whatever the message says
