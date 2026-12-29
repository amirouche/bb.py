"""review_publish: when a review is written, what it holds and when nothing is written."""
import json

import pytest

import bb
from tests.test_internals import _become, _pool_add, needs_ssh_keygen

ONE = 'def one(n):\n    """One."""\n    return n + 1\n'
MAPPING = bb.hash_format_id('ab' * 32)
OTHER_MAPPING = bb.hash_format_id('cd' * 32)


def files(func):
    """The review records for one function in the shared flat namespace."""
    found = []
    for path in bb.storage_review_paths():
        try:
            record = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(record, dict) and record.get('function') == func:
            found.append(path)
    return found


def test_without_a_signing_key_nothing_is_written(mock_bb_dir):
    func = _pool_add(ONE)

    assert bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS) is None
    assert files(func) == []


@needs_ssh_keygen
def test_without_an_email_the_review_is_not_signed_and_the_warning_says_so(mock_bb_dir, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    key = _become(monkeypatch, tmp_path, 'alice')
    bb.storage_write_config({'user': {'name': 'alice', 'email': '', 'signing_key': str(key), 'languages': ['eng']}})
    capsys.readouterr()

    assert bb.review_publish(func, 'approve') is None

    assert capsys.readouterr().err == 'Warning: set your email (bb whoami email ...) to sign reviews; review not signed.\n'
    assert files(func) == []


@needs_ssh_keygen
def test_a_review_holds_what_was_said_read_and_acknowledged(mock_bb_dir, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')

    path = bb.review_publish(func, 'approve', 'fine', lang='eng', mapping_hash=MAPPING, ack=['readability', 'security'])

    text = path.read_text(encoding='utf-8')
    assert text.endswith('}\n') and text.startswith('{\n  "ack": [\n    "readability",')  # sorted keys, indent 2
    record = json.loads(text)
    assert set(record) == {'ack', 'created', 'function', 'lang', 'mapping', 'message', 'public_key', 'reviewer',
                           'verdict'}
    assert record['function'] == func and record['verdict'] == 'approve'
    assert record['ack'] == ['readability', 'security'] and record['message'] == 'fine'
    assert (record['lang'], record['mapping']) == ('eng', MAPPING)
    assert record['reviewer'] == {'name': 'alice', 'email': 'alice@example.org'}
    assert path == bb.storage_review_path(bb.review_compute_id(record))
    assert path.name == 'review.json' and bb.storage_id_from_path(path) == bb.review_compute_id(record)

    bare = bb.review_publish(func, 'reject')  # no language: neither key is written
    other = json.loads(bare.read_text(encoding='utf-8'))
    assert 'lang' not in other and 'mapping' not in other and other['ack'] == [] and other['message'] == ''
    half = bb.review_publish(func, 'reject', 'x', lang='eng')
    assert 'lang' not in json.loads(half.read_text(encoding='utf-8'))  # a language without its mapping says nothing


@needs_ssh_keygen
def test_the_same_review_again_writes_nothing_and_any_difference_is_another_review(mock_bb_dir, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    first = bb.review_publish(func, 'approve', 'fine', lang='eng', mapping_hash=MAPPING, ack=bb.REVIEW_ACKS)

    assert bb.review_publish(func, 'approve', 'fine', lang='eng', mapping_hash=MAPPING, ack=reversed(bb.REVIEW_ACKS)) == first
    assert len(files(func)) == 1
    for change in ({'verdict': 'reject'}, {'message': 'fine!'}, {'message': 'a'}, {'lang': 'fra'},
                   {'mapping_hash': OTHER_MAPPING}, {'ack': ['security']}):
        args = {'verdict': 'approve', 'message': 'fine', 'lang': 'eng', 'mapping_hash': MAPPING,
                'ack': bb.REVIEW_ACKS} | change
        before = len(files(func))
        again = bb.review_publish(func, args.pop('verdict'), **args)
        assert again is not None and again not in (first,) and len(files(func)) == before + 1, change
        bb.review_publish(func, 'approve', 'fine', lang='eng', mapping_hash=MAPPING, ack=bb.REVIEW_ACKS)


@needs_ssh_keygen
def test_only_your_own_key_and_valid_reviews_are_compared(mock_bb_dir, monkeypatch, tmp_path):
    func = _pool_add(ONE)
    _become(monkeypatch, tmp_path, 'alice')
    alice = bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)
    _become(monkeypatch, tmp_path, 'bob')

    bobs = bb.review_publish(func, 'approve', 'fine', ack=bb.REVIEW_ACKS)  # alice's identical review is not bob's

    assert bobs != alice and len(files(func)) == 2
    data = json.loads(bobs.read_text(encoding='utf-8'))
    data['message'] = 'altered'
    bobs.write_text(json.dumps(data), encoding='utf-8')  # now invalid: the next one is not a repeat of it
    bb.storage_cache_clear()
    again = bb.review_publish(func, 'approve', 'altered', ack=bb.REVIEW_ACKS)
    assert again is not None and again != bobs and len(files(func)) == 3


@needs_ssh_keygen
def test_a_review_that_cannot_be_signed_is_not_left_behind(mock_bb_dir, monkeypatch, tmp_path, capsys):
    func = _pool_add(ONE)
    key = _become(monkeypatch, tmp_path, 'alice')
    monkeypatch.setattr(bb, 'signature_sign', lambda *a, **k: False)
    capsys.readouterr()

    assert bb.review_publish(func, 'approve', 'fine') is None

    assert capsys.readouterr().err == 'Warning: the review is not published; your verdict stays private.\n'
    assert files(func) == [] and key.exists()


def test_a_verdict_or_acknowledgement_that_does_not_exist_is_refused(mock_bb_dir):
    func = _pool_add(ONE)
    with pytest.raises(ValueError, match=r"unknown verdict 'maybe': one of approve, reject"):
        bb.review_publish(func, 'maybe')
    with pytest.raises(ValueError, match=r"unknown aspect 'luck': one of correctness, performance, readability, security"):
        bb.review_publish(func, 'approve', ack=['luck'])
    with pytest.raises(ValueError, match=r"unknown aspect 'luck', 'vibes'"):
        bb.review_publish(func, 'reject', ack=['security', 'vibes', 'luck'])
    assert files(func) == []  # nothing was written


def test_a_lineage_step_of_a_relation_that_does_not_exist_is_refused(mock_bb_dir):
    func = _pool_add(ONE)
    with pytest.raises(ValueError, match=r"unknown relation 'invent': one of add, document, edit, follow, fork, refactor, remove, rename, restore, sign, translate"):
        bb.lineage_save(None, func, 'eng', MAPPING, 'invent')
