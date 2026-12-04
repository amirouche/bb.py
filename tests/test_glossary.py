"""bb glossary: senses of identifiers, per language."""
import json
import re

import pytest

import bb
from tests.test_import_by_name import Pool


def test_terms_move_the_mapping_hash_only_when_present():
    args = ('doc', {'_bb_v_0': 'f'}, {}, '')
    bare = bb.code_compute_mapping_hash(*args)
    assert bb.code_compute_mapping_hash(*args, terms={}) == bare
    assert bb.code_compute_mapping_hash(*args, terms={'f': 'a' * 64}) != bare
    assert 'terms' not in bb.mapping_build('h', 'eng', *args, terms={})


def test_terms_that_name_no_sense_are_refused():
    for terms in ([], {'f': 'x'}, {'a b': 'a' * 64}, {'f': 3}):
        with pytest.raises(bb.MappingAlteredError):
            bb.glossary_check_terms(terms)


def sense(pool, identifier, definition, *args):
    added = pool.bb('glossary', 'new', identifier, definition, *args)
    assert added.returncode == 0, added.stderr
    return re.search(r'Sense: 0x([0-9a-f]{64})', added.stdout).group(1)


def entry(tmp_path, sense_hash):
    return tmp_path / 'bb' / 'pool' / 'glossary' / sense_hash[:2] / sense_hash[2:] / 'entry.json'


def test_senses_are_content_addressed_and_listed(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    count = sense(pool, 'amount@eng', 'How many there are.')
    assert money != count and sense(pool, 'amount@eng', '  A sum of money.  ') == money
    assert json.loads(entry(tmp_path, money).read_text()) == {
        'lang': 'eng', 'identifier': 'amount', 'definition': 'A sum of money.', 'comment': ''}
    listed = pool.bb('glossary', 'amount@eng').stdout
    assert f'0x{money}' in listed and f'0x{count}' in listed
    assert 'No sense' in pool.bb('glossary', 'amount@fra').stdout


def test_identifiers_are_normalized_as_python_reads_them(tmp_path):
    pool = Pool(tmp_path)
    ligature = sense(pool, 'ﬁle@eng', 'A file.')
    assert json.loads(entry(tmp_path, ligature).read_text())['identifier'] == 'file'
    assert f'0x{ligature}' in pool.bb('glossary', 'file@eng').stdout


def test_what_is_not_an_identifier_is_refused(tmp_path):
    pool = Pool(tmp_path)
    for identifier in ('a-b@eng', 'for@eng', '../x@eng', 'amount'):
        assert pool.bb('glossary', 'new', identifier, 'x').returncode == 1
    assert pool.bb('glossary', 'new', 'amount@eng', '   ').returncode == 1


def test_an_altered_sense_is_not_offered(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    entry(tmp_path, money).write_text(entry(tmp_path, money).read_text().replace('money', 'time'))
    assert 'No sense' in pool.bb('glossary', 'amount@eng').stdout


def test_a_signed_sense_says_so(tmp_path):
    pool = Pool(tmp_path)
    key = tmp_path / 'key'
    import subprocess
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    assert pool.bb('whoami', 'email', 'me@example.org').returncode == 0
    assert pool.bb('whoami', 'signing-key', str(key)).returncode == 0
    money = sense(pool, 'amount@eng', 'A sum of money.')
    assert (entry(tmp_path, money).parent / 'entry.json.sig').exists()
    assert 'signed: trusted' in pool.bb('glossary', 'amount@eng').stdout
