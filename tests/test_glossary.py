"""bb glossary: senses of identifiers, per language."""
import json
import re

import pytest

import bb
from tests.test_import_by_name import Pool, hash_of


def test_terms_move_the_mapping_hash_only_when_present():
    args = ('doc', {'_bb_v_0': 'f'}, {}, '')
    bare = bb.code_compute_mapping_hash(*args)
    assert bb.code_compute_mapping_hash(*args, terms={}) == bare
    assert bb.code_compute_mapping_hash(*args, terms={'f': bb.hash_format_id('a' * 64)}) != bare
    assert 'terms' not in bb.mapping_build('h', 'eng', *args, terms={})


def test_terms_that_name_no_sense_are_refused():
    for terms in ([], {'f': 'x'}, {'a b': bb.hash_format_id('a' * 64)}, {'f': 3}):
        with pytest.raises(bb.MappingAlteredError):
            bb.glossary_check_terms(terms)


def sense(pool, identifier, definition, *args):
    added = pool.bb('glossary', 'new', identifier, definition, '--force', *args)
    assert added.returncode == 0, added.stderr
    return re.search(r'Sense: (0xsha256x[0-9a-f]{64})', added.stdout).group(1)


def entry(tmp_path, sense_hash):
    """The sense marker; its language stays in the record, not in the path."""
    return tmp_path / 'bb' / bb.hash_path(sense_hash) / 'sense.json'


CHARGE = 'def charge(amount):\n    """Charge."""\n    return amount\n'


def add(pool, tmp_path, code, *args):
    source = tmp_path / 'source.py'
    source.write_text(code)
    return pool.bb('add', f'{source}@eng', *args)


def terms_of(tmp_path, func_hash):
    """The terms of each mapping of a function."""
    return [m.get('terms', {}) for m in mapping_files(tmp_path, func_hash).values()]


def mapping_files(tmp_path, func_hash, lang='eng'):
    directory = tmp_path / 'bb' / bb.hash_path(func_hash) / lang
    return {bb.storage_id_from_path(p): json.loads(p.read_text())
            for p in directory.glob('*/*/mapping.json')}


def step_records(tmp_path):
    """Lineage records with the routing fields derived from their mappings."""
    root = tmp_path / 'bb' / 'sha256'
    mappings = {}
    for path in root.glob('*/*/*/*/*/mapping.json'):
        func_hash, lang, mapping_hash = bb.storage_mapping_identity(path)
        mappings[mapping_hash] = (func_hash, lang, json.loads(path.read_text()))
    records = {}
    for path in root.glob('*/*/lineage.json'):
        record = json.loads(path.read_text())
        context = mappings.get(record.get('mapping'))
        if context is not None:
            func_hash, lang, mapping = context
            record.update(function=func_hash, lang=lang,
                          name=mapping.get('name_mapping', {}).get('_bb_v_0', ''))
        records[bb.storage_id_from_path(path)] = record
    return records


def steps_of(tmp_path):
    return list(step_records(tmp_path).values())


def test_a_new_name_with_one_sense_is_linked_once(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    added = add(pool, tmp_path, CHARGE)
    assert added.returncode == 0 and f'Term: amount -> {money}' in added.stdout, added.stderr
    func = hash_of(added)
    assert terms_of(tmp_path, func) == [{'amount': money}]
    # A second sense later changes nothing: the file added again keeps what was settled
    sense(pool, 'amount@eng', 'How many there are.')
    again = add(pool, tmp_path, CHARGE)
    assert again.returncode == 0 and 'Warning' not in again.stderr
    assert terms_of(tmp_path, func) == [{'amount': money}] and len(steps_of(tmp_path)) == 1


def test_several_senses_without_a_terminal_link_nothing_and_never_block(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    sense(pool, 'amount@eng', 'How many there are.')
    added = add(pool, tmp_path, CHARGE)
    assert added.returncode == 0 and f'--term=amount={bb.hash_short(money, 12)}' in added.stderr, added.stderr
    assert terms_of(tmp_path, hash_of(added)) == [{}]


def test_no_glossary_links_nothing(tmp_path):
    pool = Pool(tmp_path)
    sense(pool, 'amount@eng', 'A sum of money.')
    assert terms_of(tmp_path, hash_of(add(pool, tmp_path, CHARGE, '--no-glossary'))) == [{}]


def test_a_term_relinks_with_one_document_step_through_add(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(add(pool, tmp_path, CHARGE))
    money = sense(pool, 'sum@eng', 'A sum of money.')  # any name may take it
    linked = add(pool, tmp_path, CHARGE, f'--term=amount={bb.hash_short(money, 12)}')
    assert linked.returncode == 0, linked.stderr
    assert {'amount': money} in terms_of(tmp_path, func)
    assert sorted(s['relation'] for s in steps_of(tmp_path)) == ['add', 'document']
    unlinked = add(pool, tmp_path, CHARGE, '--term=amount=none')
    assert unlinked.returncode == 0, unlinked.stderr
    assert len(steps_of(tmp_path)) == 3


def test_the_document_step_of_a_relink_comes_after_the_add_step_for_the_same_function_and_language(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(add(pool, tmp_path, CHARGE))
    money = sense(pool, 'sum@eng', 'A sum of money.')
    assert add(pool, tmp_path, CHARGE, f'--term=amount={bb.hash_short(money, 12)}', '--message=link').returncode == 0

    ids = step_records(tmp_path)
    [(first_id, first)] = [(i, s) for i, s in ids.items() if s['relation'] == 'add']
    [(_, linked)] = [(i, s) for i, s in ids.items() if s['relation'] == 'document']
    mappings = mapping_files(tmp_path, func)
    assert linked['from'] == first_id
    assert (linked['function'], linked['lang'], linked['name'], linked['comment']) == (func, 'eng', 'charge', 'link')
    assert mappings[linked['mapping']]['terms'] == {'amount': money}
    assert 'terms' not in mappings[first['mapping']]
    # the relinked mapping is the one `bb show` goes by now: the step made it current
    assert 'term' in pool.bb('show', 'charge@eng').stdout


def test_a_term_relinks_through_edit_and_an_untouched_draft_does_not(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(add(pool, tmp_path, CHARGE))
    money = sense(pool, 'amount@eng', 'A sum of money.')
    draft = tmp_path / 'charge.md'
    pool.bb('edit', 'charge@eng', str(draft))
    assert 'No changes.' in pool.bb('edit', 'charge@eng', str(draft)).stdout
    saved = pool.bb('edit', 'charge@eng', str(draft), f'--term=amount={money}', '--message=link')
    assert saved.returncode == 0, saved.stderr
    assert {'amount': money} in terms_of(tmp_path, func)
    assert sorted(s['relation'] for s in steps_of(tmp_path)) == ['add', 'document']


def test_a_term_for_a_name_or_language_that_is_not_there_is_refused(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    somme = sense(pool, 'amount@fra', 'Une somme.')
    unused = add(pool, tmp_path, CHARGE, f'--term=total={money}')
    assert unused.returncode == 1 and 'total' in unused.stderr
    other = add(pool, tmp_path, CHARGE, f'--term=amount={somme}')
    assert other.returncode == 1 and 'fra' in other.stderr


def test_senses_never_change_the_function_hash(tmp_path):
    pool = Pool(tmp_path)
    bare = hash_of(add(pool, tmp_path, CHARGE, '--no-glossary'))
    sense(pool, 'amount@eng', 'A sum of money.')
    assert hash_of(add(pool, tmp_path, CHARGE)) == bare


def test_show_says_what_names_mean_and_how_to_link_them(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, CHARGE)
    assert '# bb: term' not in pool.bb('show', 'charge@eng').stdout
    money = sense(pool, 'amount@eng', 'A sum of money.')
    shown = pool.bb('show', 'charge@eng').stdout
    assert '# bb: term amount: not linked' in shown and f'--term=amount={bb.hash_short(money, 12)}' in shown
    draft = tmp_path / 'charge.md'
    pool.bb('edit', 'charge@eng', str(draft))
    assert '# bb: term amount: not linked' in draft.read_text()
    previewed =pool.bb('edit', 'charge@eng', str(draft), '--preview', f'--term=amount={money}').stdout
    assert f'# bb: term amount: {bb.hash_short(money, 12)}' in previewed and 'not linked' not in previewed
    assert pool.bb('edit', 'charge@eng', str(draft), f'--term=amount={money}', '--message=link').returncode == 0
    assert f'# bb: term amount: {bb.hash_short(money, 12)}' in pool.bb('show', 'charge@eng').stdout


def test_a_definition_cannot_write_code_into_a_draft(tmp_path):
    pool = Pool(tmp_path)
    sense(pool, 'amount@eng', 'Money.\nimport os', '--message=a\rimport sys')
    add(pool, tmp_path, CHARGE)
    shown = pool.bb('show', 'charge@eng').stdout
    assert not any(line.startswith('import') for line in shown.splitlines())


def test_a_translation_settles_its_own_language_and_saving_it_again_is_a_no_op(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    func = hash_of(add(pool, tmp_path, CHARGE))
    somme = sense(pool, 'montant@fra', 'Une somme.')
    leaf = tmp_path / 'charge.fra.md'
    pool.bb('translate', 'charge@eng', 'fra', str(leaf))
    text = leaf.read_text()
    assert '# bb: term amount: amount@eng: A sum of money.' in text
    leaf.write_text(text.replace('- charge -> \n', '- charge -> facturer\n')
                    .replace('- amount -> \n', '- amount -> montant\n'))
    saved = pool.bb('translate', 'charge@eng', 'fra', str(leaf))
    assert saved.returncode == 0 and f'Term: montant -> {somme}' in saved.stdout, saved.stderr
    assert list(mapping_files(tmp_path, func, 'fra').values())[0]['terms'] == {'montant': somme}
    steps = len(steps_of(tmp_path))
    sense(pool, 'facturer@fra', 'Demander un paiement.')
    again = pool.bb('translate', 'charge@eng', 'fra', str(leaf))
    assert again.returncode == 0 and len(steps_of(tmp_path)) == steps, again.stderr
    refused = pool.bb('translate', 'charge@eng', 'fra', str(leaf), f'--term=montant={money}')
    assert refused.returncode == 1 and 'not of fra' in refused.stderr


def test_reports_log_validate_and_links_kept_by_update(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    add(pool, tmp_path, CHARGE)
    add(pool, tmp_path, 'def refund(price):\n    """Refund."""\n    return -price\n',
        f'--term=price={money}')
    assert 'No homonyms.' in pool.bb('glossary', 'homonyms', 'eng').stdout
    synonyms = pool.bb('glossary', 'synonyms').stdout
    assert 'amount in charge@eng' in synonyms and 'price in refund@eng' in synonyms
    sense(pool, 'amount@eng', 'How many there are.')
    assert 'amount@eng' in pool.bb('glossary', 'homonyms').stdout
    add(pool, tmp_path, 'def count(amount):\n    """Count."""\n    return amount + 1\n')
    assert 'Unlinked: amount in count@eng' in pool.bb('glossary', 'show', 'amount@eng').stdout
    logged = pool.bb('history', f'{money}')
    assert 'amount in charge@eng' in logged.stdout, logged.stderr
    assert pool.bb('validate').returncode == 0
    entry(tmp_path, money).unlink()
    invalid = pool.bb('validate')
    assert invalid.returncode == 1 and 'not in the pool' in invalid.stdout + invalid.stderr


def test_update_keeps_links(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    first = hash_of(pool.edit('double', 'def double(n):\n    """Twice."""\n    return 2 * n\n'))
    add(pool, tmp_path, 'import bb\ndouble = bb.resolve("double")\n\n\ndef charge(amount):\n'
                        '    """Charge."""\n    return double(amount)\n')
    assert pool.edit('double', 'def double(n):\n    """Twice."""\n    return n + n\n').returncode == 0
    updated = pool.bb('update', 'charge@eng', '--message=update')
    assert updated.returncode == 0, updated.stderr
    shown = pool.bb('show', 'charge@eng').stdout
    assert first not in shown and f'# bb: term amount: {bb.hash_short(money, 12)}' in shown


def test_a_relink_with_a_comment_keeps_one_current_mapping(tmp_path):
    pool = Pool(tmp_path)
    add(pool, tmp_path, CHARGE)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    linked = add(pool, tmp_path, CHARGE, f'--term=amount={money}', '--message=link')
    assert linked.returncode == 0, linked.stderr
    assert sorted(s['relation'] for s in steps_of(tmp_path)) == ['add', 'document']
    assert 'Multiple mappings' not in pool.bb('show', 'charge@eng').stdout


def test_an_alias_takes_a_function_pick_and_a_term(tmp_path):
    pool = Pool(tmp_path)
    one = hash_of(pool.edit('double', 'def double(n):\n    """Twice."""\n    return 2 * n\n'))
    other = hash_of(add(pool, tmp_path, 'def double(n):\n    """Twice."""\n    return n + n\n'))
    meaning = sense(pool, 'double@eng', 'Twice as much.')
    caller = ('import bb\ndouble = bb.resolve("double")\n\n\ndef charge(amount):\n'
              '    """Charge."""\n    return double(amount)\n')
    added = add(pool, tmp_path, caller, f'--pick=double={one}', f'--term=double={meaning}')
    assert added.returncode == 0, added.stderr
    assert other != one and f'Import: double -> {one}' in added.stdout
    assert terms_of(tmp_path, hash_of(added)) == [{'double': meaning}]


@pytest.mark.parametrize('argument, said', [
    ('--term=amount=0xsha256xabcdef', 'no sense has that hash'),
    ('--term=amount=abcdef', 'expected NAME=0xHASH'),
    ('--pick=amount=none', 'expected NAME=0xHASH'),  # --pick means functions only
])
def test_a_malformed_or_unknown_term_is_refused(tmp_path, argument, said):
    refused = add(Pool(tmp_path), tmp_path, CHARGE, argument)
    assert refused.returncode == 1 and said in refused.stderr, refused.stderr


def test_a_term_through_scratchpad(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(add(pool, tmp_path, CHARGE))
    money = sense(pool, 'amount@eng', 'A sum of money.')
    saved = pool.pad('charge@eng', f'--term=amount={money}', '--message=link')
    assert saved.returncode == 0, saved.stderr
    assert {'amount': money} in terms_of(tmp_path, func)


def test_a_term_through_translate_tree(tmp_path):
    pool = Pool(tmp_path)
    func = hash_of(add(pool, tmp_path, CHARGE))
    somme = sense(pool, 'somme@fra', 'Une somme.')
    leaf = tmp_path / 'tree.fra.md'
    pool.bb('translate', '--tree', 'charge@eng', 'fra', str(leaf))
    leaf.write_text(leaf.read_text().replace('- charge -> \n', '- charge -> facturer\n')
                    .replace('- amount -> \n', '- amount -> montant\n'))
    saved = pool.bb('translate', '--tree', 'charge@eng', 'fra', str(leaf), f'--term=montant={somme}')
    assert saved.returncode == 0, saved.stdout + saved.stderr
    assert list(mapping_files(tmp_path, func, 'fra').values())[0]['terms'] == {'montant': somme}


def test_senses_are_content_addressed_and_listed(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    count = sense(pool, 'amount@eng', 'How many there are.')
    assert money != count and sense(pool, 'amount@eng', '  A sum of money.  ') == money
    assert json.loads(entry(tmp_path, money).read_text()) == {
        'lang': 'eng', 'identifier': 'amount', 'definition': 'A sum of money.', 'comment': ''}
    listed = pool.bb('glossary', 'show', 'amount@eng').stdout
    assert f'{money}' in listed and f'{count}' in listed
    assert 'No sense' in pool.bb('glossary', 'show', 'amount@fra').stdout


def test_identifiers_are_normalized_as_python_reads_them(tmp_path):
    pool = Pool(tmp_path)
    ligature = sense(pool, 'ﬁle@eng', 'A file.')
    assert json.loads(entry(tmp_path, ligature).read_text())['identifier'] == 'file'
    assert f'{ligature}' in pool.bb('glossary', 'show', 'file@eng').stdout


def test_what_is_not_an_identifier_is_refused(tmp_path):
    pool = Pool(tmp_path)
    for identifier in ('a-b@eng', 'for@eng', '../x@eng', 'amount'):
        assert pool.bb('glossary', 'new', identifier, 'x').returncode == 1
    assert pool.bb('glossary', 'new', 'amount@eng', '   ').returncode == 1


def test_an_altered_sense_is_not_offered(tmp_path):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    entry(tmp_path, money).write_text(entry(tmp_path, money).read_text().replace('money', 'time'))
    assert 'No sense' in pool.bb('glossary', 'show', 'amount@eng').stdout


def test_senses_keep_their_language_in_the_record(tmp_path):
    pool = Pool(tmp_path)
    montant = sense(pool, 'montant@fra', 'Une somme.')
    path = entry(tmp_path, montant)
    assert path.exists() and json.loads(path.read_text())['lang'] == 'fra'
    assert montant in pool.bb('glossary', 'show', 'montant@fra').stdout
    assert 'No sense' in pool.bb('glossary', 'show', 'montant@eng').stdout
    # Moving a sense under another hash makes it invalid in either language.
    misfiled = entry(tmp_path, bb.hash_format_id('0' * 64))
    misfiled.parent.mkdir(parents=True)
    path.rename(misfiled)
    for lang in ('fra', 'eng'):
        assert 'No sense' in pool.bb('glossary', 'show', f'montant@{lang}').stdout


def test_a_signed_sense_says_so(tmp_path):
    pool = Pool(tmp_path)
    key = tmp_path / 'key'
    import subprocess
    subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)], check=True)
    assert pool.bb('whoami', 'email', 'me@example.org').returncode == 0
    assert pool.bb('whoami', 'signing-key', str(key)).returncode == 0
    money = sense(pool, 'amount@eng', 'A sum of money.')
    assert list(entry(tmp_path, money).parent.glob('sense.json.*.sig'))
    assert 'signed: trusted' in pool.bb('glossary', 'show', 'amount@eng').stdout


@pytest.mark.parametrize('identifier, definition', [
    ('amount@eng', 'Something else entirely.'),   # same identifier
    ('Amounts@eng', 'Something else entirely.'),  # close spelling
    ('total@eng', 'A sum of cash.'),              # close wording
])
def test_a_close_sense_is_refused_unless_forced(tmp_path, identifier, definition):
    pool = Pool(tmp_path)
    money = sense(pool, 'amount@eng', 'A sum of money.')
    refused = pool.bb('glossary', 'new', identifier, definition)
    assert refused.returncode == 1
    assert f'--term=NAME={money}' in refused.stderr and '--force' in refused.stderr
    assert len(list((tmp_path / 'bb' / 'sha256').glob('*/*/sense.json'))) == 1
    assert pool.bb('glossary', 'new', identifier, definition, '--force').returncode == 0


def test_an_unlike_sense_another_language_or_the_same_again_needs_no_force(tmp_path):
    pool = Pool(tmp_path)
    sense(pool, 'amount@eng', 'A sum of money.')
    for identifier, definition in (('count@eng', 'The number of items.'),
                                   ('amount@fra', 'A sum of money.'),
                                   ('amount@eng', 'A sum of money.')):
        added = pool.bb('glossary', 'new', identifier, definition)
        assert added.returncode == 0, added.stderr
