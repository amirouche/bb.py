"""code_save (bb add): the mapping it returns, the step it records and when it records none."""
import bb

ONE = 'def one(n):\n    """One."""\n    return n + 1\n'


def save(source, lang='eng', comment='', terms=None):
    prepared = bb.code_prepare_source(source, lang)
    func = bb.code_compute_function_hash(prepared['normalized_code'])
    mapping = bb.code_save(func, lang, prepared['normalized_code'], prepared['docstring'], prepared['name_mapping'],
                           prepared['alias_mapping'], comment, terms=terms)
    return func, mapping


def steps(func):
    index = bb.lineage_index()['steps']
    return sorted((index[s] for s in bb.lineage_steps_on(func)), key=lambda step: step['relation'])


def test_the_mapping_hash_is_returned_and_the_comment_is_on_the_mapping_and_the_step(mock_bb_dir):
    func, mapping = save(ONE, comment='first')

    assert bb.hash_is_id(mapping) and bb.mapping_load_json(func, 'eng', mapping)['docstring'] == 'One.'
    [step] = steps(func)
    assert (step['relation'], step['mapping'], step['comment'], step['name']) == ('add', mapping, 'first', 'one')
    assert bb.mapping_load_json(func, 'eng', mapping)['comment'] == 'first'


def test_adding_the_same_mapping_again_changes_nothing(mock_bb_dir):
    func, mapping = save(ONE, comment='first')

    again = save(ONE, comment='first')

    assert again == (func, mapping)
    assert len(steps(func)) == 1


def test_a_new_mapping_of_the_same_name_is_a_new_step_with_its_own_comment(mock_bb_dir):
    func, first = save(ONE, comment='first')

    func2, second = save(ONE.replace('One.', 'Un.'), comment='second')

    assert func2 == func and second != first
    assert sorted((s['relation'], s['comment']) for s in steps(func)) == [('add', 'first'), ('add', 'second')]


def test_a_new_sense_for_a_name_is_a_document_step_after_the_one_it_changes_and_keeps_its_comment(mock_bb_dir):
    func, first = save(ONE, comment='first')
    sense, _ = bb.glossary_save('eng', 'one', 'the first number after zero')

    func2, second = save(ONE, comment='linked', terms={'one': sense})

    assert func2 == func and second != first
    by_relation = {s['relation']: s for s in steps(func)}
    assert set(by_relation) == {'add', 'document'}
    assert by_relation['document']['comment'] == 'linked'
    assert by_relation['document']['from'] == bb.lineage_step_id(by_relation['add'])
    assert by_relation['document']['mapping'] == second
    assert bb.mapping_load_json(func, 'eng', second)['terms'] == {'one': sense}


def test_a_link_with_other_changes_is_a_new_name_step_not_a_document(mock_bb_dir):
    func, first = save(ONE, comment='first')
    sense, _ = bb.glossary_save('eng', 'one', 'the first number after zero')

    func2, second = save(ONE.replace('One.', 'Un.'), comment='both', terms={'one': sense})

    assert sorted(s['relation'] for s in steps(func)) == ['add', 'add']


def test_a_comment_alone_does_not_make_a_link_only_change(mock_bb_dir):
    func, first = save(ONE, comment='first')
    sense, _ = bb.glossary_save('eng', 'one', 'the first number after zero')
    save(ONE, comment='first, said otherwise')  # same mapping but its comment: another mapping, an add

    assert sorted(s['relation'] for s in steps(func)) == ['add', 'add']
    save(ONE, comment='linked', terms={'one': sense})
    assert 'document' in {s['relation'] for s in steps(func)}
