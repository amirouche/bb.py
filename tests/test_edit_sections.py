"""edit_save_section: the step a saved section records, for each thing it can change."""
import bb
from tests.test_lineage_continue import DEP_A, DEP_B, make

DEP = 'def dep(n):\n    return n\n'


def user_of(dep_hash, k=1, name='user'):
    return f'import bb\ndep = bb.ref("0x{dep_hash}")\n\n\ndef {name}(n):\n    """U."""\n    return dep(n) + {k}\n'


def plain(k, name='one'):
    return f'def {name}(n):\n    """One."""\n    return n + {k}\n'


def section(source, lang='eng', parent=None, markdown=''):
    prepared = bb.code_prepare_source(source, lang)
    prepared['hash'] = bb.code_compute_function_hash(prepared['normalized_code'])
    return {'parent': parent, 'markdown': markdown}, prepared


def save(source, parent, lang='eng', comment='c', markdown='', **kwargs):
    given, prepared = section(source, lang, parent, markdown)
    got = bb.edit_save_section(given, prepared, lang, comment, **kwargs)
    return got, prepared['hash']


def record(step):
    return bb.lineage_index()['steps'][step]


def test_a_section_without_a_parent_is_a_new_name_and_saving_it_again_is_the_same_step(mock_bb_dir):
    (step, relation), func = save(plain(1), None)

    assert relation == 'add' and record(step)['comment'] == 'c' and record(step)['from'] is None
    assert save(plain(1), None) == ((step, None), func)  # nothing new: the step already there


def test_each_kind_of_change_has_its_relation_and_comment(mock_bb_dir):
    (first, _), func = save(plain(1), None)

    (doc, relation), same = save(plain(1).replace('One.', 'Un.'), first, comment='says it')
    assert (relation, same) == ('document', func) and record(doc)['from'] == first
    assert record(doc)['comment'] == 'says it' and record(doc)['function'] == func

    (edit, relation), code2 = save(plain(2), doc, comment='plus two')
    assert relation == 'edit' and record(edit)['from'] == doc and record(edit)['function'] == code2
    assert record(edit)['comment'] == 'plus two'

    (back, relation), again = save(plain(1), edit, comment='undo')
    assert (relation, again) == ('restore', func) and record(back)['from'] == edit

    (named, relation), _ = save(plain(2, 'two'), edit, comment='renamed')
    assert relation == 'rename' and record(named)['name'] == 'two' and record(named)['from'] == edit

    (forked, relation), other = save(plain(3), edit, comment='elsewhere', fork=True)
    assert relation == 'fork' and record(forked)['from'] == edit and record(forked)['comment'] == 'elsewhere'
    assert bb.lineage_index()['steps'][edit]['function'] == code2


def test_a_fork_of_nothing_new_still_records_nothing(mock_bb_dir):
    (first, _), func = save(plain(1), None)

    assert save(plain(1), first, fork=True) == ((first, None), func)


def test_a_parent_in_another_language_starts_this_languages_lineage(mock_bb_dir):
    (english, _), func = save(plain(1), None)
    french = 'def un(n):\n    """Un."""\n    return n + 1\n'

    (step, relation), same = save(french, english, lang='fra', comment='fr')

    assert (relation, same) == ('translate', func)
    assert record(step)['lang'] == 'fra' and record(step)['from'] is None and record(step)['name'] == 'un'
    assert save(french, english, lang='fra', comment='fr') == ((step, None), func)


def test_the_unchanged_section_with_no_pick_or_a_parent_of_another_language_returns_the_parent(mock_bb_dir):
    (first, _), func = save(plain(1), None)

    assert save(plain(1), first, unchanged=True) == ((first, None), func)
    assert save(plain(1), first, unchanged=True, picked={DEP_A: DEP_B}) == ((first, None), func)
    french = bb.mapping_save(func, 'fra', 'Un.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {})
    step = bb.lineage_save(None, func, 'fra', french, 'add')
    assert save(plain(1), step, unchanged=True, picked={DEP_A: DEP_B}) == ((step, None), func)
    assert save(plain(1), step, lang='eng', unchanged=True, picked={DEP_A: DEP_B}) == ((step, None), func)
    assert save(plain(1), None, unchanged=True, picked={DEP_A: DEP_B}) == ((None, None), func)


def test_a_pick_that_moves_a_reference_is_a_follow_step_with_the_same_code_and_mapping(mock_bb_dir):
    dep, _, dep_step = make(DEP)
    other, _, other_step = make(DEP.replace('return n', 'return n + 0'))
    (first, _), func = save(user_of(dep), None)
    assert record(first)['follows'] == {dep: dep_step}

    (moved, relation), same = save(user_of(dep), first, comment='moved', unchanged=True, picked={dep: other_step})

    assert (relation, same) == ('follow', func)
    step = record(moved)
    assert (step['from'], step['function'], step['mapping'], step['comment']) == (first, func, record(first)['mapping'], 'moved')
    assert step['follows'] == {dep: other_step}
    # and the same pick again moves nothing
    assert save(user_of(dep), moved, unchanged=True, picked={dep: other_step}) == ((moved, None), func)


def test_a_pick_given_with_a_change_sets_what_the_new_step_follows(mock_bb_dir):
    dep, _, dep_step = make(DEP)
    other, _, other_step = make(DEP.replace('return n', 'return n + 0'))
    (first, _), _ = save(user_of(dep), None)

    # a pick for a function the code does not use is not followed
    (step, relation), _ = save(user_of(dep, 2), first, picked={dep: other_step, other: other_step})

    assert relation == 'edit' and record(step)['follows'] == {dep: other_step}
    (plain_step, _), _ = save(user_of(dep, 3), first)
    assert record(plain_step)['follows'] == {dep: dep_step}


def test_a_pick_alone_on_a_changed_mapping_is_still_a_change_not_a_follow(mock_bb_dir):
    dep, _, dep_step = make(DEP)
    other, _, other_step = make(DEP.replace('return n', 'return n + 0'))
    (first, _), func = save(user_of(dep), None)

    (step, relation), same = save(user_of(dep).replace('U.', 'V.'), first, picked={dep: other_step})

    assert (relation, same) == ('document', func) and record(step)['follows'] == {dep: other_step}
    # same code and mapping with the follows it already has: nothing to record
    (again, relation), _ = save(user_of(dep).replace('U.', 'V.'), step, picked={dep: other_step})
    assert (again, relation) == (step, None)
