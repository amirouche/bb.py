"""lineage_continue and lineage_follows_build: what a rewrite carries over from the version it continues."""
import bb

DEP_A, DEP_B, DEP_C = ('a' * 64, 'b' * 64, 'c' * 64)


def dated(day):
    return {'created': f'2026-01-{day:02d}T00:00:00Z', 'name': 'x', 'email': 'x@example.org'}


def make(code, lang='eng', docstring='', names=None, aliases=None, comment='', markdown='', pinned=None, terms=None,
         previous=None, relation='add', day=1):
    """A function, one mapping of it and a step with a chosen date; returns (hash, mapping, step)."""
    prepared = bb.code_prepare_source(code, lang)
    func = bb.code_compute_function_hash(prepared['normalized_code'])
    bb.object_save(func, prepared['normalized_code'])
    mapping = bb.mapping_save(func, lang, docstring or prepared['docstring'], names or prepared['name_mapping'],
                              aliases if aliases is not None else prepared['alias_mapping'], comment, markdown,
                              pinned=pinned, terms=terms)
    step = bb.lineage_save(previous, func, lang, mapping, relation, comment, metadata=dated(day))
    return func, mapping, step


def code(k):
    return f'def one(n):\n    return n + {k}\n'


def new_steps(func):
    steps = bb.lineage_index()['steps']
    return {(steps[s]['lang'], steps[s]['name']): steps[s] for s in bb.lineage_steps_on(func) if steps[s]['from']}


def with_comment(func, comment):
    steps = bb.lineage_index()['steps']
    return [steps[s] for s in bb.lineage_steps_on(func) if steps[s]['comment'] == comment]


def test_every_name_moves_to_the_new_function_with_its_mapping_renamed_through_the_map(mock_bb_dir):
    old, mapping, step = make(code(1), docstring='Doc.', names={'_bb_v_0': 'one', '_bb_v_1': 'n'},
                              aliases={DEP_A: 'helper'}, markdown='# md', pinned=[DEP_B], terms={'one': DEP_C})
    french = bb.mapping_save(old, 'fra', 'Fr.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {DEP_A: 'aide'}, 'fr')
    french_step = bb.lineage_save(None, old, 'fra', french, 'add', 'fr', metadata=dated(2))
    new, _, _ = make(code(2))

    assert bb.lineage_continue(old, new, 'swap', {DEP_A: DEP_C, DEP_B: DEP_A}) == 'new'

    moved = new_steps(new)
    english, fra = moved[('eng', 'one')], moved[('fra', 'un')]
    assert (english['from'], english['relation'], english['comment']) == (step, 'refactor', 'swap')
    assert (fra['from'], fra['relation'], fra['comment']) == (french_step, 'refactor', 'swap')
    data = bb.mapping_load_json(new, 'eng', english['mapping'])
    assert (data['docstring'], data['name_mapping'], data['alias_mapping'], data['markdown']) == (
        'Doc.', {'_bb_v_0': 'one', '_bb_v_1': 'n'}, {DEP_C: 'helper'}, '# md')
    assert (data['pinned'], data['terms'], data['comment']) == ([DEP_A], {'one': DEP_C}, 'swap')
    data = bb.mapping_load_json(new, 'fra', fra['mapping'])
    assert (data['docstring'], data['name_mapping'], data['alias_mapping']) == (
        'Fr.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {DEP_C: 'aide'})
    assert english['mapping'] != fra['mapping']


def test_the_relation_is_the_one_asked_for_and_a_name_that_keep_refuses_stays(mock_bb_dir):
    old, _, step = make(code(1))
    french = bb.mapping_save(old, 'fra', 'Fr.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {})
    bb.lineage_save(None, old, 'fra', french, 'add', metadata=dated(2))
    new, _, _ = make(code(2))

    bb.lineage_continue(old, new, 'c', relation='edit', keep=lambda record: record['lang'] == 'eng')

    assert {key: s['relation'] for key, s in new_steps(new).items()} == {('eng', 'one'): 'edit'}


def test_a_name_whose_mapping_is_missing_is_left_and_the_others_still_move(mock_bb_dir):
    old, mapping, step = make(code(1))
    french = bb.mapping_save(old, 'fra', 'Fr.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {})
    bb.lineage_save(None, old, 'fra', french, 'add', metadata=dated(2))
    new, _, _ = make(code(2))
    [path] = (bb.storage_mapping_directory(old) / 'fra').glob('*.json')
    path.unlink()
    bb.storage_cache_clear()

    assert bb.lineage_continue(old, new, 'c') == 'new'

    assert sorted(new_steps(new)) == [('eng', 'one')]


def test_continuing_to_an_older_version_is_a_restore_and_says_so(mock_bb_dir):
    first, _, first_step = make(code(1))
    second, _, _ = make(code(2), previous=first_step, relation='edit', day=2)

    assert bb.lineage_continue(second, first, 'back', relation='refactor') == 'restored'

    [restored] = [s for s in new_steps(first).values() if s['comment'] == 'back']
    assert restored['relation'] == 'restore'


def test_a_function_that_is_current_nowhere_continues_from_the_latest_step_of_each_name(mock_bb_dir):
    old, first_mapping, first_step = make(code(1), docstring='first', day=1)
    elsewhere, _, away = make(code(5), previous=first_step, relation='edit', day=2)
    # old comes back, with another docstring, then goes away again: two steps on old, one name
    again_mapping = bb.mapping_save(old, 'eng', 'again', {'_bb_v_0': 'one', '_bb_v_1': 'n'}, {})
    again = bb.lineage_save(away, old, 'eng', again_mapping, 'restore', metadata=dated(3))
    make(code(6), previous=again, relation='edit', day=4)
    assert not [s for s in bb.lineage_steps_on(old) if s in bb.lineage_index()['current']]
    new, _, _ = make(code(2))

    bb.lineage_continue(old, new, 'c')

    [moved] = [s for s in new_steps(new).values() if s['comment'] == 'c']
    assert moved['from'] == again
    assert bb.mapping_load_json(new, 'eng', moved['mapping'])['docstring'] == 'again'


def test_what_a_new_step_follows_is_asked_of_the_caller_or_built_from_the_code(mock_bb_dir):
    dep, _, dep_step = make(code(1))
    newer_dep, _, newer_step = make(code(3), previous=dep_step, relation='edit', day=2)
    caller_code = f"import bb\nhelper = bb.ref('0x{dep}')\n\n\ndef caller(n):\n    return helper(n)\n"
    old, _, _ = make(caller_code)
    new_code = f"import bb\nhelper = bb.ref('0x{newer_dep}')\n\n\ndef caller(n):\n    return helper(n) + 1\n"
    new, _, _ = make(new_code)

    bb.lineage_continue(old, new, 'c', {dep: newer_dep})
    [without] = with_comment(new, 'c')
    assert without['follows'] == {newer_dep: newer_step}  # built from the code, as a save does

    other, _, other_step = make(code(9), day=2)
    bb.lineage_continue(old, new, 'asked', {dep: newer_dep}, follows={newer_dep: other_step, other: other_step})
    [asked] = with_comment(new, 'asked')
    assert asked['follows'] == {newer_dep: other_step}  # only what the new code uses, as the caller says


def test_a_pinned_use_follows_nothing_and_each_other_use_follows_a_step_in_the_language(mock_bb_dir):
    pinned, _, pinned_step = make(code(1))
    free, free_mapping, free_step = make(code(2))
    french = bb.mapping_save(free, 'fra', 'Fr.', {'_bb_v_0': 'un', '_bb_v_1': 'n'}, {})
    free_french = bb.lineage_save(None, free, 'fra', french, 'add', metadata=dated(2))
    text = (f"import bb\nfirst = bb.ref('0x{pinned}')\nsecond = bb.ref('0x{free}')\n\n\n"
            "def caller(n):\n    return first(n) + second(n)\n")
    prepared = bb.code_prepare_source(text, 'eng')
    caller = bb.code_compute_function_hash(prepared['normalized_code'])
    bb.object_save(caller, prepared['normalized_code'])
    mapping = bb.mapping_save(caller, 'fra', 'Fr.', prepared['name_mapping'], prepared['alias_mapping'], pinned=[pinned])

    assert bb.lineage_follows_build(caller, 'fra', mapping, None) == {free: free_french}
    assert bb.lineage_follows_build(caller, 'fra', mapping, None) != {free: free_step}
    assert bb.lineage_follows_build('f' * 64, 'fra', mapping, None) == {}
