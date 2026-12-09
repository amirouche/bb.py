"""Drafts and resolution in states the command line cannot easily reach: several ends, several languages, a terminal."""
import pytest

import bb
from tests.conftest import code, dated, make


def mapping_in(func, lang, name):
    return bb.mapping_save(func, lang, '', {'_bb_v_0': name, '_bb_v_1': 'n'}, {})


def other_name(func, lang, name, day=2):
    """func gets a second name, in lang."""
    return bb.lineage_save(None, func, lang, mapping_in(func, lang, name), 'add', metadata=dated(day))


def used(func):
    return f"import bb\nleaf = bb.ref('{func}')\n\n\ndef app(n):\n    return leaf(n)\n"


def test_a_lineage_with_two_ends_lists_them_and_is_written_by_name(mock_bb_dir):
    first, _, step = make(code(1))
    left, _, _ = make(code(2), previous=step, relation='edit', day=2)
    right, _, _ = make(code(3), previous=step, relation='edit', day=3)
    ends = sorted((left, right))

    text = bb.code_show_pool_names(used(first), 'eng')

    lines = text.splitlines()
    assert lines[0] == 'import bb'
    assert lines[1] == f'# bb: the lineage of {bb.hash_short(first, 12)}... has 2 ends: saving asks which (or --pick)'
    assert [line.split()[2] for line in lines[2:4]] == [f'{bb.hash_short(h, 12)}...' for h in ends]
    assert all(line.startswith('# bb:   0xsha256x') for line in lines[2:4])
    assert lines[4] == "leaf = bb.resolve('one')"
    assert text.endswith("\n\n\ndef app(n):\n    return leaf(n)\n")


def test_ends_that_have_no_name_in_the_draft_language_are_written_with_the_one_you_know_first(mock_bb_dir):
    first, _, step = make(code(1))
    left, _, _ = make(code(2), lang='fra', names={'_bb_v_0': 'gauche', '_bb_v_1': 'n'}, previous=step, relation='edit', day=2)
    right, _, _ = make(code(3), lang='fra', names={'_bb_v_0': 'droite', '_bb_v_1': 'n'}, previous=step, relation='edit', day=3)
    for func, name, day in ((left, 'izquierda', 2), (right, 'derecha', 3)):  # the same ends, named in Spanish too
        bb.lineage_save(step, func, 'spa', mapping_in(func, 'spa', name), 'edit', metadata=dated(day))

    def written(languages):
        bb.storage_write_config({'user': {'name': 'x', 'email': 'x@example.org', 'signing_key': '',
                                          'languages': languages}})
        return bb.code_show_pool_names(used(first), 'eng').splitlines()[4]

    def first_end_in(lang):
        # Which of the two ends is named is fixed by their (content-addressed) steps, not chosen by the draft
        steps = bb.lineage_index()['steps']
        return next(steps[s]['name'] for s in bb.lineage_end_steps(first, 'eng', 'leaf') if steps[s]['lang'] == lang)

    assert first_end_in('spa') in ('izquierda', 'derecha') and first_end_in('fra') in ('gauche', 'droite')
    assert written(['spa', 'fra']) == f"leaf = bb.resolve('{first_end_in('spa')}@spa')"
    # no preference among its languages: the first alphabetically
    assert written(['eng']) == f"leaf = bb.resolve('{first_end_in('fra')}@fra')"


def test_a_single_end_with_no_name_in_the_draft_language_takes_the_language_you_know_first(mock_bb_dir):
    func, _, _ = make(code(1), lang='fra', names={'_bb_v_0': 'feuille', '_bb_v_1': 'n'})
    other_name(func, 'spa', 'hoja')
    source = f"leaf = bb.ref('{func}')\n\n\ndef app(n):\n    return leaf(n)\n"
    bb.storage_write_config({'user': {'name': 'x', 'email': 'x@example.org', 'signing_key': '', 'languages': ['spa']}})

    assert bb.code_show_pool_names(source, 'eng') == "import bb\nleaf = bb.resolve('hoja@spa')\n\n\ndef app(n):\n    return leaf(n)\n"

    bb.storage_write_config({'user': {'name': 'x', 'email': 'x@example.org', 'signing_key': '', 'languages': []}})
    assert "bb.resolve('feuille@fra')" in bb.code_show_pool_names(source, 'eng')  # no preference: the first alphabetically


def test_a_pinned_reference_is_a_hash_the_name_in_another_language_is_the_one_said(mock_bb_dir):
    old, _, step = make(code(1), lang='fra', names={'_bb_v_0': 'feuille', '_bb_v_1': 'n'})
    new, _, _ = make(code(2), lang='fra', names={'_bb_v_0': 'feuille', '_bb_v_1': 'n'}, previous=step, relation='edit', day=2)
    source = f"import bb\nleaf = bb.ref('{old}')\n\n\ndef app(n):\n    return leaf(n)\n"

    pinned = bb.code_show_pool_names(source, 'eng', pinned=[old])
    assert pinned == (f"import bb\n# bb: pinned; the current feuille is {bb.hash_short(new, 12)}...\n"
                      f"leaf = bb.ref('{old}')\n\n\ndef app(n):\n    return leaf(n)\n")
    assert bb.code_show_pool_names(source, 'eng', pinned=set()).splitlines()[1].startswith('# bb: out of date')
    assert bb.code_show_pool_names(source, 'eng', pinned=iter([old])).splitlines()[1].startswith('# bb: pinned')


def test_a_reference_with_no_current_version_says_so_and_a_draft_without_import_gets_one(mock_bb_dir):
    gone, _, _ = make(code(1))
    bb.lineage_index()  # a function that is no step's current version: nothing follows it
    text = bb.code_show_pool_names(f"leaf = bb.ref('{bb.hash_format_id('e' * 64)}')\n\n\ndef app(n):\n    return leaf(n)\n", 'eng')
    assert text == (f"import bb\n# bb: {bb.hash_short(bb.hash_format_id('e' * 64), 12)}... has no name and no current version\n"
                    f"leaf = bb.ref('{bb.hash_format_id('e' * 64)}')\n\n\ndef app(n):\n    return leaf(n)\n")


def test_without_a_binding_the_import_stands_alone_above_the_note(mock_bb_dir):
    func, _, _ = make(code(1))
    source = f"def app(n):\n    return bb.ref('{func}')(n)\n"

    assert bb.code_show_pool_names(source, 'eng') == (
        "import bb\n\n# bb: a reference inside the function stays on its version: to follow it, bind it here "
        f"(NAME = bb.resolve(\"NAME\")) and use NAME\ndef app(n):\n    return bb.ref('{func}')(n)\n")
    decorated = f"@decorator\ndef app(n):\n    return bb.ref('{func}')(n)\n"
    assert bb.code_show_pool_names(decorated, 'eng').splitlines()[2:4] == [
        '# bb: a reference inside the function stays on its version: to follow it, bind it here '
        '(NAME = bb.resolve("NAME")) and use NAME', '@decorator']
    assert bb.code_show_pool_names('def broken(:', 'eng') == 'def broken(:'


def test_two_functions_answering_to_a_name_are_asked_at_the_terminal_and_the_answer_is_kept(mock_bb_dir, monkeypatch):
    one, _, _ = make(code(1))
    two, _, _ = make(code(2))
    asked = []

    def choose(question, options):
        asked.append((question, options))
        return 1

    monkeypatch.setattr(bb, 'helper_at_terminal', lambda: True)
    monkeypatch.setattr(bb, 'helper_ask_choice', choose)
    picks = {}
    text = 'import bb\nleaf = bb.resolve("one")\n\n\ndef app(n):\n    return leaf(n)\n'

    resolved_text, resolved = bb.code_resolve_pool_names(text, 'eng', 'draft.py', picks=picks)

    [(question, options)] = asked
    assert question == "draft.py, line 2: 2 functions answer to 'one' (bb search query one tells them apart):"
    chosen = resolved['one']
    [other] = {one, two} - {chosen}
    assert [option.split()[0] for option in options] == [f'{bb.hash_short(other, 12)}...', f'{bb.hash_short(chosen, 12)}...']  # the second was answered
    assert picks == {'one': chosen}
    assert resolved_text.splitlines()[1] == f"leaf = bb.ref('{chosen}')"
    # An answer given is kept: the same text is not asked about again
    bb.code_resolve_pool_names(text, 'eng', 'draft.py', picks=picks)
    assert len(asked) == 1
    # Without a terminal, or told not to ask, it is refused with a --pick for each
    monkeypatch.setattr(bb, 'helper_at_terminal', lambda: False)
    with pytest.raises(ValueError) as refused:
        bb.code_resolve_pool_names(text, 'eng', 'draft.py')
    assert "line 2: 2 functions answer to 'one'; say which with --pick (bb search query one tells them apart):" in str(refused.value)
    monkeypatch.setattr(bb, 'helper_at_terminal', lambda: True)
    with pytest.raises(ValueError):
        bb.code_resolve_pool_names(text, 'eng', 'draft.py', ask=False)
    assert len(asked) == 1


def test_a_pick_that_matches_several_functions_says_several_and_every_problem_is_listed(mock_bb_dir, monkeypatch):
    make(code(1))
    make(code(2))
    # a typed prefix has six digits at least, which two functions never share: let this one match them all
    monkeypatch.setattr(bb, 'hash_match', lambda typed, ids: sorted(ids))
    text = ('import bb\nfirst = bb.resolve("one")\nsecond = bb.resolve("nothing")\nthird = bb.resolve("none@fra")\n\n\n'
            'def app(n):\n    return first(n) + second(n) + third(n)\n')

    with pytest.raises(ValueError) as refused:
        bb.code_resolve_pool_names(text, 'eng', 'draft.py', picks={'one': '0xsha256xabcdef'})

    lines = str(refused.value).splitlines()
    assert lines[1].startswith("  line 2: --pick=one=0xsha256xabcdef names several of the functions called 'one':")
    assert "  line 3: no function called 'nothing' in eng (nor in your other languages)" in lines
    assert "  line 4: no function called 'none' in fra" in lines
    assert lines.index("  line 3: no function called 'nothing' in eng (nor in your other languages)") > 2


def test_a_name_resolved_differently_in_two_languages_is_kept_with_its_language(mock_bb_dir):
    english, _, _ = make(code(1))
    french, _, _ = make(code(2), lang='fra', names={'_bb_v_0': 'one', '_bb_v_1': 'n'})
    text = ('import bb\nfirst = bb.resolve("one@eng")\nsecond = bb.resolve("one@fra")\n\n\n'
            'def app(n):\n    return first(n) + second(n)\n')

    resolved_text, resolved = bb.code_resolve_pool_names(text, 'eng')

    assert resolved == {'one': english, 'one@fra': french}
    assert resolved_text.splitlines()[1:3] == [f"first = bb.ref('{english}')", f"second = bb.ref('{french}')"]


def test_pinned_may_be_any_iterable_read_once_for_every_binding(mock_bb_dir):
    a, _, _ = make(code(1))
    b, _, _ = make(code(2))
    source = f"import bb\nfirst = bb.ref('{a}')\nsecond = bb.ref('{b}')\n\n\ndef app(n):\n    return first(n) + second(n)\n"

    text = bb.code_show_pool_names(source, 'eng', pinned=iter([b, a]))

    assert text == source  # both stay as they are: neither has a newer version
