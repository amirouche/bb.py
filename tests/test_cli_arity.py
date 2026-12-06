"""How many arguments each command takes, and the constants the ranking and the signatures stand on."""
import pytest

import bb
from tests.test_search_near import near_profile

# (fewest, most) arguments of each command; None: any number. Written out, not read from bb.CLI_COMMANDS,
# so that a changed limit is a failing test; the usage text (bb --help) says the same.
ARGUMENTS = {
    ('init',): (0, 0), ('whoami', 'name'): (0, 1), ('whoami', 'email'): (0, 1), ('whoami', 'signing-key'): (0, 1),
    ('whoami', 'language'): (0, None), ('add',): (1, 1), ('edit',): (1, 2), ('scratchpad',): (1, None),
    ('worklog', 'new'): (0, None), ('worklog', 'translate'): (2, 2), ('worklog', 'list'): (0, 0),
    ('worklog', 'show'): (1, 1), ('run',): (1, None), ('compile',): (1, 1), ('show',): (1, 1),
    ('search', 'query'): (0, None), ('search', 'near'): (1, 1), ('search', 'resolve'): (1, 1),
    ('history',): (0, 1), ('tree',): (1, 1), ('caller',): (1, 1), ('audit',): (0, 0), ('translate',): (2, 3),
    ('glossary', 'new'): (2, 2), ('glossary', 'show'): (1, 1), ('glossary', 'synonyms'): (0, 1),
    ('glossary', 'homonyms'): (0, 1), ('update',): (1, 1), ('refactor',): (3, 4), ('review', 'do'): (1, 1),
    ('review', 'list'): (1, 1), ('trust', 'add'): (2, 2), ('trust', 'remove'): (1, 1), ('trust', 'list'): (0, 0),
    ('trust', 'publish'): (0, 0), ('trust', 'import'): (0, 0), ('anchor', 'stamp'): (0, 1),
    ('anchor', 'upgrade'): (0, 1), ('anchor', 'status'): (0, 1), ('anchor', 'verify'): (0, 1),
    ('anchor', 'snapshots'): (0, 0), ('validate',): (0, 1), ('remove',): (1, 1), ('skills',): (0, 0),
}


def test_every_command_has_its_limits_written_here():
    assert set(ARGUMENTS) == set(bb.CLI_COMMANDS)


@pytest.mark.parametrize('command', sorted(ARGUMENTS))
def test_a_command_takes_only_the_arguments_it_is_written_to_take(command, capsys):
    fewest, most = ARGUMENTS[command]
    name = 'bb ' + ' '.join(command)

    def parse(count):
        return bb.cli_parse([*command, *(f'arg{n}' for n in range(count))])

    for count in range(fewest, (most if most is not None else fewest + 3) + 1):
        parsed_command, arguments, options = parse(count)
        assert (parsed_command, arguments, options) == (command, [f'arg{n}' for n in range(count)], {})

    if fewest:
        with pytest.raises(SystemExit) as raised:
            parse(fewest - 1)
        assert raised.value.code == 1
        assert capsys.readouterr().err == f'Error: {name}: an argument is missing\nSee: bb --help\n'
    if most is not None:
        with pytest.raises(SystemExit) as raised:
            parse(most + 1)
        assert raised.value.code == 1
        assert capsys.readouterr().err == f"Error: {name}: unexpected argument 'arg{most}'\nSee: bb --help\n"


def test_signatures_are_made_in_the_namespace_of_their_kind_of_record():
    """A signature is made for one namespace and never passes for another's: these are part of the format"""
    assert {'mapping': bb.MAPPING_SIGNATURE_NAMESPACE, 'lineage': bb.LINEAGE_SIGNATURE_NAMESPACE,
            'worklog': bb.WORKLOG_SIGNATURE_NAMESPACE, 'worklog message': bb.MESSAGE_SIGNATURE_NAMESPACE,
            'review': bb.REVIEW_SIGNATURE_NAMESPACE, 'glossary': bb.GLOSSARY_SIGNATURE_NAMESPACE} == {
        'mapping': 'bb-mapping', 'lineage': 'bb-lineage', 'worklog': 'bb-worklog',
        'worklog message': 'bb-worklog-message', 'review': 'bb-review', 'glossary': 'bb-glossary'}


def test_a_name_weighs_three_times_a_word_of_the_code_and_a_docstring_twice():
    code = 'def _bb_v_0(_bb_v_1):\n    return _bb_v_1'
    mappings = [{'name_mapping': {'_bb_v_0': 'alpha', '_bb_v_1': 'delta'}, 'docstring': 'gamma'}]

    profile = bb.search_near_profile(code, mappings, [])

    assert dict(profile['terms']) == {'alp': 3, 'lph': 3, 'pha': 3, 'gam': 2, 'amm': 2, 'mma': 2,
                                      'del': 1, 'elt': 1, 'lta': 1}
    assert profile['length'] == 18


def test_a_signal_adds_one_over_sixty_plus_the_rank_to_the_function_it_ranks_first():
    ranked = bb.search_near_rank(near_profile(shingles={1, 2}), {'a': near_profile(shingles={1, 3})})
    assert ranked[0]['score'] == 1 / 61


@pytest.mark.parametrize('short, written', [('-m', '--comment=TEXT'), ('-o', '--output=FILE'), ('-r', '--recursive'),
                                            ('-a', '--all')])
def test_a_short_option_is_refused_with_the_long_one_to_write(short, written, capsys):
    with pytest.raises(SystemExit) as raised:
        bb.cli_parse(['validate', short])
    assert raised.value.code == 1
    assert capsys.readouterr().err == f'Error: there is no {short}: write {written}\nSee: bb --help\n'
