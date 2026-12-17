"""bb --help is the module docstring, and the command line takes exactly what it says."""
import re

import pytest

import bb
from tests.conftest import cli_run
from tests.test_import_by_name import Pool


def usage_commands():
    """{command: its options} as the usage text lists them."""
    commands, current = {}, []
    usage = bb.__doc__.split('\nSETUP\n')[1].split('\nTERMS\n')[0]
    for line in usage.splitlines():
        if line.startswith('  bb '):
            words = []
            for word in line.split()[1:]:
                if not re.fullmatch(r'[a-z][a-z-]*', word):
                    break
                words.append(word)
            command = tuple(words[:2])
            if command not in bb.CLI_COMMANDS:
                command = tuple(words[:1])
            commands.setdefault(command, {})
            current = [command]
        elif line.startswith('    --'):
            option, _, value = line.split()[0].partition('=')
            commands[current[0]][option] = value or None
    return commands


def test_usage_text_and_parser_list_the_same_commands_and_options():
    taken = {command: {option: kind and kind.removesuffix('...') for option, kind in spec[3].items()}
             for command, spec in bb.CLI_COMMANDS.items()}
    assert usage_commands() == taken


@pytest.mark.parametrize('args', [[], ['--help'], ['edit', '--help'], ['trust', 'add', '--help']])
def test_help_prints_the_usage_text(args):
    result = cli_run(args)
    assert result.returncode == 0 and result.stdout.strip() == bb.__doc__.strip()


@pytest.mark.parametrize('group', ['whoami', 'review', 'glossary', 'search', 'trust', 'worklog', 'anchor', 'hooks'])
def test_a_group_alone_prints_the_usage_text_and_fails(group):
    result = cli_run([group])
    assert result.returncode == 1 and result.stderr.strip() == bb.__doc__.strip()


@pytest.mark.parametrize('args, said', [
    (['bogus'], "unknown command 'bogus'"),
    (['add'], 'an argument is missing'),
    (['show', 'a', 'b'], "unexpected argument 'b'"),
    (['show', 'a', '--json'], 'no option --json'),
    (['edit', 'f@eng', '--comment', 'fix'], '--comment=TEXT'),
    (['edit', 'f@eng', '-m', 'fix'], 'write --comment=TEXT'),
    (['worklog', 'new', '-m', 'x'], 'write --message=TEXT'),
    (['search', 'query', '--json=1'], '--json takes no value'),
    (['search', 'near', 'a@eng', '--limit=x'], '--limit takes a number'),
    (['scratchpad', 'app@eng', '--update=app@eng'], 'save first, then bb update'),
    (['edit', 'f@eng', '--refactor=app@eng'], 'bb refactor 0xAPP'),
    (['edit', 'f@eng', '--show'], '--preview'),
    (['search', 'word'], 'bb search query'),
    (['search', '--outdated'], 'bb search query'),
    (['search', '--near=a@eng'], 'bb search near'),
    (['run', 'f', '-5'], 'bb run FUNCTION -- -5'),
    (['run', 'f', '-r'], 'bb run FUNCTION -- -r'),
    (['reviews', 'f'], 'bb review list'),
    (['rm', 'f'], 'bb remove'),
    (['log'], 'bb history'),
    (['latest', 'f'], 'bb search resolve'),
    (['search', 'resolve', 'f', 'eng'], "unexpected argument 'eng'"),
    (['review', 'f'], 'bb review do'),
    (['glossary', 'a@eng'], 'bb glossary show'),
    (['glossary', '--synonyms'], 'bb glossary synonyms'),
    (['anchor', '--status'], 'bb anchor status'),
])
def test_what_does_not_fit_is_refused(args, said):
    result = cli_run(args)
    assert result.returncode == 1 and said in result.stderr, result.stderr


def test_after_two_dashes_everything_is_an_argument():
    command, arguments, options = bb.cli_parse(['run', 'f', '--', '-5', '--help=x'])
    assert (command, arguments, options) == (('run',), ['f', '-5', '--help=x'], {})


def test_skills_lists_every_command():
    result = cli_run(['skills'])
    assert result.returncode == 0
    for command in bb.CLI_COMMANDS:
        if command != ('skills',):
            assert any(f"`bb {' '.join(command)}`" in line for line in result.stdout.splitlines()
                       if line.startswith('## '))


def test_a_printed_pick_works_when_pasted_back(tmp_path):
    pool = Pool(tmp_path)
    for body in ('return n + 1', 'return n * 10'):
        pool.add('helper', f'def helper(n):\n    """{body}."""\n    {body}\n')
    code = 'import bb\nhelper = bb.resolve("helper")\n\n\ndef user(n):\n    """Use."""\n    return helper(n)\n'
    refused = pool.add('user', code)
    hint = re.search(r'--pick=helper=0xsha256x[0-9a-f]+', refused.stderr).group()
    assert refused.returncode == 1 and pool.bb('add', f'{tmp_path}/user_eng.py@eng', hint).returncode == 0


def test_a_printed_term_works_when_pasted_back(tmp_path):
    pool = Pool(tmp_path)
    for definition in ('money owed by a customer', 'number of people in a room'):
        assert pool.bb('glossary', 'new', 'total@eng', definition, '--force').returncode == 0
    warned = pool.add('echo', 'def echo(total):\n    """Echo."""\n    return total\n')
    hint = re.search(r'--term=total=0xsha256x[0-9a-f]+', warned.stdout + warned.stderr).group()
    saved = pool.bb('add', f'{tmp_path}/echo_eng.py@eng', hint)
    assert saved.returncode == 0, saved.stderr


def test_skills_is_written_for_users_not_from_the_code():
    """bb skills prints handler docstrings: no Args/Returns blocks, parameters or internal names leak into it"""
    out = cli_run(['skills']).stdout
    for leaked in ('Args:', 'Returns:', 'Raises:', 'Tuple of', 'what_hash', 'hash_only', 'file_path_with_lang',
                   'search_near_rank', 'glossary_close', 'REVIEW_ACKS', 'lineage_removal'):
        assert leaked not in out, leaked
    # A hash is always written 0x, in examples too
    assert not re.search(r'(?<![0-9a-zA-Z_x])[0-9a-f]{6,}\.\.\.@', out)
    assert not re.search(r'(?<!0x)sha256x[0-9a-f]', out)
    for variable in ('BB_DIRECTORY', 'BB_STATE_DIRECTORY', 'BB_OTS'):
        assert variable in out and variable in bb.__doc__


def test_skills_does_not_say_functions_are_signed():
    out = cli_run(['skills']).stdout
    assert 'A function itself is not signed' in out
    assert '(ssh-keygen): functions' not in out and 'signed among the function' not in out
