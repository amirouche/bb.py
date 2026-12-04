"""bb --help is the module docstring, and the command line takes exactly what it says."""
import re

import pytest

import bb
from tests.conftest import cli_run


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


@pytest.mark.parametrize('group', ['whoami', 'review', 'glossary', 'search', 'trust', 'worklog', 'anchor'])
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
    (['scratchpad', 'pad.md', '--update=app@eng'], 'save first, then bb update'),
    (['edit', 'f@eng', '--refactor=app@eng'], 'bb refactor 0xAPP'),
    (['search', 'word'], 'bb search query'),
    (['search', '--outdated'], 'bb search query'),
    (['search', '--near=a@eng'], 'bb search near'),
    (['run', 'f', '-5'], 'bb run FUNCTION -- -5'),
    (['run', 'f', '-r'], 'bb run FUNCTION -- -r'),
    (['reviews', 'f'], 'bb review list'),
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
