"""bb skills: short by default, one topic at a time, and every command line it shows is one bb takes."""
import shlex

import pytest

import bb
from tests.conftest import cli_run


def howto_command_lines():
    """Each command line of the how-tos: an indented line running bb, after VAR=value settings."""
    for identifier, _, answer in bb.SKILLS_HOWTO:
        for line in answer.splitlines():
            words = shlex.split(line) if line.startswith('  ') and not line.startswith('   ') else []
            while words and '=' in words[0] and words[0] != 'bb':
                words.pop(0)
            if words[:1] == ['bb']:
                yield identifier, words[1:words.index('>') if '>' in words else None]


@pytest.mark.parametrize('identifier, words', list(howto_command_lines()))
def test_every_command_line_of_a_howto_is_taken(identifier, words):
    try:
        bb.cli_parse(words)
    except SystemExit as e:
        pytest.fail(f"bb skills {identifier}: bb {' '.join(words)} is refused ({e.code})")


def test_skills_alone_is_short_and_indexes_the_howtos_and_transcripts():
    result = cli_run(['skills'])
    assert result.returncode == 0
    assert len(result.stdout) < 8000
    for identifier, question, _ in bb.SKILLS_HOWTO:
        assert f"  {identifier}" in result.stdout and question in result.stdout
    for path in bb.skills_transcripts():
        assert bb.skills_transcript_title(path) in result.stdout


def test_skills_finds_the_transcripts_of_a_checkout():
    assert [path.stem for path in bb.skills_transcripts()][:2] == ['00-langue-du-feu', '01-static-blog-engine']


@pytest.mark.parametrize('topic, said', [
    (['pick'], '--pick=parse_amount=0x3c26fcb1'),
    (['edit'], 'EDITOR="cp tighzi.md" bb edit tighzi@kab --preview'),
    (['edit'], '## How to: Change a function'),
    (['edit'], '## `bb edit`: Edit a function'),
    (['search', 'query'], '--outdated'),
    (['8'], '# Transcript: Editing a function with its checks'),
    (['08-edit-and-check'], '# Transcript: Editing a function with its checks'),
    (['cents'], '(bb skills draft)'),
])
def test_skills_topic_prints_that_topic(topic, said):
    result = cli_run(['skills', *topic])
    assert result.returncode == 0 and said in result.stdout


def test_skills_of_nothing_known_is_refused():
    result = cli_run(['skills', 'nothing-like-this'])
    assert result.returncode == 1 and 'bb skills lists' in result.stderr


def test_translate_with_input_ending_early_names_the_file_form(tmp_path):
    source = tmp_path / 'add.py'
    source.write_text('def add(a, b):\n    """Sum."""\n    return a + b\n', encoding='utf-8')
    assert cli_run(['add', f'{source}@eng']).returncode == 0
    result = cli_run(['translate', 'add@eng', 'fra'])
    assert result.returncode == 1 and 'bb translate add@eng fra FILE' in result.stderr
