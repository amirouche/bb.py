"""
Shared pytest fixtures for bb tests.

This module provides common fixtures used across all test modules.

Test Philosophy:
- Most tests should be integration tests (grey-box style)
- Setup: Use CLI commands (bb.py add, init, etc.)
- Test: Call CLI commands
- Assert: Check CLI output and/or files directly
- Unit tests only for complex low-level aspects (AST, hashing, schema, migration)
"""
import re
import json
import ast
import subprocess
import sys
from pathlib import Path

import pytest

# Add parent directory to path so we can import bb
sys.path.insert(0, str(Path(__file__).parent.parent))

import bb

# Export fixtures and helpers
__all__ = ['normalize_code_for_test', 'mock_bb_dir', 'sample_function_code',
           'sample_function_file', 'sample_async_function_code', 'sample_async_function_file',
           'cli_run', 'cli_runner']


def load_bb_json(text):
    """--json output parsed, its 0x hashes made bare so they compare with the pool's."""
    def bare(value):
        if isinstance(value, dict):
            return {bare(k): bare(v) for k, v in value.items()}
        if isinstance(value, list):
            return [bare(v) for v in value]
        if isinstance(value, str) and re.fullmatch(r'0x[0-9a-f]{64}', value):
            return value[2:]
        return value

    return bare(json.loads(text))


def normalize_code_for_test(code: str) -> str:
    """
    Normalize code string to match ast.unparse() output format.

    All normalized code strings in tests MUST go through this function to ensure
    they match the format that bb produces. This is because ast.unparse()
    always outputs code with proper line breaks and indentation, regardless of
    the input format.

    The function:
    1. Parses code into AST
    2. Clears all line/column information recursively (using bb.code_clear_locations)
    3. Fixes missing locations
    4. Unparses back to string

    Example:
        # Wrong - this format never exists in practice:
        normalized_code = "def _bb_v_0(): return 42"

        # Correct - use this helper:
        normalized_code = normalize_code_for_test("def _bb_v_0(): return 42")
        # Returns: "def _bb_v_0():\\n    return 42"
    """
    tree = ast.parse(code)
    bb.code_clear_locations(tree)
    ast.fix_missing_locations(tree)
    return ast.unparse(tree)


def cli_run(args: list, env: dict = None, cwd: str = None) -> subprocess.CompletedProcess:
    """
    Run bb.py CLI command.

    Args:
        args: Command arguments (without 'python bb.py' prefix)
        env: Environment variables (merged with current env)
        cwd: Working directory

    Returns:
        CompletedProcess with stdout, stderr, returncode

    Example:
        result = cli_run(['add', 'test.py@eng'])
        assert result.returncode == 0
        assert 'Hash:' in result.stdout
    """
    import os

    cmd = [sys.executable, str(Path(__file__).parent.parent / 'bb.py')] + args

    run_env = os.environ.copy()
    if env:
        run_env.update(env)

    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=run_env,
        cwd=cwd
    )


class CLIRunner:
    """Helper class for running CLI commands with a specific bb directory.

    Directory structure:
        bb_dir/
        └── pool/          # Pool directory
    Private state (config, approvals) goes to a separate bb_state/ directory.
    """

    def __init__(self, bb_dir: Path):
        self.bb_dir = bb_dir
        self.pool_dir = bb_dir / 'pool'
        self.env = {
            'BB_DIRECTORY': str(bb_dir),
            'BB_STATE_DIRECTORY': str(bb_dir.parent / 'bb_state'),
        }

    def run(self, args: list, cwd: str = None) -> subprocess.CompletedProcess:
        """Run CLI command with this runner's bb directory."""
        return cli_run(args, env=self.env, cwd=cwd)

    def add(self, file_path: str, lang: str) -> str:
        """Add a function and return its hash."""
        result = self.run(['add', f'{file_path}@{lang}'])
        if result.returncode != 0:
            raise RuntimeError(f"add failed: {result.stderr}")
        # Extract hash from output
        for line in result.stdout.split('\n'):
            if 'Hash:' in line:
                return line.split('Hash:')[1].strip().removeprefix('0x')
        raise RuntimeError(f"Could not find hash in output: {result.stdout}")

    def show(self, hash_lang: str) -> str:
        """Show a function and return its code."""
        result = self.run(['show', hash_lang])
        if result.returncode != 0:
            raise RuntimeError(f"show failed: {result.stderr}")
        return result.stdout



@pytest.fixture(autouse=True)
def isolate_from_home(tmp_path, monkeypatch):
    """
    Keep every test away from the real ~/.local/bb and ~/.local/state/bb.

    Tests that need a specific layout still use mock_bb_dir or set their
    own environment on top of this.
    """
    monkeypatch.setenv('BB_DIRECTORY', str(tmp_path / 'isolated_bb'))
    monkeypatch.setenv('BB_STATE_DIRECTORY', str(tmp_path / 'isolated_state'))
    monkeypatch.delenv('BB_CONFIG_PATH', raising=False)


@pytest.fixture
def mock_bb_dir(tmp_path, monkeypatch):
    """
    Fixture to monkey patch directory functions to return a temp directory.
    This ensures tests work with pytest-xdist (parallel test runner).

    Directory structure:
        tmp_path/.bb/
        └── pool/          # Pool directory
    Private state (config, approvals) goes to a separate bb_state/ directory.
    """
    base_dir = tmp_path / '.bb'
    pool_dir = base_dir / 'pool'

    def _get_temp_bb_dir():
        return base_dir

    def _get_temp_pool_dir():
        return pool_dir

    monkeypatch.setattr(bb, 'storage_get_bb_directory', _get_temp_bb_dir)
    # Review approvals are private state, kept out of the real home directory
    monkeypatch.setenv('BB_STATE_DIRECTORY', str(tmp_path / 'bb_state'))
    monkeypatch.setattr(bb, 'storage_get_pool_directory', _get_temp_pool_dir)
    return tmp_path


@pytest.fixture
def cli_runner(tmp_path):
    """
    Fixture providing a CLIRunner with isolated bb directory.

    Use this for integration tests that call CLI commands.
    Creates the directory structure:
        tmp_path/.bb/
        └── pool/           # Pool directory
    Private state (config, approvals) goes to a separate bb_state/ directory.
    """
    bb_dir = tmp_path / '.bb'
    pool_dir = bb_dir / 'pool'

    pool_dir.mkdir(parents=True, exist_ok=True)

    return CLIRunner(bb_dir)


@pytest.fixture
def sample_function_code():
    """Sample function code for testing."""
    return '''def calculate_sum(first, second):
    """Add two numbers"""
    result = first + second
    return result'''


@pytest.fixture
def sample_function_file(tmp_path, sample_function_code):
    """Create a temporary file with sample function code."""
    test_file = tmp_path / "sample.py"
    test_file.write_text(sample_function_code, encoding='utf-8')
    return test_file


@pytest.fixture
def sample_async_function_code():
    """Sample async function code for testing."""
    return '''async def fetch_data(url):
    """Fetch data from URL"""
    response = await http_get(url)
    return response'''


@pytest.fixture
def sample_async_function_file(tmp_path, sample_async_function_code):
    """Create a temporary file with sample async function code."""
    test_file = tmp_path / "async_sample.py"
    test_file.write_text(sample_async_function_code, encoding='utf-8')
    return test_file


# Shared by the tests of several commands

LEAF = 'def leaf(n):\n    """Leaf."""\n    return n + 1\n'


def user(name, dep, body):
    """Source of a function `name` that uses the pool function `dep`, by name, and returns `body`."""
    return f'import bb\n{dep} = bb.resolve("{dep}")\n\n\ndef {name}(n):\n    """{name.upper()}."""\n    return {body}\n'


DEP_A, DEP_B, DEP_C = ('a' * 64, 'b' * 64, 'c' * 64)


def dated(day):
    """Metadata of a lineage step saved on that day of January 2026."""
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
    """Source of a function `one` that adds k."""
    return f'def one(n):\n    return n + {k}\n'
