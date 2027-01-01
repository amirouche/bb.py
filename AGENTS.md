# AGENTS.md

## Running the tests

Always run the suite in parallel with pytest-xdist:

    uv run pytest -n auto

Scope a run with a path or a keyword, still with `-n auto`:

    uv run pytest -n auto tests/test_webui.py
    uv run pytest -n auto -k "resolve"

`uv run` puts the venv's `bin` on PATH, which the transcript tests need (`bb` must be
runnable from the shell); see CONTRIBUTING.md for the rest of the workflow.

## Clean-break store rework

The clean-break store uses `store.json` plus `sha256/<xy>/<rest>/...` marker files, with mappings nested below their function. The older `pool/`, `worklog/`, `review/`, `anchor/`, `trust/`, and `object.json` paths below are superseded. The type-tagged function hash is an explicit breaking override of the hash-computation invariant below. There are no migrations or backward compatibility guarantees. Stored-format changes require a breaking-change commit footer.

---

# AI Assistant Guide for Beyond Babel

For practical development workflows (running tests, adding commands, writing transcripts), see **CONTRIBUTING.md**.

Before working with the bb CLI or changing bb.py, run `bb skills` and read what it prints: the essentials an agent must know before the first command, plus the how-to index — `bb skills TOPIC` for the one you need (`bb skills edit`, `bb skills review`, ...). Refer to those how-tos instead of guessing at conventions.

## Project Overview

**Beyond Babel** is a function pool manager for Python that enables multilingual function sharing through AST normalization and content-addressed storage. It allows the same logical function written in different human languages (with different variable names, docstrings, etc.) to share the same hash and be stored together.

### Core Concept

Functions with identical logic but different naming (e.g., English vs French variable names) are normalized to a canonical form, hashed, and stored in a content-addressed pool. This enables:
- **Multilingual code sharing**: Same function logic across different human languages
- **Deterministic hashing**: Identical logic produces identical hashes regardless of naming
- **Compositional functions**: Functions can reference other functions from the pool

## Architecture

### Key Design Principles

1. **AST-based normalization**: Source code is parsed into an AST, normalized, then unparsed
2. **Hash on logic, not names**: Docstrings excluded from hash computation to enable multilingual support
3. **Bidirectional mapping**: Original names preserved for reconstruction in target language
4. **Content-addressed storage**: Functions stored by hash in `$HOME/.local/bb/pool/functions/sha256/AB/yy.../object.json` (the algorithm, the first two digits, then the rest: `hash_path`; the algorithm is part of every path), mappings in `pool/mappings/sha256/AB/yy.../<lang>/<mapping id>.json`, lineage steps in `pool/lineage/sha256/AB/<rest>.json`, dates in `pool/created/` (configurable via `BB_DIRECTORY` environment variable)
5. **Single-file architecture**: All code resides in `bb.py` - no modularization into separate packages. This keeps the tool simple, self-contained, and easy to distribute as a single script.
6. **Pool references by hash**: stored code refers to a pool function as `bb.ref("0xsha256x<hash>")` where it is used (normalization 5). Authors write `import bb`, then `func = bb.resolve("func")` (by name, resolved to a hash when saving, never at run time, through the saving language, then `bb whoami` languages, then any; `bb.latest` is the same; `bb.resolve("func@lang")` searches that language only, `--pick` stays keyed by `func`; drafts write the suffix only for a function with no name in their language, derived each time, so one typed by hand is not kept) or `func = bb.ref("0xsha256x<hash>")` (an exact version). A name is a search and several functions may answer to one: a new reference is then settled once, by an answer at the terminal or `--pick=NAME=0xHASH` (`bb add`, `bb edit`, `bb scratchpad`), and the caller's lineage step remembers it (`follows`); with no terminal (input or output redirected: the question is asked only where it would be seen) or with `--no-ask` (what agents should pass) nothing is saved, exit 1, and stderr lists the `--pick` for each candidate (`bb scratchpad NAME@lang... --preview` and `bb edit NAME FILE --preview` list them beforehand: the draft as a save would read it, each `bb.resolve` with the function it means and the `--pick` for the others, nothing saved, exit 0); a chosen function is still shown as `bb.resolve`, never `bb.ref`: choosing is not pinning, and only pins are left out of `bb search query --outdated`; there is no `bb.follow` (it existed briefly: a hash in the source said less than the step does). `from bb.pool import ...` is refused in any form

**Command line**: no argparse. `cli_read` takes `--option=VALUE` and flags (no short options); the module docstring is the usage text `bb --help` prints, and `CLI_COMMANDS` must list the same commands and options (`tests/test_help.py`). `bb --help` prints the whole usage text; `bb COMMAND --help` (`cli_help`) prints that command's usage lines, or a group's (`bb search --help`), then the how-tos whose command lines run it (`skills_howto_commands`), so the link is derived, never listed by hand. `bb skills` is for agents and stays short: `SKILLS_ESSENTIALS` (what to know before the first command), then an index of `SKILLS_HOWTO` (the how-to database: short recipes, each command line of which `tests/test_skills.py` parses) and of the transcripts. `bb skills TOPIC` prints one how-to, one command (its usage lines and its handler's docstring without its `Args:`, `Returns:` and `Raises:` blocks) or one transcript (`bb skills 08`); `bb skills --all` prints everything but the transcripts. Handler docstrings are user documentation, so they name commands and options, never Python parameters or internal functions. `bb self` says which `bb.py` runs (path, version, SHA-256 of its bytes), `bb self NAME` prints one of its functions or classes (`inspect.getsource`), `bb self --all` the whole file. The transcripts ship in the wheel as data files (`share/bb/transcripts`, `skills_transcripts` looks there and next to `bb.py`): they are both tests and documentation.

### Storage Location Configuration

The bb function pool location is controlled by the `BB_DIRECTORY` environment variable:

- **Default**: `$HOME/.local/bb/` (follows XDG Base Directory specification)
- **Custom location**: Set `BB_DIRECTORY=/path/to/pool` to override

It holds `pool/` (`functions/`, `mappings/`, `lineage/` and `glossary/`), `worklog/` (worklogs), `edit/` (unfinished `bb edit` files), `review/` (signed reviews, written once: `review/sha256/AB/yy.../<key id>/<review id>.json`, a review names no other review: a new verdict is another file, and which one counts is read, not recorded (`review_pick_current`: the latest `created` of each trusted key, a tie going to a rejection, `review_next_created` dating your own after your latest); a review by a key you do not trust is a hint, listed by `bb review list` and never counted; a review names the `lang` and `mapping` it was read as, shown by `bb review list`, while the verdict stays on the function hash and never gates per mapping; a review also lists what its reviewer acknowledged, `ack`: `bb review do` asks security, correctness, readability and performance one by one, yes to all approves, a no rejects or skips, and a peer's approval counts only when it names all four), and `trust/` (shared list of peers, one `<hash of its bytes>.signer` file each, so two people publishing never write one file). With a signing key what you save is signed, `FILE.<id>.sig` next to it (see Signing: not `object.json`, nor the dates of `pool/created/`), and next to any JSON file of `pool/`, `worklog/` and `review/`, and next to each `.sig`, there may be `FILE.<id>.pending.ots` and `FILE.<id>.anchored.ots`, its OpenTimestamps proofs (see Anchoring). `anchor/` holds the snapshots `bb anchor stamp` takes. Private state, your config, review approvals and trusted peers, lives outside it in `$BB_STATE_DIRECTORY` (default `~/.local/state/bb/`) so nobody can approve code for you through git. The user tracks the whole directory with git; bb has no commit, push or remote commands and never runs git.

### Anchoring

`created` is what the author says; `bb anchor stamp` has it attested. It stamps every file that has no proof yet (one request to the calendars), `bb anchor upgrade` completes pending proofs once a Bitcoin block holds them (`<id>` is the start of the proof's SHA256, so two people anchoring one file never write one name and their pools merge; of several proofs of a file the one saying the most speaks, `anchor_speaking`; the stamp gives `FILE.<id>.pending.ots`, the upgrade adds `FILE.<id>.anchored.ots` next to it: bb creates each once and never writes over or removes one, the client, which rewrites what it upgrades, is given copies; `anchor_state` reads the anchored proof when there is one, else the pending one), `bb anchor status` counts them offline, `bb anchor verify` has the client check complete ones against Bitcoin (the Python client needs a Bitcoin node). bb shells out to the OpenTimestamps client (`ots`, or the command in `$BB_OTS`, e.g. `uvx --from opentimestamps-client ots`), as it does to `ssh-keygen`, and parses proofs itself (`anchor_parse`, `anchor_state`): the block height attesting a file, and a proof that is for other content (the file changed since: reported, never stamped again), are told without the network. `bb anchor` is the only command that reaches the network: saving never anchors. Proofs are sidecars so that `ots verify -f FILE FILE.<id>.anchored.ots` works without bb; directory scans glob `*.json` and do not see them; nothing removes them (`bb remove` deletes no file). Tests never call the real client: they set `BB_OTS` to a stand-in writing the same format.

### Near Functions

`bb search near X` (name@lang, 0x hash, or FILE.py[@lang], else your first whoami language; read only) ranks current functions by three signals (`search_near_rank`): structure (Jaccard of `code_shingles`), words (BM25 over character trigrams of names, docstrings and what the code says, every language of a function pooled) and shared pool dependencies, fused by reciprocal rank; the fused number only orders, the reasons are shown. `bb audit` lists, for the current functions of your whoami languages, partners in any language whose structure is at least `SIMILAR_THRESHOLD` alike, plus one code under several of your names; ranking never decides what is a duplicate, since something always ranks first, and pairs are ordered by structure. Nothing is cached between runs. Words rarely bridge languages.

### Dates

Mappings, glossary senses and worklog messages are content-addressed, so a date inside them would make two people's copies differ. Each date is its own file, `pool/created/sha256/AB/<rest of record>/<date id>.json`, `{record, created, nonce}`, written when the record first is (`created_save`), never edited, unsigned (a claim; `bb anchor` covers it). The `nonce` is random so that neither the file nor its proofs can conflict when pools are merged with git. `created_load` reads the earliest; a record saved before dates has none (`Date: unknown`, listed last by `bb history`). **Add no file that two pools could create under one name with different content.**

### Signing

With `bb whoami signing-key`, what you save is signed with `ssh-keygen`, each kind of record in its own namespace (`bb-mapping`, `bb-lineage`, `bb-worklog`, `bb-worklog-message`, `bb-review`, `bb-glossary`) so a signature never passes for one of another kind. Records with an author name their key (`public_key`): lineage steps (part of the step id), `worklog.json`, reviews; one without a valid signature by that key under the author's email is `invalid`, not `unsigned` (`signature_status`). Mappings and worklog messages are content-addressed and name no author: their signatures say which keys wrote the file, each key being read from its signature (`signature_read_key`); one whose content is not what its hash names is invalid. `worklog.json` names its original message (`message`). A signature is `FILE.<id>.sig`, `<id>` being the start of its SHA256, so two people signing one file write two names and their pools merge. A file's status is that of its best signature (`signature_status`), so one that is not valid hides none that is; `bb history`, `bb show` and the rest list them all, the best first (`signature_statuses`). Statuses are `unsigned`, `trusted` (your own key, or a peer of your private `allowed_signers`), `untrusted`, `invalid`; `bb history` shows `Signed:`, `bb show` prints `# bb:` comment lines above the code: what is anchored among the function, the mapping and the step, and what is signed among the mapping and the step. A signature found valid is remembered in your private state (`verified.txt`, keyed by the hash of the file, its signature, the namespace and the key: `signature_verified_key`), so `bb history` runs `ssh-keygen` once per record, then never again until one changes; failures are never remembered. Signatures gate nothing: only reviews decide what may run. A save never fails because signing did (it warns once and saves unsigned; `bb sign HASH` signs a mapping, message or sense later, and adds a signed step after an unsigned one; `bb sign` alone writes every unsigned `worklog.json` of yours (your email) again with `public_key`, signs it and its original message, and warns when that leaves its proof stale); a step given its metadata is not signed. `object.json` is not signed either: it holds only what its hash determines (`normalized_code`, `checks`), so two people write the same bytes and their pools merge; a function's author and date are those of its earliest lineage step (`lineage_function_metadata`), and the signed step is what vouches for them.

### Snapshots

A proof says a file existed, not what else did. Each `bb anchor stamp` (without an identifier) also writes and anchors a snapshot, `anchor/<id>.json`: `{previous, added, removed, count, root, metadata}`, the list of every anchored file with its SHA256 stored as what changed since `previous[0]` (`added` also holds a file whose content differs), id = hash of the record. `snapshot_listing` folds the chain and checks `count` and `root` at each step; an altered snapshot or a missing predecessor is an error and `snapshot_save` builds nothing on it. `bb anchor status` lists what was added, changed and removed since the last snapshot, `bb anchor snapshots` lists them all. Several heads (two people anchored before merging) are all named by the next snapshot, which continues the first (sorted by id). Proofs (`.ots`) and snapshots themselves are not in the list.

### Glossary

`pool/glossary/<lang>/sha256/AB/<rest>/entry.json` holds one sense of an identifier: `{lang, identifier, definition, comment}`, id = hash of the record, naming no author (signed as a mapping is), never superseded or removed (`bb glossary new NAME@lang "definition"`). A new sense whose identifier or definition looks like one of the same language (`glossary_close`: Jaccard of identifier trigrams or definition words; spelling and wording only) is refused, listing them, unless `--force`; the same record again is a no-op. Identifiers are NFKC, as Python parses them; the record's identifier is the preferred term, and any name of the same language may link to it. A mapping's optional `terms`, `{visible name: sense hash}`, says which sense each name is used in; it is left out when empty and never changes a function hash. `glossary_settle` decides it when saving (`add`, `edit`, `scratchpad`, `translate`): `--term=NAME=0xHASH` (`NAME=none` unlinks), else what the parent mapping had for a name it already had (a link or none: this is the only memory), else the only sense of a new name (printed), else the answer at a terminal or a warning. A sense never blocks a save; `--no-glossary` links no new name. Senses have their own flag, `--term` (`glossary_parse_terms`); `--pick` means functions only. `bb show` and drafts note senses in `# bb: term` lines; `bb glossary show NAME@lang`, `bb glossary synonyms` and `bb glossary homonyms` report them.

### Data Flow

```
Source Code (@lang)
    ↓
Parse to AST
    ↓
Extract docstring (language-specific)
    ↓
Normalize AST (rename vars, sort imports, rewrite bb imports)
    ↓
Compute hash (on code WITHOUT docstring)
    ↓
Store in $HOME/.local/bb/pool/ (or $BB_DIRECTORY/pool/) with:
    - normalized_code (without docstring)
    - per-language mappings (name_mappings, alias_mappings, docstrings)
```

## Development Conventions

### Python Code Style

1. **Type hints**: Used in function signatures (`Dict[str, str]`, `Set[str]`, etc.)
2. **Docstrings**: Required for all public functions
3. **Error handling**: Explicit error messages to stderr, exit with code 1
4. **AST manipulation**: Use `ast` module, never regex on source code
5. **Encoding**: Always use `encoding='utf-8'` for file I/O

### Naming Conventions

- **Classes**: PascalCase (`ASTNormalizer`)
- **Functions**: snake_case following `type_name_verb_complement` pattern (see CONTRIBUTING.md for details and examples)
- **Constants**: UPPER_SNAKE_CASE (`PYTHON_BUILTINS`)
- **Normalized names**: `_bb_v_N` (N = 0, 1, 2, ...)

### Before Any Commit

Run `make lint` and `make types` before any commit, and fix what they report. Run the test suite too (see CONTRIBUTING.md).

### Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/): `type(scope): summary`, where `type` is one of `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `perf`, `build`, `ci`; `scope` is optional (a command or area, e.g. `review`, `skills`); the summary is imperative, lowercase, without a final period. Mark a breaking change with `!` (`feat(review)!: ...`) and a `BREAKING CHANGE:` footer. A change to the stored JSON format is breaking in kind: say so in the footer (no migrations before v1). Pull request titles follow the same form.

### Important Invariants

1. **Function name always `_bb_v_0`**: First entry in name mapping
2. **Built-ins never renamed**: `len`, `sum`, `print`, etc. preserved
3. **Imported names never renamed**: `math`, `Counter`, etc. preserved
4. **Imports sorted**: Lexicographically by module name; a source whose top level binds one name to two things (two imports, an import and a pool function, an import and the function) is refused (`code_check_bindings`), and so is a scratchpad whose sections give a top-level name two meanings (`scratchpad_clashes`)
5. **Hash on logic only**: Docstrings and documentation excluded from hash computation; attached checks included. The function's own docstring is the only free-standing string allowed: any other statement that is just a string (nested docstring, mid-body string, f-string) would be hashed, so saving refuses it (`code_check_free_strings`); stored objects that have one still load
6. **Language codes**: Always 3 characters (ISO 639-3: eng, fra, spa, etc.)
7. **Hash format**: an id is `0x<algorithm>x<hex>`, today `0xsha256x` and 64 lowercase hex characters, of a function, mapping, lineage step, worklog message, snapshot, review or sense (`hash_format_id`, `hash_parse_id`, `HASH_ALGORITHMS`: the one place that writes and reads it; no algorithm name may contain `x`, a hex digit never does, so the first `x` after `0x` ends the name). The same string is used everywhere: in memory, in stored record fields, in file and directory names (`hash_path`: `<algorithm>/AB/<rest>` for directories, the whole id for the name of a file), on the command line, in `bb.ref("0xsha256x<hash>")`, in what bb prints, in `--json` output and in the `bb:parent` and `bb:translate` markers. The `0x` keeps an id from being an identifier (a name is never mistaken for a hash) and the whole id is one word for a double click. On the command line an id may be given in full or as an unambiguous prefix of at least 6 hex digits, `0xsha256x<hex>`, or `0x<hex>` for any algorithm of the pool (`hash_parse_prefix`, `hash_match`; refused when ambiguous, never printed nor stored); a bare one (`<hex>`, `sha256x<hex>`) is refused (`helper_refuse_bare_hash`). Messages shorten with `hash_short`. A new algorithm gets new ids and the old ones stay valid: ids are never rewritten; the hash of a file's bytes (`trust/<hash>.signer`, key ids, `FILE.<id>.sig`, `.ots`, the files of a snapshot) is bare SHA-256 and not an id (`hash_compute_digest`). `bb history 0x...` names a function, step, message, snapshot, mapping, review or sense (`history_resolve_hash`; `bb review list` prints each review's id)

## Testing Strategy

### Philosophy: Grey-Box Integration First

Beyond Babel follows a **grey-box integration testing** approach as the primary testing strategy. Most tests exercise the CLI commands end-to-end while having knowledge of the internal storage format for assertions.

**Testing pyramid for Beyond Babel**:
1. **Integration tests (grey-box)** - Primary focus, organized by CLI command
2. **Unit tests** - Only for complex algorithms (AST normalization, hash computation, schema validation)

### Directory Structure

```
tests/
├── conftest.py              # Shared fixtures (CLIRunner, normalize_code_for_test)
├── transcript/
│   ├── conftest.py          # Transcript fixtures (isolated_bb_dir, --transcript option)
│   ├── parser.py            # Transcript markdown parser
│   ├── runner.py            # Transcript workflow executor
│   ├── test_parser.py       # Parser unit tests
│   ├── test_runner.py       # Runner unit tests
│   └── test_transcripts.py  # Parameterized transcript tests
├── test_internals.py        # Unit tests for complex algorithms
├── test_storage.py          # Storage schema validation tests
├── test_help.py             # The usage text and CLI_COMMANDS agree
├── test_merge.py            # Two pools merge with git without conflict
└── test_<topic>.py          # One file per command or behaviour (edit, update, anchor, glossary, ...)
```

### normalize_code_for_test

All `normalized_code` values in tests MUST use the `normalize_code_for_test()` helper function. This ensures the code format matches `ast.unparse()` output (with proper line breaks and indentation). This applies to:
  - Direct assignments like `normalized_code = ...`
  - JSON fixture data like `object.json` files created in tests
  - Any string comparison involving normalized code

```python
from tests.conftest import normalize_code_for_test

# Wrong - this format never exists in practice:
normalized_code = "def _bb_v_0(): return 42"

# Correct - use the helper function:
normalized_code = normalize_code_for_test("def _bb_v_0(): return 42")
# Returns: "def _bb_v_0():\n    return 42"
```

### Verification Checklist

- [ ] Imports are sorted lexicographically
- [ ] Function renamed to `_bb_v_0`
- [ ] Variables renamed sequentially
- [ ] Built-ins NOT renamed (`sum`, `len`, `print`)
- [ ] Imports NOT renamed (`math`, `Counter`)
- [ ] Docstring stored separately per language
- [ ] Hash identical for same logic in different languages

## Import Handling Rules

Understanding how imports are processed is critical to the normalization system.

### Import Categories

#### 1. Standard Library & External Package Imports
**Examples**: `import math`, `from collections import Counter`, `import numpy as np`

**Processing**:
- **Before storage**: Sorted lexicographically, **no renaming**
- **In storage**: Identical to original (e.g., `import math`)
- **From storage**: No transformation
- **Usage**: Names like `math`, `Counter`, `np` are **never renamed** to `_bb_v_X`

#### 2. BB Imports (Pool Functions)
**Examples**: `import bb`, then `helper = bb.resolve("helper")` (by name; `bb.latest` is the same) or `helper = bb.ref("0xsha256x<hash>")` (an exact version). `from bb.pool import ...` is no longer accepted.

**Before storage (normalization)**:
```python
import bb
helper = bb.resolve("helper")         # resolved when saving to: helper = bb.ref("0xsha256x<hash>")
```
↓ becomes ↓
```python
def _bb_v_0(_bb_v_1):
    return bb.ref('0xsha256x<hash>')(_bb_v_1)
```
- The import is removed; every use of `helper` becomes `bb.ref('0xsha256x<hash>')`
- Alias tracked in `alias_mapping`: `{"<hash>": "helper"}`
- `bb` is reserved: never renamed; stored code only holds `bb.ref("0xsha256x<64 hex>")`

**From storage (denormalization)**:
- Each `bb.ref('0xsha256x<hash>')` becomes its alias, bound once after the imports (`import bb`, then `helper = bb.ref('0xsha256x<hash>')`)
- `bb show` and `bb edit` write that binding by name, `helper = bb.resolve('helper')`, whenever `helper@lang` has one current version, so saving an edit brings the function up to date (gradual propagation: a function nobody edits keeps its versions, its debt; `bb search query --outdated` lists it and what must follow it, `bb update NAME@lang` pays it at once, walking lineage steps (each name's own pins and `follows`) and moving only names in that language, all or nothing: it saves only when the whole tree needs no translation, everything is reviewed or yours, checks or not, and every check passes; otherwise it lists what is missing, exit status 1, drafts note it with `# bb: out of date`; a use, at any depth, of a version that is newer in another language only is not debt: `bb search`, drafts and `bb update` say it waits for that translation, `lineage_waits`; `bb refactor` builds on the newest version of what is on the way and is all or nothing for every language of the root: a missing translation or review, a function edited apart or a pinned version that moved on (unless `--rewrite-pins`) saves nothing, exit status 1)
- The name shown is the one the followed lineage goes by now (it may have been renamed). When several functions answer to it, `# bb:` comment lines list them, the one followed first, then each other with its `--pick=NAME=0xHASH` and where it comes from (a fork: what it left and its comment), so humans and agents can choose from `bb show` alone; saving keeps to the one the step follows, and `--pick` moves to another. A lineage with several ends is listed the same way and asked about when saving (refused without a terminal or a `--pick`)
- References the author wrote as `bb.ref("0xsha256x<hash>")` are recorded in the mapping's `pinned` list (not in the hash) and stay pinned in drafts; a pin belongs to a name (two names of one code may differ: reports ask each current step, `search_uses`), is not debt (`bb search query --outdated` leaves it out), and is found with `bb search query --pinned` (`Pinned:` lines) and the `pinned` mark of `bb caller X`

Objects stored before normalization 5 that refer to pool functions no longer run (`code_load_refs` refuses them), and their dependencies are not recognised (`tree`, `caller`, `remove`): add them again.

### Why This Design?

- **Standard imports** are universal (same across all languages)
- **BB references** have language-specific aliases (`helper`, `assistant`, `ayudante`) kept in the mappings; the stored code holds only `bb.ref('0xsha256x<hash>')`, so the hash is identical in every language
- A name cannot be mistaken for a hash, and a hash needs no identifier prefix

## Key Algorithms

### AST Normalization Algorithm

```
1. Parse source to AST
2. Sort imports lexicographically
3. Extract function definition
4. Extract docstring from function
5. Take pool imports and `alias = bb.ref(...)` bindings out (aliases go to alias_mapping)
6. Create name mapping (excluding builtins, imports, bb aliases)
7. Replace uses of pool functions (alias → bb.ref("0xsha256xHASH"))
8. Apply name normalization
9. Clear AST location info
10. Unparse to normalized code
```

### Hash Computation Strategy

```
CRITICAL: Hash excludes docstrings to enable multilingual support

1. Take the function's docstring out into the language mapping
2. Normalize the AST without it
3. Hash and store that code (display puts the mapping's docstring back)
4. Result: Same logic = same hash, regardless of language
5. Checks are part of the definition (code_compute_function_hash):
   - no checks: hash = sha256(normalized code), as it always was
   - with checks: hash = sha256 of canonical JSON {checks (sorted), normalized_code}
   Changing checks forks the function; changing documentation does not
   A check takes the implementation as its only argument and passes when it
   runs without raising: it needs at least one `assert` (AssertionError = FAIL,
   other exceptions = ERROR, the return value is ignored). One without an
   assert is refused when saved and is an ERROR when a stored one runs
6. object.json is written once and holds only what the hash determines (no
   author, date or normalization version: lineage steps say who and when); mappings
   name their function and language and are content-addressed with them
7. Current versions follow lineage steps, never time: append-only records
   {from, function, lang, mapping, name, relation, comment, metadata,
   translates?, follows?, public_key?} in pool/lineage/, id = hash of the
   record. With a signing key the step you save names it ('public_key')
   and is signed next to it (FILE.<id>.sig, namespace bb-lineage):
   lineage_signatures says unsigned, trusted (your key or a peer of
   your private list under the author's email), untrusted or invalid (a
   named key without a valid signature, or content that is not what the
   id names); bb history shows it as Signed:. A step given its metadata is
   never signed; signatures gate nothing, reviews do.
   'follows' maps each pool function the code uses (pins aside) to the
   step of it the reference stands on: one code may sit in two lineages
   (a fork back to an older version's code), and a caller follows one,
   from that step (lineage_ends). Steps saved before it existed are
   followed by hash. Steps are per
   (language, name): a name's current version is the end of its own
   lineage. Relations: add, edit, document, rename (supersedes the old
   name), refactor, restore (an older version's code again), translate,
   fork (`bb edit --fork`: another function on purpose; the step it left
   stays current, the fork starts its own lineage, its comment says why;
   a check it changes is a fork too, a renamed one included, so the
   origin keeps its checks and their names),
   follow (`--pick` moved a reference to another lineage holding the code
   it already used: same function, same mapping, another `follows`),
   remove (`bb remove`: the name ends at the step before it; the step
   stands for no version, is never current, and nothing but a fork is
   saved after the step it ended (`lineage_save` refuses), so saving the
   name again starts a new lineage. Next to a peer's edit of the same
   step the name lives on at their version; of two removals the earliest
   speaks, `lineage_removal`. Refused while a current function follows
   the name, `remove_followers`; pins follow nothing. bb deletes no
   file: a function added by mistake, or a damaged file `bb validate`
   names, is yours to delete).
   One name may hold several functions: `bb search query NAME` says how they
   relate (fork, same lineage, another origin, code alike, shared checks).
   `bb search query NAME --compare` also runs each against the other's checks
   (approved code only): interchangeable, covers, covered by, incompatible.
   Two names may share one code; an edit in one language leaves the others
   on their version, waiting for a translation ("not yet translated").
   One name on one code is one function: an edit (fork or not) landing a
   name on code another current function of that name holds is refused.
   One caller using two names of one code is refused. Drafts' bb:parent
   marker names the step they continue. There is no `bb migrate`: no
   backward compatibility guarantees and no migrations until v1
```

### Public-Facing Hash Specification

Public hashes in Beyond Babel refer to content-addressed identifiers that follow strict deterministic serialization rules to ensure global consistency.

#### Hash Computation Rules

1. **Canonical serialization**: Public hashes are computed from JSON-serialized objects with:
   - **Sorted keys**: `json.dumps(obj, sort_keys=True, ...)` ensures key order is deterministic
   - **Unicode preservation**: `ensure_ascii=False` maintains Unicode characters without escape sequences
   - **No indentation**: Compact format without whitespace (no `indent` parameter)
   - **Consistent encoding**: UTF-8 encoding for all serialized data

2. **Hash vs. filename distinction**:
   - The hash in a record's path (e.g., `pool/functions/ab/cdef123.../object.json` or `pool/mappings/ab/cdef123.../eng/<mapping hash>.json`) identifies the **logical content**
   - It is NOT a hash of the physical file's bytes on disk: the stored JSON is indented, and `object.json` holds `schema_version` and `hash`, which are not hashed
   - Sidecars are the exception, named by their own bytes so that two pools never write one name differently: the `<id>` of `FILE.<id>.sig` and `FILE.<id>.*.ots`, and `trust/<hash>.signer`

3. **Intermediate representation hashing**:
   - The hash may be computed from a canonical intermediate JSON representation
   - This intermediate form may differ from what is actually written to disk
   - Example: a function with checks is hashed from `{checks, normalized_code}`, while `object.json` also holds `schema_version` and `hash`

## Common Pitfalls for AI Assistants

1. **Don't modify hash computation**: Adding docstrings to hash breaks multilingual support
2. **Don't skip the language suffix where it is required**: `bb add FILE@lang`, `bb translate NAME@lang`, `bb glossary new NAME@lang` and a new name in `bb edit` need `@lang`; elsewhere `FUNCTION` takes it optionally (`bb --help`)
3. **Don't rename built-ins**: `PYTHON_BUILTINS` set must remain untouched
4. **Don't assume an old Python**: the project requires Python 3.11+ (`pyproject.toml`); Python 3.13 strips docstring indentation, so read docstrings with `inspect.cleandoc`
5. **Don't break import sorting**: Lexicographic order is part of normalization
6. **Don't create duplicate mappings**: `_bb_v_0` is ALWAYS the function name

## Questions to Ask Before Making Changes

1. Does this change affect hash computation? (If yes, be very careful)
2. Does this break multilingual support? (Test with different languages)
3. Does this preserve built-in and imported name handling?
4. Does this maintain import sorting?
5. Does this change the stored JSON format? (Allowed before v1: no backward compatibility guarantees, no migrations; say so in the commit)
6. Are error messages helpful to users?

## Chore

### Regular Maintenance

- Regularly analyze type_name statistics and semantics

## Summary

Beyond Babel is a carefully designed system for multilingual function sharing through AST normalization. The key insight is separating logic (hashed) from presentation (language-specific names/docstrings). When modifying the code:

- Preserve the invariants listed above
- Test with multiple languages
- Ensure hash computation remains deterministic
- Before v1 there are no backward compatibility guarantees and no migrations (see README)

The codebase is self-contained (single file), well-structured (clear function boundaries), and follows Python best practices.
