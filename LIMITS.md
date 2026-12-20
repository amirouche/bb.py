# LIMITS

## Positional arguments only

bb stores parameters under positional placeholders (`_bb_v_N`) so that the same
logic in any human language has one hash. A keyword names a parameter in one
language at the call site, so it cannot reach them: calls to pool functions, to
the function itself and to functions defined inside it take positional arguments
only, and definitions have no keyword-only parameters or `**kwargs`. `bb add` and
`bb edit` refuse code that breaks this rule. Keywords passed indirectly (e.g.
`functools.partial(helper, height=1)`) cannot be detected and fail at run time.

## Anchoring proves a file existed, nothing more

`bb anchor stamp` proves that a file's bytes existed by the time of a Bitcoin block. It
does not prove who wrote them or that they are not older. The block height bb
prints (`bb history`, `bb show`, `bb anchor status`) is read from the proof and not
checked against Bitcoin; `bb anchor verify` asks the OpenTimestamps client, whose
Python version needs a Bitcoin node for that. Proofs stay pending for a few hours,
and a pending proof is a calendar's promise, not yet evidence.

## A snapshot remembers what was anchored, not what was never anchored

Each `bb anchor stamp` anchors the list of every file, so a record removed afterwards is
seen (`bb anchor status`, `bb anchor snapshots`). A record removed before any
snapshot listed it leaves no trace but git's. Someone able to rewrite the whole
`anchor/` directory can replace the chain of snapshots with a shorter one: its
proofs will be younger than the blocks of the chain it replaced, which only shows
to someone who kept an old snapshot id or its proof. Snapshots are not signed.

## A signature says who vouches, not who wrote

With a signing key, what you save is signed: lineage steps, mappings, glossary senses,
worklogs and their messages, and reviews (`Signed:` in `bb history`, `# bb:` lines in
`bb show`). A signature shows that the holder of a key vouched for that record. It does
not show they wrote the code: anyone
can add, and sign, a copy of someone else's function. Who came first is a question
for `bb anchor stamp`, and only between those who anchored.

A function's `object.json` names no author and is not signed: it holds only what its
hash determines. Its author and date are those of its earliest lineage step, by the
date each step claims. A mapping, a sense and a worklog message name no author either,
so removing their signatures leaves them looking unsigned; a signed step, or worklog,
that names the hash of a mapping or a message is what vouches for it. A worklog names its original message only, not its
translations. Records saved before signing existed, or while it failed, stay unsigned until `bb sign HASH` (`bb sign` alone for your worklogs, whose `worklog.json` is written again to name your key: a proof it had no longer matches): a late signature says "I vouch for this now", not "I wrote this then".

## Potential Enhancements

1. **Class support**: Would require normalizing method names, class hierarchy, etc.
2. **Multiple functions per file**: Would require dependency tracking within the file
3. **Semantic equivalence**: Detect functionally equivalent but syntactically different code
4. **Type hint normalization**: Optionally normalize type hints for consistent hashing
5. **Import validation**: Verify bb imports exist in the pool
6. **Cross-language support**: Extend beyond Python (JavaScript, Rust, etc.)
7. **Version migration**: Handle schema changes in stored JSON format

## Research Questions

1. **Composability**: How deep can function composition go before performance degrades?
2. **Cognitive impact**: Does coding in native language improve comprehension and reduce bugs?
3. **LLM training**: Could multilingual function pools improve LLM performance on non-English code?
4. **Scale**: How large can the function pool grow before search/retrieval becomes slow?
