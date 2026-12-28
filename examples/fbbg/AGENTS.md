# AGENTS.md — working in the fbbg store

This directory is a **bb store** (`BB_DIRECTORY`), not a source tree: the blog
generator lives here as content-addressed pool functions. Run `./setup.sh`
once to create `.venv/`, ensure `beyondbabel` 0.11.0 (the package behind the
`bb` command) is installed, and export `BB_DIRECTORY` to this directory.

## Read the docs with `bb skills`

`bb skills` is bb's built-in documentation for agents — read it before the
first command, a little at a time:

```
bb skills                  # what to know before the first command, then the index
bb skills TOPIC...         # one topic in full: a how-to id, a command name, or a transcript number
bb skills WORD...          # search the how-tos for words
bb skills --all            # everything but the transcripts, at once
```

- `bb skills` alone prints the **essentials** (one function per file, positional
  args only, `bb.resolve("name")` at module level to use another pool
  function, `--no-ask` for non-interactive saves, review rules, the
  `0x<algorithm>x<hex>` id format), then the index of **how-tos** and
  **transcripts**.
- `bb skills ID` prints one how-to — ids include `start`, `add`, `use`, `pick`,
  `edit`, `checks`, `run`, `review`, `translate`, `update`, `refactor`,
  `glossary`, `anchor`, `storage`, `scripts`, ... Each how-to is a short recipe
  whose `  bb ...` lines are real, test-parsed command lines.
- `bb skills COMMAND` prints a command's usage lines and full documentation,
  e.g. `bb skills edit`, `bb skills search query`, `bb skills anchor`.
- `bb skills NUMBER` prints one **transcript**: a worked session that runs as
  one of bb's own tests. Start with **`bb skills 01`**
  (`transcripts/01-static-blog-engine.md` in the bb.py checkout) — it builds a
  static blog engine step by step, which is exactly what fbbg is.
- Transcripts live next to `bb.py` in a checkout and under `share/bb/transcripts`
  in an installed package.

## Everyday commands on this store

With `BB_DIRECTORY` pointing here (or after `./setup.sh`):

```
bb add spec.py@deu --no-ask        # add a function; @LANG is the language of names/docstring
bb search query WORD...            # search the pool
bb search near FILE@lang           # find functions similar to a file
bb show 0x<prefix>@deu             # show a function in a language
bb tree 0x<prefix>                 # dependency tree
bb compile 0x<prefix> --output main.py   # compile to a runnable file
bb run 0x<prefix> -- ARGS...        # run a pool function (needs review)
```

Remember: same logic written in different languages gets the **same hash** —
that is the point of this store.
