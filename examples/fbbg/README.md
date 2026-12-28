# fbbg — follow blog, blog good

**fbbg** stands for *follow blog, blog good*: a **multilingual static blog
generator**. This directory is its **bb store** (the "pool"): instead of
source files, it holds the content-addressed bb functions the generator is
built from — markdown-to-HTML, RSS generation, page templating — each
retrievable in any language with `bb show 0x<hash>@lang`.

A store is any directory used as `BB_DIRECTORY`. Everything bb writes lands
here, and because the store sits inside the bb.py repository, the parent git
repo tracks it (bb itself never runs git).

## Requirements

- Python >= 3.11
- **`beyondbabel` 0.11.0** — the PyPI package name; it installs the **`bb`**
  command. Installed automatically by `setup.sh` when missing.
- `uv` (only needed to install the package: 0.11.0 is not on PyPI yet, so it
  is installed from the bb.py checkout with `uv tool install --force <path>`)

## Quickstart

```bash
cd examples/fbbg
./setup.sh                  # creates .venv, ensures bb 0.11.0, runs bb init
source .venv/bin/activate  # if you open a new shell later
```

`setup.sh` exports `BB_DIRECTORY` to this directory for the current shell, so
after it runs, plain `bb` commands work on this store:

```bash
bb add myfunction.py@eng            # add a function to the pool
bb search query markdown            # search the pool
bb show 0x<prefix>@eng             # show a function in a language
bb compile 0x<prefix> --output main.py   # compile a function to a runnable file
```

In a fresh shell, either re-run `./setup.sh` or:

```bash
export BB_DIRECTORY="$PWD"   # from this directory
```

## Getting started: render and serve the demo blog

The blog posts live in `www/<lang>/2026/12/fbbg-part-N/index.md` (eng, fra,
deu). To render them with the generator from the pool and serve the result:

```bash
cd examples/fbbg
./setup.sh                       # once per shell: venv + bb 0.11.0 + BB_DIRECTORY

# regenerate the site from www/ using the English orchestrator in the pool
bb compile 0x7c2f13ed --output=/tmp/fbbg_site.py   # generate_blog@eng, current version
python3 /tmp/fbbg_site.py www https://fbbg.example

# serve the rendered blog on all interfaces, port 9393
cd www
python3 -m http.server 9393 --bind 0.0.0.0
# then open http://localhost:9393/  (or http://<host-ip>:9393/)
```

Every generated `.html` is a full HTML5 document; each article page has a
footer linking the same post in the other two languages; feeds are at
`www/<lang>/feed.rss`.

## Layout

```
fbbg/
├── setup.sh          # venv + bb 0.11.0 + store bootstrap
├── .venv/            # created by setup.sh, git-ignored
├── AGENTS.md         # for agents: bb skills, commands, store usage
├── README.md
├── pool/             # the store itself (created by bb init)
│   ├── functions/    # one object.json per function, by hash
│   ├── mappings/     # per function, per language: names and docs
│   └── lineage/      # one content-addressed file per lineage step
└── www/              # the demo blog: sources (index.md) + rendered (index.html, feed.rss)
    ├── eng/2026/12/fbbg-part-1..7/
    ├── fra/2026/12/fbbg-part-1..7/
    └── deu/2026/12/fbbg-part-1..7/
```

Private state (config, approvals, trusted peers) does not live here; it stays
in `BB_STATE_DIRECTORY` (default `~/.local/state/bb`).
