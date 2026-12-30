# bb.py

![Tests](https://github.com/amirouche/bb.py/actions/workflows/test.yml/badge.svg)

[தமிழில் படிக்க](README.tam.md) · [Lire en français](README.fr.md)

**Diversity as strength, made verifiable.**

Write a function in your language; if someone else, human or machine, had the same thought, the hash will show it.

> **Experimental**: This is research software under active development.
>
> **Warning**: There are no backward compatibility guarantees and no migrations until v1. A new version may not read a pool written by an older one.

Convergence is detected, divergence is preserved. When two minds write the same logic, they get the same hash, and no shared language was needed to find each other. When they write different logic, they get different hashes, and both are kept. Nothing is flattened into a single English version.

```python
# Français
def additionner(premier, second):
    """Additionner deux nombres."""
    somme = premier + second
    return somme
```

```python
# العربية
def اجمع(الأول, الثاني):
    """اجمع عددين."""
    الناتج = الأول + الثاني
    return الناتج
```

```python
# Español
def sumar(primero, segundo):
    """Sumar dos números."""
    suma = primero + segundo
    return suma
```

```bash
bb add additionner.py@fra   # → one hash
bb add اجمع.py@ara          # → the same hash
bb add sumar.py@spa         # → the same hash again
```

Three people, or two people and a model prompted in Arabic. Nobody translated; each wrote an original. The names and the docstring stay in their own language, and the hash is computed from the logic alone.

## Why

Students learn to code in English while thinking in their own language, and every name they choose is a thought translated before it is written. Languages in Arabic script also tend to cost more tokens on LLMs for the same meaning, a quiet tax on the people who already pay one.

The machine side is the same question seen from outside. When several LLM agents work on one problem, someone has to know whether two of them really agree, or only sound alike. A shared hash is a cheap, honest answer for the case where the logic is identical, and an honest "no" when it is not.

The project is early. Exact matching is the foundation; near-matches are still a research question (see `LIMITS.md`).

## What it enables

bb.py is a tool for sharing content-addressed knowledge that is verifiable, maintainable, and preserves authorship and lineage.

- **Think in your language** — variable names and documentation in your native tongue, without penalty
- **Share across languages** — retrieve any function in any language with `bb show 0x<hash>@lang` (a hash or prefix is always written with `0x`)
- **Verify identity** — same logic always produces the same hash, no matter who wrote it or in what language
- **Preserve lineage** — every function is traceable; who made what, who built on whom
- **Prove when** — `bb anchor stamp` anchors every record in Bitcoin with OpenTimestamps: a date that is evidence, not a claim
- **Name things alike** — `bb glossary` records what identifiers mean in each language; mappings say which sense they use, and bb reports synonyms and homonyms
- **Compose and build** — functions import other pool functions; dependencies are tracked, compiled, and runnable
- **Single file, zero dependencies** — the entire tool is one Python file

## How it works

```
Source code → Parse to AST → Normalize → Hash → Store
```

Normalization renames all local variables to a canonical form, sorts imports, and strips docstrings before hashing. Built-in names and imports are never renamed. The result: any function with the same logical structure produces the same SHA-256 hash, regardless of the names chosen by the author.

The original names, docstrings, and language metadata are stored alongside the hash — one mapping per language. This separates identity (the logic) from presentation (the language).

Exact matching is the foundation — the clean case where two people write the same logic independently and the hash proves it. For the realistic case where two people solve the same problem differently, `bb search near` ranks near-matches by similar structure, shared words and shared dependencies, and says why each is near; `bb audit` lists the functions in your languages whose structure nearly duplicates another, in any language. Convergence isn't forced. It's discovered. The hash is the meeting point — independent teams who solve the same problem find each other through identity, not coordination.

## Install

```bash
# Using pip
pip install beyondbabel

# Using uv
uv tool install beyondbabel
```

Requires Python 3.11+. No runtime dependencies.

## First day

Put one function in `hello.py`:

```python
def hello(who):
    """Greet who."""
    print("hello", who)
```

```bash
bb init                        # create your pool
bb whoami name Ada             # also: email, language
bb add hello.py@eng            # save it
bb show hello@eng              # read it back
bb review do hello@eng         # approve it: write a message, then answer y four times
bb run hello@eng world         # hello world
```

`bb run` refuses code you have not reviewed, your own included. `bb --help` lists every command by task, with the terms bb uses. A value is written `--option=VALUE`, as in `--message="why"`.

`bb tree top@eng` draws what a function uses. `bb tree top@eng --complexity` adds how much there is to understand: nodes, branches, nesting depth and direct dependencies of each function, read from its stored code, then totals over everything it uses (a shared function counts once). `--checks` includes its checks, `--json` is for programs. See `transcripts/16-complexity.md`.

### Which one do I want?

| You want | Use |
|---|---|
| Everything `app` uses brought up to date | `bb update app@eng` |
| To move `app` to one new version only, by hash | `bb refactor 0xAPP 0xOLD 0xNEW` |

## About

Nurturing a society that recognizes diversity as strength through verifiable knowledge sharing.

Content-addressing gives every function a fingerprint. Authorship is preserved. Lineage is traceable. Knowledge is shared without losing track of who made what.

## Vision

bb.py is a step toward Möbius — a content-addressed language where timestamps make lineage visible, and names are views into a multilingual registry. Who made what, who built on whom, who absorbed whose work without credit. The mirror doesn't prescribe norms or enforce justice. It refuses amnesia.

## Related Work

- **[Unison](https://www.unison-lang.org/)** — content-addressable code where the hash is the identity
- **[Abstract Wikipedia](https://meta.wikimedia.org/wiki/Abstract_Wikipedia)** — multilingual knowledge representation that separates meaning from language
- **[Situational application](https://en.wikipedia.org/wiki/Situational_application)** — local, contextual solutions (also known as Situated Software)
- **Non-English-based programming languages** — [Wikipedia overview](https://en.wikipedia.org/wiki/Non-English-based_programming_languages)
- **Content-addressed storage** — Git, IPFS, Nix
- **Multilingual programming** — Racket's #lang system, Babylonian programming

## See Also

- [`transcripts/`](transcripts/) — walkthrough sessions showing Beyond Babel in action
- [`LIMITS.md`](LIMITS.md) — known limitations and research questions

---

*"The limits of my language mean the limits of my world."* — Ludwig Wittgenstein
