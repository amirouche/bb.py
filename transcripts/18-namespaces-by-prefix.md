# Transcript: A Namespace Is a Prefix

## Metadata
- ID: 18
- Feature: bb search name
- Date: 2026-12-19
- Status: draft
- Complexity: beginner

## Overview

A file tree is a map: `src/http/` says what belongs together. The pool has no folders, but names can carry the same map. The namespace comes first in the name, in every language: `requete_recuperer` in French, `request_fetch` in English, never `recuperer_requete`. `bb search name PREFIX[@LANG]` lists the current names of one language that start with it. A namespace is a view per language over the same functions: renaming one never changes a hash.

## Prerequisites
- `bb` installed and in PATH
- Clean pool for testing

---

# Chapter 1: Two Languages, Two Views

## Source Files

### `request_fetch_eng.py`
```python
def request_fetch(url):
    """Fetch a URL."""
    return url + "?fetched"
```

### `request_parse_eng.py`
```python
def request_parse(text):
    """Parse a request."""
    return text.split()
```

### `response_make_eng.py`
```python
def response_make(body):
    """Make a response."""
    return "200 " + body
```

### `requete_recuperer_fra.py`
```python
def requete_recuperer(url):
    """Récupérer une URL."""
    return url + "?recupere"
```

### `requete_analyser_fra.py`
```python
def requete_analyser(texte):
    """Analyser une requête."""
    return texte.split(",")
```

## Workflow

### Step 1: Save them, each in its language
```bash
$ bb add request_fetch_eng.py@eng | grep -c '^Hash:'
1
$ bb add request_parse_eng.py@eng | grep -c '^Hash:'
1
$ bb add response_make_eng.py@eng | grep -c '^Hash:'
1
$ bb add requete_recuperer_fra.py@fra | grep -c '^Hash:'
1
$ bb add requete_analyser_fra.py@fra | grep -c '^Hash:'
1
```

### Step 2: What is there about requests, in French?
```bash
$ bb search name requete@fra | awk '{print $1}'
requete_analyser
requete_recuperer
```

Sorted by name, one line per name with its hash. Only the names of the language after `@` are searched.

### Step 3: The same question in English
```bash
$ bb search name request@eng | awk '{print $1}'
request_fetch
request_parse
```

`response_make` does not start with `request`, and the French names are in another view.

### Step 4: A full name is a prefix of itself
```bash
$ bb search name request_fetch@eng | awk '{print $1}'
request_fetch
```

Longer names, such as a later `request_fetch_all`, would be listed with it.

### Step 5: Without a language, yours is used
```bash
$ bb whoami language fra eng
Set language: fra eng
$ bb search name requete | awk '{print $1}'
requete_analyser
requete_recuperer
```

### Step 6: For a machine, and when nothing starts with it
```bash
$ bb search name response@eng --json | grep -c '"name": "response_make"'
1
$ (bb search name rien@fra 2>&1 || true) | head -1
No current name starts with 'rien' in fra
```

## Summary

| Command | Purpose |
|---------|---------|
| `bb search name PREFIX[@LANG]` | List the current names starting with PREFIX, in one language |

## Key Insights

1. **Namespace first**: `requete_recuperer`, `request_fetch`: the Lisp habit, the same order in every language.
2. **A view, not a structure**: renaming moves a function between prefixes in one language and never changes its hash.
