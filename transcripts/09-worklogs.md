# Transcript: Worklogs

## Metadata
- ID: 09
- Feature: bb worklog new/translate/list/show, bb history
- Date: 2026-11-05
- Status: draft
- Complexity: beginner

## Overview
A worklog is a note about work done, like an empty git commit. It is neither a function nor a mapping: it has its own id (a UUIDv7) and can be attached to function translations, or to nothing. Like functions, worklogs can be translated; each translation, the original included, gets its own hash. This transcript writes a worklog about a greeting function, translates it to French, and shows how the reader's preferred language decides which translation is displayed.

## Prerequisites
- `bb` installed and in PATH
- `BB_DIRECTORY` configured (or using default `~/.local/bb/`)

---

# Chapter 1: A Note About a Function

Alice writes in English. Her first preferred language decides the
language of new worklogs.

## Source Files

### Greeting `greet_eng.py`
```python
def greet(name):
    """Greet someone by name."""
    return f"Hello, {name}!"
```

## Workflow

### Step 1: Alice introduces herself
```bash
$ bb whoami name Alice
Set name: Alice
$ bb whoami language eng
Set language: eng
```

### Step 2: Add the greeting
```bash
$ bb add greet_eng.py@eng
Hash: 0xsha256xb22535783f095b33ce8e09e26041b3e8ff9825902ecc51f9fc63674532cdccfc
Mapping hash: 0xsha256x211380211c76b33b0182e5fa08cb8897ebe5a280f2180b5656163329fc44d309
```

### Step 3: Write a worklog attached to the English translation
`greet@eng` resolves to the exact translation: function hash, language
and mapping hash.

```bash
$ WORKLOG=$(bb worklog new greet@eng --message="Wrote a first greeting" | grep '^Worklog:' | awk '{print $2}')
```

### Step 4: Read it back
```bash
$ bb worklog show $WORKLOG
Worklog: $WORKLOG@eng
Attached: 0xsha256xb22535783f095b33ce8e09e26041b3e8ff9825902ecc51f9fc63674532cdccfc@eng@0xsha256x211380211c76b33b0182e5fa08cb8897ebe5a280f2180b5656163329fc44d309

Wrote a first greeting
```

---

# Chapter 2: Translating the Worklog

The worklog keeps its id; the French message is stored next to the
English one, with its own hash. Without `-m`, bb would open `$EDITOR`
with the original message shown as comments.

## Workflow

### Step 5: Add a French translation
```bash
$ bb worklog translate $WORKLOG fra --message="Écrit une première salutation"
Message hash: 0xsha256x62cddce1ae449ccf33a013c15310034bc8713b3a9a10e1bf16771114b3898a68
```

### Step 6: A French reader sees the French message
```bash
$ bb whoami language fra eng
Set language: fra eng
$ bb worklog show $WORKLOG
Worklog: $WORKLOG@fra
Attached: 0xsha256xb22535783f095b33ce8e09e26041b3e8ff9825902ecc51f9fc63674532cdccfc@eng@0xsha256x211380211c76b33b0182e5fa08cb8897ebe5a280f2180b5656163329fc44d309

Écrit une première salutation
```

### Step 7: The original is one suffix away
```bash
$ bb worklog show $WORKLOG@eng | head -1
Worklog: $WORKLOG@eng
```

---

# Chapter 3: Listing Everything

A worklog does not need a function: this one is a plain note, written
in French because French now comes first in Alice's languages.

`bb worklog list` shows every worklog whatever its language, newest
first. `bb history` shows functions and worklogs together.

## Workflow

### Step 8: A note attached to nothing
```bash
$ bb worklog new --message="Une note sans fonction" | grep '^Message hash:'
Message hash: 0xsha256x6c8ed4cb15fce8926fb2bc1fe508fb5e3558b00979e813ab8c882680380371ba
```

### Step 9: List all worklogs (ids and dates left out here)
```bash
$ bb worklog list | grep -v "^Worklog:" | grep -v "^Date:"
Author: Alice
Languages: fra

    Une note sans fonction

Author: Alice
Languages: eng, fra
Attached: 0xsha256xb22535783f095b33ce8e09e26041b3e8ff9825902ecc51f9fc63674532cdccfc@eng@0xsha256x211380211c76b33b0182e5fa08cb8897ebe5a280f2180b5656163329fc44d309

    Écrit une première salutation
```

### Step 10: The pool log counts both kinds
```bash
$ bb history | head -1
Pool History (1 functions, 1 lineage step, 2 worklogs, 1 mapping, 3 messages)
```

---

## Summary

| Command | Purpose |
|---------|---------|
| `bb worklog new [name@lang ...] --message=MSG` | Write a worklog in your preferred language, optionally attached to translations |
| `bb worklog translate ID LANG --message=MSG` | Add a translation of a worklog |
| `bb worklog show ID[@lang]` | Show one worklog |
| `bb worklog list` | List every worklog, newest first |
| `bb history` | Functions and worklogs together, newest first |

## Key Insights

1. **Worklogs are their own kind of object**: not a function, not a mapping. They are identified by a UUIDv7, which sorts by creation time.

2. **Every translation is content-addressed**: the original and each translation get a hash of their language and text.

3. **Attachments point to exact translations**: `hash@lang@mapping_hash`, so a note about the English wording stays about that wording.

4. **The reader's languages decide what is shown**: the first preferred language with a translation wins, then the original.
