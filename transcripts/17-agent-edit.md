# Transcript: Editing Without an Editor Window

## Metadata
- ID: 17
- Feature: bb show --tree, bb scratchpad --preview, bb edit through EDITOR
- Date: 2026-12-18
- Status: draft
- Complexity: intermediate

## Overview

`bb edit` and `bb scratchpad` take function names, never a file: bb writes the draft itself and gives its path to `$EDITOR`. A person types in the editor. An agent, or a script, points `EDITOR` at a program that rewrites the file bb gives it: `EDITOR="cp mine.md"` replaces bb's draft with `mine.md`, `EDITOR=true` leaves it as it is. This transcript reads a function and everything it uses with `bb show --tree`, drafts and previews a change, saves two functions together with `bb scratchpad`, then edits one function and meets a stale draft.

## Prerequisites
- `bb` installed and in PATH
- Clean pool for testing

---

# Chapter 1: Read, Draft, Preview, Save

## Source Files

### `leaf_eng.py`
```python
def leaf(n):
    """Leaf."""
    return n + 1
```

### `app_eng.py`
```python
import bb
leaf = bb.resolve("leaf")

def app(n):
    """App."""
    return leaf(leaf(n))
```

## Workflow

### Step 1: Save the two functions
```bash
$ bb add leaf_eng.py@eng | grep -c '^Hash:'
1
$ bb add app_eng.py@eng | grep -c '^Hash:'
1
```

### Step 2: Read app and everything it uses
`bb show --tree` prints what a scratchpad would open: a section per function, top down, with the `# bb:` lines saying which function each `bb.resolve` would be saved on. It saves nothing and opens no editor.

```bash
$ (bb show --tree app@eng 2>&1 || true) | grep -c '^# [a-z]*$'
2
$ (bb show --tree app@eng 2>/dev/null || true) | grep -c 'the one it follows'
1
```

### Step 3: Draft a change, and preview it
`EDITOR=true` gives the draft back unchanged: that is how an agent reads it. After editing the file, `--preview` shows what saving it would do, still without saving.

```bash
$ EDITOR=true bb scratchpad --tree app@eng --preview > pad.md 2> /dev/null
$ sed -i 's/return n + 1/return n + 2/' pad.md
$ (EDITOR="cp pad.md" bb scratchpad --tree app@eng --preview 2>&1 >/dev/null || true) | head -1
Nothing saved (--preview).
```

### Step 4: Save both
```bash
$ EDITOR="cp pad.md" bb scratchpad --tree app@eng --message="plus two" | tail -1
Scratchpad: saved leaf, app
```

---

# Chapter 2: One Function, and a Stale Draft

### Step 5: Edit leaf alone
`--no-ask` makes bb refuse rather than ask, as a script should.

```bash
$ EDITOR=true bb edit leaf@eng --preview > leaf.md 2> /dev/null
$ cp leaf.md leaf_old.md
$ sed -i 's/return n + 2/return n + 3/' leaf.md
$ EDITOR="cp leaf.md" bb edit leaf@eng --no-ask --message="plus three" | grep -c '^Hash:'
1
```

### Step 6: A draft made before a save is refused
`leaf_old.md` was drafted from the version before the one just saved. Saving it would undo the change, so bb refuses and says to draft again.

```bash
$ sed -i 's/return n + 2/return n + 4/' leaf_old.md
$ (EDITOR="cp leaf_old.md" bb edit leaf@eng --no-ask --message="late" 2>&1 || true) | grep -c 'draft again from the current version'
1
```

## Summary

| Command | Purpose |
|---------|---------|
| `bb show --tree NAME@lang` | Read a function and everything it uses, as a scratchpad, nothing saved |
| `EDITOR=true bb edit NAME@lang --preview` | Read the draft `bb edit` would open |
| `EDITOR="cp FILE" bb edit NAME@lang --no-ask` | Save FILE as the new version |
| `EDITOR="cp FILE" bb scratchpad --tree NAME@lang` | The same for a function and everything it uses |

## Key Takeaways

1. **No FILE argument**: `bb edit` and `bb scratchpad` work the same way, through `$EDITOR`.
2. **`--preview` before saving**: it prints what each reference would be saved on and what still needs a `--pick`.
3. **A stale draft is refused**: draft again, change the new draft.
