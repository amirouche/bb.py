# Transcript: How Much Is There to Understand

## Metadata
- ID: 16
- Feature: bb tree --complexity
- Date: 2026-12-17
- Status: draft
- Complexity: intermediate

## Overview

`bb tree` shows what a function depends on. `bb tree --complexity` adds how much there is to understand: figures for each function, measured from its stored code alone, and totals over the function and everything it uses. A function used twice is counted once. Reviews and trust do not change these figures.

## Prerequisites
- `bb` installed and in PATH
- Clean pool for testing

---

# Chapter 1: Three Functions, One Shared

## Source Files

### `leaf_eng.py`
```python
def leaf(n):
    """Leaf."""
    if n > 1 and n < 5:
        return n
    return [x for x in range(n) if x]
```

### `mid_eng.py`
```python
import bb
leaf = bb.resolve("leaf")

def mid(n):
    """Mid."""
    return leaf(n) + leaf(n + 1)
```

### `top_eng.py`
```python
import bb
leaf = bb.resolve("leaf")
mid = bb.resolve("mid")

def top(n):
    """Top."""
    return mid(n) + leaf(n)
```

## Workflow

### Step 1: Save the three functions
```bash
$ bb add leaf_eng.py@eng | grep -c '^Hash:'
1
$ bb add mid_eng.py@eng | grep -c '^Hash:'
1
$ bb add top_eng.py@eng | grep -c '^Hash:'
1
```

### Step 2: Audit top
```bash
$ bb tree top@eng --complexity | head -4
top  [nodes 25, branches 0, depth 0, uses 2]
├── mid  [nodes 28, branches 0, depth 0, uses 1]
│   └── leaf  [nodes 34, branches 4, depth 1, uses 0]
└── leaf  [nodes 34, branches 4, depth 1, uses 0]  (shown above)
```

Each line is one function, measured on its own: `nodes` of its syntax tree (the docstring left out), `branches` (decision points), `depth` of nesting and `uses`, the pool functions it calls directly. `leaf` is used by `top` and by `mid` but is drawn in full once, and counted once.

### Step 3: Read the totals
```bash
$ bb tree top@eng --complexity | sed -n 6,9p
Functions: 3
Longest chain: 3
Nodes: 87
Branches: 4
```

The totals say how much there is to understand before reviewing, reusing or refactoring `top`: three functions, a chain of three, and the 4 branches of `leaf` counted once. `Largest:` lists where the nodes are concentrated.

### Step 4: The same figures for a machine
```bash
$ bb tree top@eng --complexity --json | grep -c '"hash"'
3
```

`--json` gives each function once, with its `0x` hash, then the edges and the totals. The figures come from the hash, so they are the same in every language; only the names change.

### Step 5: A mistake is one line
```bash
$ (bb tree top@eng --checks 2>&1 || true) | head -1
Error: --checks only applies to --complexity
```
