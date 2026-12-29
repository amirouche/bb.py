# Transcript: Visualizing Dependencies and Cleanup

## Metadata
- ID: 07
- Feature: bb tree, remove
- Date: 2026-02-12
- Status: draft
- Complexity: intermediate

## Overview

This transcript demonstrates pool maintenance commands through a realistic scenario: building a calculator library, visualizing its dependency structure with `bb tree`, then cleaning up by removing functions with `bb remove`, which records each removal and deletes nothing.

The story shows:
- Building a three-level dependency hierarchy (constants → operations → calculator)
- Visualizing the dependency tree with `bb tree`
- Ending the names of one language with `bb remove 0xsha256xHASH@lang`
- Ending every name of a function with `bb remove 0xsha256xHASH`
- Removal refused while current functions follow a name

## Prerequisites
- `bb` installed and in PATH
- `BB_DIRECTORY` configured (or using default `~/.local/bb/`)
- Clean pool for testing

---

# Chapter 1: Building a Calculator Library

We'll build a simple calculator with a clear dependency hierarchy:

```
calculator_main
    ├── add_numbers
    │   └── get_pi
    └── multiply_numbers
        └── get_pi
```

Both `add_numbers` and `multiply_numbers` depend on `get_pi` (a constant provider), and `calculator_main` orchestrates them.

## Source Files

### Mathematical Constant `get_pi_eng.py`
```python
def get_pi():
    """Return the value of pi."""
    return 3.14159
```

### Mathematical Constant (French) `get_pi_fra.py`
```python
def obtenir_pi():
    """Retourner la valeur de pi."""
    return 3.14159
```

### Addition Operation `add_numbers_eng.py`
```python
import bb
get_pi = bb.resolve("get_pi")

def add_numbers(a, b):
    """Add two numbers and a constant pi."""
    return a + b + get_pi._bb_v_0()
```

### Multiplication Operation `multiply_numbers_eng.py`
```python
import bb
get_pi = bb.resolve("get_pi")

def multiply_numbers(a, b):
    """Multiply two numbers by pi."""
    return a * b * get_pi._bb_v_0()
```

### Calculator Main `calculator_main_eng.py`
```python
import bb
add_numbers = bb.resolve("add_numbers")
multiply_numbers = bb.resolve("multiply_numbers")

def calculator_main(x, y):
    """Perform calculations using add and multiply."""
    sum_result = add_numbers._bb_v_0(x, y)
    product_result = multiply_numbers._bb_v_0(x, y)
    return sum_result, product_result
```

## Workflow

### Step 1: Add the constant function (leaf)
```bash
$ PI_HASH=$(bb add get_pi_eng.py@eng | grep '^Hash:' | awk '{print $2}')
```

### Step 2: Add French translation of get_pi
```bash
$ PI_HASH_2=$(bb add get_pi_fra.py@fra | grep '^Hash:' | awk '{print $2}')
$ test "$PI_HASH" = "$PI_HASH_2" && echo "Same hash!"
Same hash!
```

### Step 3: Verify get_pi has both languages
```bash
$ bb history | grep "^Languages:" | head -1
Languages: eng, fra
```

### Step 4: Add addition operation
```bash
$ ADD_HASH=$(bb add add_numbers_eng.py@eng | grep '^Hash:' | awk '{print $2}')
```

### Step 5: Add multiplication operation
```bash
$ MUL_HASH=$(bb add multiply_numbers_eng.py@eng | grep '^Hash:' | awk '{print $2}')
```

### Step 6: Add calculator main
```bash
$ CALC_HASH=$(bb add calculator_main_eng.py@eng | grep '^Hash:' | awk '{print $2}')
```

### Step 7: Verify all functions are in the pool
```bash
$ bb history | grep "^Hash:" | wc -l
4
```

---

# Chapter 2: Visualizing Dependencies with `bb tree`

The `bb tree` command displays the dependency graph in a tree format, showing which functions depend on which. It uses your preferred language from `bb whoami language` to display function names.

### Step 8: Set language preference
```bash
$ bb whoami language eng
Set language: eng
```

### Step 9: Show dependency tree for calculator_main
```bash
$ bb tree $CALC_HASH | head -5
calculator_main — Perform calculations using add and multiply.
├── add_numbers — Add two numbers and a constant pi.
│   └── get_pi — Return the value of pi.
└── multiply_numbers — Multiply two numbers by pi.
    └── get_pi — Return the value of pi.
```

The tree shows the complete dependency graph with docstring summaries: `calculator_main` depends on `add_numbers` and `multiply_numbers`, both of which depend on `get_pi`. Each function names its helpers by name (`bb.resolve("NAME")`), so it follows them: a helper would be marked `out of date` once a newer version of its name exists. A helper named by hash (`bb.ref("0xsha256x<hash>")`) is marked `pinned`: it stays on that exact version, whatever later edits do.

### Step 10: Show tree for a mid-level function
```bash
$ bb tree $ADD_HASH | head -2
add_numbers — Add two numbers and a constant pi.
└── get_pi — Return the value of pi.
```

Only one level of dependencies shown.

### Step 11: Show tree for a leaf function (no dependencies)
```bash
$ bb tree $PI_HASH
get_pi — Return the value of pi.
```

Leaf functions have no dependencies, so the tree is just the function name.

---

# Chapter 3: Removing a Name

Sometimes a name should go while the others stay. `bb remove 0xsha256xHASH@lang` ends the names the function has in one language. Nothing is deleted: the name gets a `remove` step saying who removed it, when and why.

### Step 12: Remove the French name of get_pi
```bash
$ bb remove $PI_HASH@fra --message="nobody reads French here" | head -1
Removed: obtenir_pi@fra $PI_HASH
```

### Step 13: Verify the French name is gone and the English one remains
```bash
$ (bb search resolve obtenir_pi@fra 2>&1 || true) | head -1
No function found with name: obtenir_pi@fra
```

```bash
$ bb search resolve get_pi@eng --hash
$PI_HASH
```

The French name has no current version any more; the English one and the function itself are untouched.

### Step 14: The removal is part of the history
```bash
$ bb history obtenir_pi@fra | grep -A1 "^Remove:" | tail -1
From: obtenir_pi@fra $PI_HASH
```

```bash
$ bb history obtenir_pi@fra | grep -c "nobody reads French here"
1
```

The mapping is still in the pool, so the removed name can still be read by hash:
```bash
$ bb show $PI_HASH@fra | grep "^def "
def obtenir_pi():
```

---

# Chapter 4: Removing Every Name of a Function

`bb remove 0xsha256xHASH` (without the language suffix) removes every name the function has, in every language.

### Step 15: Try to remove get_pi while it is followed
bb refuses to remove a name that current functions still follow, and lists them:
```bash
$ (bb remove $PI_HASH --message="cleanup" 2>&1 || true) | grep -c "still followed"
1
```

Nothing is removed, so no function is left following nothing.

---

# Chapter 5: Cleaning Up

Let's remove all the functions.

Callers go first: a name is removed once nothing current follows it.

### Step 16: Remove calculator_main
```bash
$ bb remove $CALC_HASH --message="cleanup" | head -1
Removed: calculator_main@eng $CALC_HASH
```

### Step 17: Remove multiply_numbers
```bash
$ bb remove $MUL_HASH --message="cleanup" | head -1
Removed: multiply_numbers@eng $MUL_HASH
```

### Step 18: Remove add_numbers
```bash
$ bb remove $ADD_HASH --message="cleanup" | head -1
Removed: add_numbers@eng $ADD_HASH
```

### Step 19: Remove get_pi
Nothing follows it any more:
```bash
$ bb remove $PI_HASH --message="cleanup" | head -1
Removed: get_pi@eng $PI_HASH
```

### Step 20: Verify no function is current
```bash
$ bb search query | head -1
Functions (0 current versions)
```

The functions are still in the pool, each one marked as removed:
```bash
$ bb search query --all | head -1
Functions (4 versions, 0 current)
```

```bash
$ bb search query --all | grep -c "^Status: .*removed"
4
```

---

## Summary

| Command | Purpose | What We Did |
|---------|---------|-------------|
| `bb tree 0xsha256x<hash>` | Visualize dependency tree | Showed 3-level hierarchy |
| `bb tree <name@lang>` | Tree by name | Alternative to hash |
| `bb remove 0xsha256x<hash>@lang` | End the names of one language | Removed the French name, kept the English one |
| `bb remove 0xsha256x<hash>` | End every name of a function | Removed 4 functions |

## Key Insights

1. **`bb tree` uses preferred language**: The command respects your `bb whoami language` setting to display function names. If a function doesn't have your preferred language, it falls back to the first available language.

2. **Tree shows full dependency depth**: Unlike `bb history` which just lists functions, `bb tree` recursively shows all dependencies, making it easy to understand the impact of changes.

3. **`bb remove` has two modes**:
   - `bb remove 0xsha256xHASH@lang` (or `NAME@lang`) - Ends the names of one language; the other languages keep theirs
   - `bb remove 0xsha256xHASH` - Ends every name of the function

4. **`bb remove` protects what follows a name**: A name that current functions follow is not removed; bb lists them, and you change or remove those first.

5. **Removal is a record, not a deletion**: `bb remove` appends a `remove` step to the name's lineage. The function, its mappings and its history stay in the pool, `bb history` says who removed the name and why, and what uses the function by hash keeps running. A removed name is not brought back: saving it again starts a new one.

## Workflow Recommendations

Before removing a function:
1. **Remove callers first**: `bb caller 0xsha256xHASH` shows what uses it
2. **Visualize dependencies**: `bb tree <each-caller>` shows what each caller uses
3. **Consider removing one language only**: `bb remove 0xsha256xHASH@lang`
4. **Say why**: `--message` is what the next reader of `bb history` will see

## Notes

- `bb tree` output format is similar to Unix `tree` command
- `bb remove` deletes no file from `$BB_DIRECTORY/sha256/`; to erase a function added by mistake, delete its files yourself (git, rm)
- `bb search query --all` lists removed functions, with who removed them
- `bb tree` requires at least one language mapping for the function
