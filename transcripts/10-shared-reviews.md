# Transcript: Shared reviews and trusted peers

## Metadata
- ID: 10
- Feature: bb whoami signing-key, bb review do (signed), bb review list, bb trust publish/import, Signed: in bb history
- Date: 2026-11-05
- Status: draft
- Complexity: intermediate

## Overview
bb only runs code you approved. Reading everything yourself does not scale, so a review can be shared: with a signing key, every verdict you give in `bb review do` is also written to `$BB_DIRECTORY/review/` and signed with `ssh-keygen`. Anyone able to commit can write files there, so a shared review only counts for you when its signature checks out against a peer in your private list of trusted peers. This transcript has Alice review a function and Bob come to trust her review, then shows a tampered review being rejected.

Alice and Bob share one `$BB_DIRECTORY` here, as they would through git. Each has their own private state (config, approvals, trusted peers), selected here with `BB_STATE_DIRECTORY`.

## Prerequisites
- `bb` installed and in PATH
- `ssh-keygen` (OpenSSH 8.0 or newer)

---

# Chapter 1: Alice Signs Her Review

## Source Files

### Show double `show_double_eng.py`
```python
def show_double(x):
    """Print twice x."""
    print(int(x) * 2)
```

## Workflow

### Step 1: Alice gets an SSH key and tells bb to sign with it
```bash
$ ssh-keygen -q -t ed25519 -N "" -C alice -f alice_key
$ env BB_STATE_DIRECTORY=alice bb whoami name Alice
Set name: Alice
$ env BB_STATE_DIRECTORY=alice bb whoami email alice@example.org
Set email: alice@example.org
$ env BB_STATE_DIRECTORY=alice bb whoami signing-key alice_key
Set signing-key: alice_key
```

### Step 2: Alice adds the function and reviews it
Her approval is saved privately, and published as a signed review.

```bash
$ env BB_STATE_DIRECTORY=alice bb add show_double_eng.py@eng
Hash: 0xsha256x622a6c87530d8dac589db37c98dc6608cff82ae935ef0805d5d354ac4b731ee8
Mapping hash: 0xsha256xe4a7d7fc4518a5be3416d1909fd59a624c85f3f5a8a06cf854210c463cfa3d2d
$ yes | env BB_STATE_DIRECTORY=alice bb review do show_double@eng --comment="Read it" | grep "✓"
Security: is it safe to run (no unexpected files, network, subprocess, eval)? [y/n/q]: Correctness: does it do what its name and documentation say? [y/n/q]: Readability: can the next reader understand and maintain it? [y/n/q]: Performance: is its cost in time and memory reasonable for what it does? [y/n/q]: ✓ Function approved and signed review published.
```

### Step 3: Alice adds herself to the shared list of peers
The shared list is a directory of keys, nothing more: nobody trusts it
as a whole.

```bash
$ env BB_STATE_DIRECTORY=alice bb trust publish | cut -d' ' -f1-2
Published: alice@example.org
```

---

# Chapter 2: Bob Decides Whom to Trust

## Workflow

### Step 4: Bob sees the review, but does not trust Alice yet
The review also says under which names Alice read the function: her
verdict is on the logic, whatever the language, but what she saw was one
mapping of it.

```bash
$ env BB_STATE_DIRECTORY=bob bb review list show_double@eng | tail -4 | grep -v ' id: 0xsha256x' | awk 'NR==1 {print $2, $3, $4} NR>1 {print $1, $2, $3}'
untrusted approve Alice
acknowledged: correctness, performance,
read as show_double@eng
$ (env BB_STATE_DIRECTORY=bob bb run show_double@eng 3 2>&1 || true) | head -1
Error: Refusing to run code you have not reviewed (1 function(s) to approve).
```

Alice had her key when she added the function, so what she saved is signed
too: the mapping, and the lineage step saying "Alice added `show_double`".
To Bob they are, for now, signed by a stranger. `bb show` says the same
above the code, of the mapping shown and the step.

```bash
$ env BB_STATE_DIRECTORY=bob bb history show_double | grep '^Signed'
Signed: untrusted (not a peer you trust: bb trust)
Signed: untrusted (not a peer you trust: bb trust)
$ env BB_STATE_DIRECTORY=bob bb show show_double@eng | grep -c '^# bb: .* signed: untrusted'
2
```

### Step 5: Bob imports Alice from the shared list
`bb trust import` shows each entry and asks; here Bob answers `y`.

```bash
$ echo y | env BB_STATE_DIRECTORY=bob bb trust import | tail -1
Trusted peers: 1
```

### Step 6: Alice's review now counts for Bob
```bash
$ env BB_STATE_DIRECTORY=bob bb review list show_double@eng | tail -4 | head -1 | awk '{print $2, $3, $4}'
trusted approve Alice
$ env BB_STATE_DIRECTORY=bob bb run show_double@eng 3
6
$ env BB_STATE_DIRECTORY=bob bb history show_double | grep '^Signed'
Signed: trusted
Signed: trusted
$ env BB_STATE_DIRECTORY=bob bb show show_double@eng | grep '^# bb: mapping' | cut -d' ' -f5-
signed: trusted (alice@example.org)
```

---

# Chapter 3: A Tampered Review

Someone with commit access edits Alice's review. The signature no longer
matches, so the review stops counting.

## Workflow

### Step 7: Change one word of the signed review
```bash
$ sed -i 's/Read it/Never read it/' $BB_DIRECTORY/review/*/*/*/*/*.json
$ env BB_STATE_DIRECTORY=bob bb review list show_double@eng | tail -4 | head -1 | awk '{print $2, $3, $4}'
invalid approve Alice
$ (env BB_STATE_DIRECTORY=bob bb run show_double@eng 3 2>&1 || true) | head -1
Error: Refusing to run code you have not reviewed (1 function(s) to approve).
```

---

## Summary

| Command | Purpose |
|---------|---------|
| `bb whoami signing-key PATH` | Sign your reviews with this SSH key (PATH.pub next to it) |
| `bb review do X --comment=COMMENT` | Answer for security, correctness, readability and performance: yes to all approves, a no rejects (`r`) or skips (`s`); with a key, publishes a signed review naming what was acknowledged |
| `bb review list X` | Every review of X, newest first, each with its id (`bb history 0xsha256x...` shows one): `current` (the latest of a trusted key, which counts), `earlier` (a trusted key's older one), or `hint` (untrusted or invalid, never counts) |
| `bb trust publish` | Add yourself to the shared list of peers |
| `bb trust import` | Copy peers from the shared list into yours, one by one |
| `bb trust add/remove/list` | Manage your trusted peers directly |

## Key Insights

1. **Only your private list is trusted, and your own key**: both live in your state directory, outside the shared `$BB_DIRECTORY`. A review you signed counts on every machine where you sign with that key and email. The shared list is only a place to find keys.

2. **Signatures, not files, carry trust**: a review counts when it is signed by a key you trust, for the function it names. An edited, moved or forged review is invalid.

3. **What you save is signed too**: with a signing key, each function, mapping, lineage step and worklog you save is signed. It says who vouches for a version; it never decides what may run, which stays with reviews.

4. **A review is written once and names no other**: changing your mind writes another signed review and the earlier one stays in `review/`. Which one counts is read, not recorded: the latest of each trusted key. A review by a key you do not trust is a hint, listed and never counted.

5. **An approval is four answers**: security, correctness, readability and performance are asked one by one and recorded in the review (`ack`); a peer's approval that does not name all four does not count.
6. **Rejections count too**: while a trusted peer's latest verdict is a rejection, it cancels trusted approvals of that hash. Your own verdict always wins.
