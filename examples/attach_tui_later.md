# Attach TUI Later (JSONL follow)

1) Run a long job and write JSONL events:

```bash
python examples/scheduler_jsonl.py --event-jsonl /tmp/acty_events.jsonl
```

2) In another shell, attach the TUI and follow:

```bash
acty-tui follow /tmp/acty_events.jsonl
```

3) For a completed run, replay:

```bash
acty-tui replay /tmp/acty_events.jsonl --speed 2.0
```
