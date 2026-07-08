#!/usr/bin/env python
"""
dslogs — pretty-print 6.5840 topic-tagged logs.

Reads lines in the format produced by util.go's Debug():
    <6-digit time> <4-char TOPIC> <message>
e.g.  006042 VOTE S2 granting vote to S1

Colorizes by topic, and with -c/--columns N fans messages into one column
per peer (the peer id is read from the "S<n>" that starts each message).

Usage:
    VERBOSE=1 go test -run TestName ./pkg/ 2>&1 | python3 dslogs.py
    VERBOSE=1 go test -run TestName ./pkg/ 2>&1 | python3 dslogs.py -c 5
    ... | python3 dslogs.py -j VOTE,LEAD        # show ONLY these topics
    ... | python3 dslogs.py -i TIMR             # hide these topics

Deps:  pip install typer rich
"""
import sys
from typing import Optional

import typer
from rich import print
from rich.columns import Columns
from rich.console import Console

# topic -> color; keys must match the 4-char codes emitted by util.go
TOPICS = {
    "TIMR": "#9a9a99",
    "VOTE": "#67a0b2",
    "LEAD": "#d0b343",
    "TERM": "#70c43f",
    "LOG1": "#4878bc",
    "LOG2": "#398280",
    "CMIT": "#98719f",
    "PERS": "#d08341",
    "SNAP": "#FD971F",
    "DROP": "#ff615c",
    "CLNT": "#00813c",
    "TEST": "#fe2c79",
    "INFO": "#ffffff",
    "WARN": "#d08341",
    "ERRO": "#fe2626",
    "TRCE": "#fe2626",
}


def list_topics(value: Optional[str]):
    if value is None:
        return value
    return value.split(",")


def main(
    file: typer.FileText = typer.Argument(None, help="File to read; stdin otherwise"),
    colorize: bool = typer.Option(True, "--no-color"),
    n_columns: Optional[int] = typer.Option(None, "--columns", "-c"),
    ignore: Optional[str] = typer.Option(None, "--ignore", "-i", callback=list_topics),
    just: Optional[str] = typer.Option(None, "--just", "-j", callback=list_topics),
):
    topics = list(TOPICS)

    input_ = file if file else sys.stdin
    if just:
        topics = just
    if ignore:
        topics = [t for t in topics if t not in set(ignore)]
    topics = set(topics)

    console = Console()
    width = console.size.width

    panic = False
    for line in input_:
        try:
            # parse by fixed column positions (the format contract)
            time = int(line[:6])
            topic = line[7:11]
            msg = line[12:].strip()

            if topic not in topics:
                continue

            # peer id = the digit right after the leading "S"
            if topic != "TEST":
                i = int(msg[1])

            if colorize and topic in TOPICS:
                color = TOPICS[topic]
                msg = f"[{color}]{msg}[/{color}]"

            # single column (default, and always for TEST lines)
            if n_columns is None or topic == "TEST":
                print(time, msg)
            # one column per peer
            else:
                cols = ["" for _ in range(n_columns)]
                cols[i] = msg
                col_width = int(width / n_columns)
                cols = Columns(cols, width=col_width - 1, equal=True, expand=True)
                print(cols)
        except Exception:
            # non-conforming lines (test framework output, panics) print as-is
            if line.startswith("panic"):
                panic = True
            if not panic:
                print("#" * console.width)
            print(line, end="")


if __name__ == "__main__":
    typer.run(main)
