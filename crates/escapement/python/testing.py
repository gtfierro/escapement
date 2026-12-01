"""Test functions for the pool: each computes what its twin in src/testing.rs
computes, with the same floating-point operations in the same order. (No
sum(): since Python 3.12 it rounds differently.)

Parameters steer them: "ports" lists the template's ports, "raise_at" the
anchors at which summary raises, and "exit", "sleep", "big" and "spawn"
make a function crash, sleep, return too much or start a subprocess, for
the tests of isolation. "pids", when set, is a file each such function
appends its process id to.
"""

import math
import os
import subprocess
import sys
import time

import polars as pl

TIME = pl.Datetime("ns", "UTC")


def bounded(t):
    return 0.0 if t is None else float(t)


def summary_value(anchor, parameters, rows, inputs):
    s = float(anchor) * 0.5 + float(parameters)
    for i, (role, stream, t, v, text) in enumerate(rows):
        x = v if v is not None else float(len(text.encode())) * 3.0
        s += float(i + 1) * (bounded(t) + x + float(len(role.encode())) + float(len(stream.encode())) * 0.25)
    for j, (cs, ce, rs, re, context, port) in enumerate(inputs):
        s += float(j + 1) * 0.125 * (
            bounded(cs) + bounded(ce)
            + bounded(rs) + bounded(re) + float(len(context.encode()))
            + (1.0 if port is not None else 0.0))
    return s


def misbehave(parameters):
    if pids := parameters.get("pids"):
        with open(pids, "a") as f:
            f.write(f"{os.getpid()}\n")
    if parameters.get("spawn"):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        with open(parameters["pids"], "a") as f:
            f.write(f"{child.pid}\n")
    if parameters.get("exit"):
        os._exit(3)
    if seconds := parameters.get("sleep"):
        time.sleep(seconds)


def frame(t, value):
    return pl.DataFrame({"time": pl.Series([t], dtype=pl.Int64).cast(TIME), "value": [value]})


def summary(rows, context):
    parameters = context["parameters"]
    misbehave(parameters)
    if context["anchor_ns"] in parameters.get("raise_at", ()):
        raise ValueError(f"raised at {context['instance']}/{context['anchor_ns']}")
    listed = list(zip(rows["role"].to_list(), rows["stream"].to_list(),
                      rows["time"].dt.epoch("ns").to_list(), rows["value"].to_list(),
                      rows["text"].to_list()))
    inputs = [(i["covers_ns"][0], i["covers_ns"][1],
               i["reads_ns"][0], i["reads_ns"][1], i["context"], i.get("port"))
              for i in context["inputs"]]
    s = summary_value(context["anchor_ns"], len(parameters), listed, inputs)
    start = context["body_ns"][0]
    if big := parameters.get("big"):
        return {p: pl.DataFrame({"time": pl.Series([start], dtype=pl.Int64).cast(TIME),
                                 "value": pl.Series([None], dtype=pl.Float64),
                                 "text": ["x" * big]}) for p in parameters["ports"]}
    return {p: frame(start, s + float(i)) for i, p in enumerate(parameters["ports"])}


def summary_vectorized(rows, context):
    ns = lambda frame, c: frame[c].dt.epoch("ns").to_list()
    by_window = {}
    for key in zip(rows["instance"].to_list(), ns(rows, "anchor"), rows["role"].to_list(),
                   rows["stream"].to_list(), ns(rows, "time"), rows["value"].to_list(),
                   rows["text"].to_list()):
        by_window.setdefault(key[:2], []).append(key[2:])
    inputs = context["inputs"]
    inputs_by = {}
    for key in zip(inputs["instance"].to_list(), ns(inputs, "anchor"), ns(inputs, "covers_start"),
                   ns(inputs, "covers_end"),
                   ns(inputs, "reads_start"), ns(inputs, "reads_end"),
                   inputs["context"].to_list()):
        inputs_by.setdefault(key[:2], []).append((*key[2:], None))
    windows = context["windows"]
    out = {}
    for instance, anchor, start in zip(windows["instance"].to_list(), ns(windows, "anchor"),
                                       ns(windows, "body_start")):
        parameters = context["instances"][instance]["parameters"]
        misbehave(parameters)
        s = summary_value(anchor, len(parameters), by_window.get((instance, anchor), []),
                          inputs_by.get((instance, anchor), []))
        big = parameters.get("big")
        for i, p in enumerate(parameters["ports"]):
            port = out.setdefault(p, {"instance": [], "time": [], "value": [], "text": []})
            port["instance"].append(instance)
            port["time"].append(start)
            port["value"].append(None if big else s + float(i))
            port["text"].append("x" * big if big else None)
    ports = next(iter(context["instances"].values()))["parameters"]["ports"]
    empty = {"instance": [], "time": [], "value": [], "text": []}
    return {p: pl.DataFrame({
        "instance": pl.Series(out.get(p, empty)["instance"], dtype=pl.String),
        "time": pl.Series(out.get(p, empty)["time"], dtype=pl.Int64).cast(TIME),
        "value": pl.Series(out.get(p, empty)["value"], dtype=pl.Float64),
        "text": pl.Series(out.get(p, empty)["text"], dtype=pl.String),
    }) for p in ports}


def running(rows, context):
    parameters = context["parameters"]
    previous, inflow = [], 0.0
    for role, v in zip(rows["role"].to_list(), rows["value"].to_list()):
        if v is None:
            continue
        if role == "prev":
            previous.append(v)
        else:
            inflow += v
    if previous:
        s = -0.0
        for x in previous:
            s += x
        mean = s / float(len(previous))
    else:
        mean = 0.0
    total = mean + inflow
    if (cap := parameters.get("cap")) is not None:
        total = min(total, float(cap))
    start = context["body_ns"][0]
    return {p: frame(start, total * 2.0 if p == "p1" else total) for p in parameters["ports"]}


def signed(rows, context):
    count, latest = 0, None
    for role, v in zip(rows["role"].to_list(), rows["value"].to_list()):
        if role == "prev":
            latest = v
        else:
            count += 1
    if latest is not None and latest == 0.0 and math.copysign(1.0, latest) < 0:
        v = 1.0
    else:
        v = -0.0 if count % 2 == 1 else 0.0
    start = context["body_ns"][0]
    return {p: frame(start, v) for p in context["parameters"]["ports"]}
