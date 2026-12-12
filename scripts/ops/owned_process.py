#!/usr/bin/env python3
"""Linux process identity checks for safe supervision of owned children."""
import os
import signal


class IdentityError(Exception):
    pass


def process_starttime(pid):
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        raise IdentityError("invalid PID")
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii") as source:
            stat = source.read()
        # comm may contain spaces or parentheses; state begins after its last ')'.
        tail = stat[stat.rfind(")") + 2 :].split()
        value = int(tail[19])
        if value <= 0:
            raise ValueError
        return value
    except (OSError, ValueError, IndexError) as exc:
        raise IdentityError("cannot read process identity") from exc


def open_owned_process(pid, starttime):
    """Pin the PID first, then verify starttime before returning the pidfd."""
    if not isinstance(starttime, int) or isinstance(starttime, bool) or starttime <= 0:
        raise IdentityError("invalid starttime")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        raise IdentityError("invalid PID")
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise IdentityError("pidfd is unavailable")
    try:
        fd = os.pidfd_open(pid, 0)
    except OSError as exc:
        raise IdentityError("cannot open pidfd") from exc
    try:
        if process_starttime(pid) != starttime:
            raise IdentityError("process identity changed")
        return fd
    except BaseException:
        os.close(fd)
        raise


def signal_owned_process(pid, starttime, sig):
    fd = open_owned_process(pid, starttime)
    try:
        signal.pidfd_send_signal(fd, sig)
    finally:
        os.close(fd)
