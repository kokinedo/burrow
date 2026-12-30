# burrow session kernel: a persistent Python namespace driven by the guest agent.
#
# Control arrives on fd 3 as frames: 4-byte big-endian length, then a 16-byte
# nonce followed by UTF-8 source. Output goes to the ordinary stdout/stderr
# pipes. When a cell finishes, an end marker carrying the nonce and a 3-digit
# status is written to BOTH pipes so the agent knows each stream is drained.
import os, struct, sys, traceback

ctl = os.fdopen(3, "rb", buffering=0)
sys.stdin = open(os.devnull)
ns = {"__name__": "__main__", "__builtins__": __builtins__}


def readn(n):
    chunks = []
    while n:
        b = ctl.read(n)
        if not b:
            raise EOFError
        chunks.append(b)
        n -= len(b)
    return b"".join(chunks)


while True:
    try:
        (n,) = struct.unpack(">I", readn(4))
        body = readn(n)
    except (EOFError, KeyboardInterrupt):
        break
    nonce, src = body[:16], body[16:].decode("utf-8", "replace")
    rc = 0
    try:
        exec(compile(src, "<cell>", "exec"), ns)
    except SystemExit as e:
        rc = e.code if isinstance(e.code, int) else (0 if e.code is None else 1)
    except BaseException as e:
        # Drop this file's own frame so the traceback starts in the cell.
        traceback.print_exception(type(e), e, e.__traceback__.tb_next)
        rc = 1
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    marker = b"\x00\x1eBURROW:" + nonce + b":" + (b"%03d" % (rc & 255)) + b"\n"
    os.write(1, marker)
    os.write(2, marker)
