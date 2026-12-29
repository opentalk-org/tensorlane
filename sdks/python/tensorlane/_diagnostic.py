"""Redacted, bounded error text: call sites only, never source or secrets."""

import os


def diagnostic(exc):
    if isinstance(exc, BaseExceptionGroup):
        return diagnostic(exc.exceptions[0])
    # One message line: the owner keeps line breaks only for the call sites
    # below, so a multi-line exception text cannot forge the marker.
    text = f"{type(exc).__name__}: {str(exc).partition(chr(10))[0]}"
    # Keep only call sites. Traceback formatting can read source files and
    # include credentials from literals, arguments or the checkout path.
    frames = []
    tb = exc.__traceback__
    while tb:
        code = tb.tb_frame.f_code
        site = os.path.basename(code.co_filename)[:128]
        frames.append(f"{site}:{tb.tb_lineno} in {code.co_name[:128]}")
        if len(frames) > 8:
            frames.pop(0)
        tb = tb.tb_next
    if frames:
        # Python's own marker, then one indented call site per line. The
        # owner's redaction (tl_core::TRACEBACK) accepts exactly this shape.
        text += "\nTraceback (most recent call last):\n" + "\n".join(f"  {frame}" for frame in frames)
    for key, secret in os.environ.items():
        if key.startswith("TL_SECRET_") and secret:
            text = text.replace(secret, "[redacted]")
    return text.encode("utf-8", "replace")[:32768].decode("utf-8", "ignore").encode("utf-8")
