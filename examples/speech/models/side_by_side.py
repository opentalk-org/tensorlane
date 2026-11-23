"""The takes of a batch in threads, for a runtime that releases the interpreter lock while it generates
and keeps no state between calls. `takes.each` is the same loop one take at a time."""


def side_by_side(requests, generate):
    """`generate(request)` for every request at once: one audio per request, in order, or the
    exception that take failed with."""
    from concurrent.futures import ThreadPoolExecutor

    def one(request):
        try:
            return generate(request)
        except Exception as error:
            return error

    with ThreadPoolExecutor(max(1, len(requests))) as pool:
        return list(pool.map(one, requests))
