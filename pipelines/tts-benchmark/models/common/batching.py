def packs(lengths: list[int], max_rows: int, budget: int):
    """Bound padded input size as B × max(length). Oversized rows run alone."""
    if max_rows < 1 or budget < 1 or any(n < 0 for n in lengths):
        raise ValueError("invalid batch limits or length")
    group = []
    for i in sorted(range(len(lengths)), key=lengths.__getitem__):
        if group and (len(group) == max_rows or (len(group) + 1) * lengths[i] > budget):
            yield group
            group = []
        group.append(i)
    if group:
        yield group
