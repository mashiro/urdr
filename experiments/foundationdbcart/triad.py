"""Validate archived triad results offline."""

def owner(peers, sample):
    ranks = []
    if len(sample) != 48:
        raise ValueError("incomplete placement")
    for _, copies in sample.values():
        if len(copies) != 2 or len(set(copies)) != 2:
            raise ValueError("missing copy")
        ranks.extend(peers.index(addr) for addr in copies)
    return max((1, 2), key=ranks.count)


def estimate(seconds):
    return 0.51 + 0.78 * seconds / 3600


def validate_model(rows, width):
    expected = [(name, i+1, layout) for name in ('uniform', 'shard')
                for i in range(4) for layout in ('AB', 'BA')[i % 2]]
    if [(r['Workload'], r['Pair'], r['Layout']) for r in rows] != expected:
        raise ValueError("model schedule")
    for r in rows:
        if (r['Workers'] != width or r['Commands'] != 4096 or r['Success'] != 4096
                or r['Errors'] or r['Unknown'] or r['Audit'] != 'pass'):
            raise ValueError("model gate")
