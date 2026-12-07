"""Decode lossless delta/count pairs from the Twitter latency logs."""
from collections import Counter

def histogram(path):
    lines=[l for l in path.read_text().splitlines() if l.startswith('LATENCY_NS ')]
    if len(lines)!=1: raise ValueError(f'expected one latency histogram in {path}')
    data=bytes.fromhex(lines[0].split(' ',1)[1])
    def numbers():
        val=shift=0
        for byte in data:
            val|=(byte&127)<<shift
            if byte&128:
                shift+=7
            else:
                yield val
                val=shift=0
        if shift: raise ValueError('truncated histogram')
    it=numbers()
    bins=Counter()
    ns=0
    for delta in it:
        ns+=delta
        n=next(it)
        assert n>0 and ns not in bins
        bins[ns]=n
    return bins
def percentile(bins,index):
    count=0
    for ns,n in sorted(bins.items()):
        count+=n
        if count>index:return ns
    raise ValueError('percentile outside range')
