"""Check each rotation before pooling its raw measurements for the viewer."""
import json
import math
import sys
from pathlib import Path
from statistics import mean, median

SCENARIOS = ('base', 'band', 'benefits', 'revised')
ENGINES = ('manual', 'generated', 'rama')


def percentile(xs, p):
    return sorted(xs)[math.ceil(len(xs)*p/100)-1]


def summarize(run):
    assert run['workload'] == 'declarative' and run['seed'] == 8217
    expected = {(s, e, t) for s in SCENARIOS for e in ENGINES for t in range(1, 4)}
    data = {}
    for r in run['results']:
        key = (r['scenario'], r['engine'], r['trial'])
        expected.remove(key)
        data[key] = r
        assert r['verified'] == 48 and math.isfinite(r['buildMs']) and r['buildMs'] > 0
        for name in ('ack', 'read'):
            xs = r[name]['samples']
            assert len(xs) == 40 and all(math.isfinite(x) and x >= 0 for x in xs)
            for p in (50, 95, 99):
                assert r[name][f'p{p}'] == percentile(xs, p)
        if r['engine'] != 'rama':
            assert len(r['sqlRows']) == 40 and all(isinstance(x, int) and x > 0 for x in r['sqlRows'])
    assert not expected
    summary = []
    for s in SCENARIOS:
        for i in range(1, 4):
            assert data[s, 'manual', i]['sqlRows'] == data[s, 'generated', i]['sqlRows']
        for e in ENGINES:
            group = [data[s, e, i] for i in range(1, 4)]
            row = dict(scenario=s, engine=e, build=median(r['buildMs'] for r in group))
            for metric in ('ack', 'read'):
                xs = [x for r in group for x in r[metric]['samples']]
                for p in (50, 95):
                    row[f'{metric}{p}'] = percentile(xs, p)
            if e != 'rama':
                row['sqlRows'] = mean(x for r in group for x in r['sqlRows'])
            summary.append(row)
    return summary


if __name__ == '__main__':
    for r in summarize(json.loads(Path(sys.argv[1]).read_text())):
        print('| {scenario} | {engine} | {ack50:.2f} / {ack95:.2f} | {read50:.2f} / {read95:.2f} | {build:.0f} |'.format(**r),
              f"{r['sqlRows']:.3f} |" if 'sqlRows' in r else '— |')
