"""Package only the static viewer, synthetic export and validated run data."""
import json
import sys
sys.dont_write_bytecode = True
from declarative import summarize
import math
import shutil
from pathlib import Path

out = Path('target/pages')
if out.exists():
    shutil.rmtree(out)
shutil.copytree('site', out)
(out / 'runs').mkdir()
mixed = []
projections = []

def validate_mixed(run):
    assert run['depth'] == 2 and len(run['events']) == 100
    assert len({event['id'] for event in run['events']}) == 100
    three = run['workload'] == 'three-way'
    paired = run['workload'] == 'paired'
    contracts = ('original', 'strict') if paired else ('original',)
    expected = {(engine, pct, contract) for contract in contracts for engine in ('pg-live', 'pg-view', 'rama-live', 'rama-view')
                for pct in (5, 20, 50)}
    if three:
        expected = {(engine, pct, 'original' if engine == 'pg-early' else 'strict', trial)
                    for engine in ('pg-tx', 'pg-worker', 'rama-view', 'pg-early')
                    for pct in (5, 20, 50) for trial in range(1, 5)}
    for row in run['results']:
        contract = row['contract'] if paired or three else row.get('contract', 'original')
        key = (row['engine'], row['writePercent'], contract)
        expected.remove(key + (row['trial'],) if three else key)
        writes = row['writePercent'] * 2
        assert row['clients'] == 4 and row['violations'] == 0
        assert row['grants'] == row['revocations'] == 5
        assert row['elapsed'] > 0 and math.isclose(row['ops'], 200000 / row['elapsed'])
        trace = row['trace']
        assert len(trace) == 200 - writes
        assert all(0 <= t['required'] <= writes and 0 <= t['version'] <= writes for t in trace)
        assert row['stale'] == sum(t['version'] < t['required'] for t in trace)
        if paired or three:
            assert len(row['probes']) == 10
            for burst, probe in enumerate(row['probes'], start=1):
                assert probe['required'] == probe['version'] == burst * (writes // 10)
                assert probe['attempts'] >= 1
                if contract == 'strict':
                    assert probe['attempts'] == 1 and row['stale'] == 0
        assert row['restricted'] == sum(t['viewer'] == 'staff' for t in trace)
        assert 0 < row['restricted'] < len(trace)
        for k, n in [('read', 200-writes), ('ack', writes), ('visible', 10), ('catchup', 10)]:
            xs = sorted(row[k]['samples'])
            assert len(xs) == n and all(math.isfinite(x) and x >= 0 for x in xs)
            for p in (50, 95, 99):
                assert row[k][f'p{p}'] == xs[math.ceil(p*n/100)-1]
    assert not expected

index = []
for path in [*sorted(Path('runs').glob('*.json'), reverse=True), Path('example.json')]:
    run = json.loads(path.read_text())
    if run.get('workload') == 'declarative':
        projections.append(dict(file=path.name, date=run['date'], rows=summarize(run)))
        shutil.copyfile(path, out / 'runs' / path.name)
        continue
    if run.get('workload') in ('mixed', 'paired', 'three-way'):
        validate_mixed(run)
        shutil.copyfile(path, out / 'runs' / path.name)
        mixed.append({'workload': run['workload'], 'file': path.name, 'date': run['date'], 'id': run.get('run')})
        continue
    finance = run.get('workload') == 'finance'
    readers = ('pg-live', 'pg-view', 'rama-live', 'rama-view') if finance else ('pg', 'bounded', 'broad')
    if finance:
        root = run['summary']
        assert root['employees'] == 8000 and root['open'] == 250
        assert root['cost'] == root['payroll'] + root['budget']
        for key in ('employees', 'open', 'payroll', 'budget'):
            assert root[key] == sum(item[key] for item in root['breakdown'])
    expected = {(name, clients) for name in readers for clients in (1, 4)}
    for row in run['results']:
        expected.remove((row['engine'], row['clients']))
        samples = sorted(row['samples'])
        assert not row['errors'] and len(samples) == (50 if row['clients'] == 1 else 40)
        assert all(math.isfinite(v) and v >= 0 for v in samples)
        for p in (50, 95, 99):
            assert row[f'p{p}'] == samples[math.ceil(len(samples)*p/100)-1]
    assert not expected and run['depth'] == 2 and run['people'] == 21
    assert run['roles'] == {None: 21, 'partner': 3}[run.get('viewer')]
    shutil.copyfile(path, out / 'runs' / path.name)
    index.append({'finance': finance, 'viewer': run.get('viewer'), 'file': path.name, 'date': run['date'], 'id': run.get('run')})
index.sort(key=lambda item: item['date'], reverse=True)
(out / 'index.json').write_text(json.dumps(index))
(out / 'mixed.json').write_text(json.dumps(sorted(mixed, key=lambda x: x['date'], reverse=True)))
(out / 'projections.json').write_text(json.dumps(sorted(projections, key=lambda x: x['date'], reverse=True)))
