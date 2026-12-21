"""Package only the static viewer, synthetic export and validated run data."""
import json
import math
import shutil
from pathlib import Path

out = Path('target/pages')
if out.exists():
    shutil.rmtree(out)
shutil.copytree('site', out)
(out / 'runs').mkdir()
index = []
for path in [*sorted(Path('runs').glob('*.json'), reverse=True), Path('example.json')]:
    run = json.loads(path.read_text())
    expected = {(name, clients) for name in ('pg', 'bounded', 'broad') for clients in (1, 4)}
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
    index.append({'viewer': run.get('viewer'), 'file': path.name, 'date': run['date'], 'id': run.get('run')})
(out / 'index.json').write_text(json.dumps(index))
