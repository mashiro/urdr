"""Reduce saved trial results offline."""
import gzip
import json
from pathlib import Path
import re
import sys

phase_name = 'earlythree'

def passes(m, b, drain, rate):
    return (not m['Limited'] and not m['Errors'] and m['Rate'] >= rate*.99
            and m['P99US'] < 1000000 and b['Complete'] and not b['Growing']
            and 0 <= drain <= 30000000000)


def stages(data):
    for line in data.splitlines():
        tag, _, value = line.partition(' ')
        if tag == 'STAGE':
            rate, start = map(int, value.split())
            row = dict(rate=rate, start=start, status=[], ten=[])
        elif tag in ('WARM', 'MEASURE', 'BACKLOG'):
            row[tag.lower()] = json.loads(value)
        elif tag == 'STATUS':
            try:
                row['status'].append(json.loads(value.split(' ', 2)[2])['cluster'])
            except (ValueError, KeyError, IndexError):
                continue
        elif tag == 'TEN':
            row['ten'].append(json.loads(value))
        elif tag == 'DRAIN':
            row['drain'] = int(value)
            row['pass'] = (passes(row['measure'], row['backlog'], int(value), rate)
                           and not row['warm']['Limited'] and not row['warm']['Errors'])
            yield row


def audit(log, levels):
    rows = list(stages(log))
    if [r['rate'] for r in rows]!=levels or '--- PASS: TestCapacityRun' not in log:
        raise ValueError('missing driver result')
    lines = log.splitlines()
    index, = [i for i,s in enumerate(lines) if s.startswith('DURABLE ')]
    durable = json.loads(lines[index][8:])
    confirmed, errors = 65536, 0
    for row in rows:
        if len(row['ten'])!=4 or len(row['status'])!=3:
            raise ValueError('incomplete samples')
        for cohort,seconds in [('warm',10),('measure',40)]:
            w = row[cohort]
            if (w['Offered']!=row['rate']*seconds or
                    w['Offered']!=sum(w[k] for k in ('OK','Errors','Busy','Late'))):
                raise ValueError('load mismatch')
            confirmed += w['OK']
            errors += w['Errors']
    n = confirmed+durable['Unconfirmed']
    # TestCapacityRun samples settled progress on both sides of indexedAudit.
    # A settled sample from the last rate cannot stand in for the final ACK.
    drain = max(i for i,s in enumerate(lines) if s.startswith('DRAIN '))
    sql, = [i for i,s in enumerate(lines) if s.startswith('AUDITED ')]
    before, = [s for s in lines[drain+1:sql] if s.startswith('PROGRESS ')]
    after, = [s for s in lines[index+1:] if s.startswith('PROGRESS ')]
    settled = rf'PROGRESS ms committed/acked/backlog \d+ \[{n} {n} 0\] <nil>'
    if (confirmed!=durable['Confirmed'] or durable['Invalid'] or durable['Lost']
            or errors!=durable['MissingAfterError']+durable['Unconfirmed']
            or sql>=index or lines[sql]!=f'AUDITED receipts {n} units {2*n}'
            or not all(re.fullmatch(settled,s) for s in (before,after))):
        raise ValueError('audit mismatch')
    return next((r['rate'] for r in rows if not r['pass']),None)



def host(samples, start):
    data = [s for s in samples if 10 <= s[0]-start/1000 < 50]
    if len(data)<2:
        return {'samples':len(data)}
    a, b = data[0], data[-1]
    dt = b[0]-a[0]
    cpu = [y-x for x, y in zip(a[1], b[1])]
    pressure = lambda s: int(s[6].split('total=')[1])
    row = dict(seconds=dt, busy=100*(1-(cpu[3]+cpu[4])/sum(cpu)),
               steal=100*cpu[7]/sum(cpu),
               samples=len(data),
               pressure=(pressure(b)-pressure(a))/(10000*dt),
               networkMB=(sum(b[5])-sum(a[5]))/1e6/dt)
    for name, ticks in a[2].items():
        if name in b[2]:
            if b[2][name]>=ticks:
                row[name]=(b[2][name]-ticks)/((a[9] if len(a)>9 else 100)*dt)
    row={k:round(v,3) for k,v in row.items()}
    row['disk']=max((round((b[3][k][2]-v[2])/(10*dt),3) for k,v in a[3].items() if k in b[3]),default=None)
    if len(a)>7:
        row['peakUsedBytes']=max(s[7] for s in data)
        row['peakRSSBytes']={role:max(s[4].get(role,0)*s[8] for s in data)
                             for role in set().union(*(s[4] for s in data))}
    return row


def intervals(root):
    """Summarize live samples independently of phase completion or eligibility."""
    if (root/'job.log').exists():  # Archived crossover logs.
        starts=re.findall(r'WIDTH_STAGE (\w+) (\d+) (\d+)',(root/'job.log').read_text())
        pattern='monitor-{}.jsonl'
    else:
        starts=[(phase_name,rate,stamp) for rate,stamp in re.findall(
            r'^STAGE (\d+) (\d+)$',(root/(phase_name+'.log')).read_text(),re.M)]
        pattern=phase_name+'-stats{}'
    samples=[]
    count = 7 if any((root/pattern.format(i)).exists() for i in range(3,7)) else 3
    for rank in range(count):
        source=root/pattern.format(rank)
        samples.append([json.loads(line) for line in source.read_text().splitlines()] if source.exists() else [])
    for phase,rate,stamp in starts:
        yield dict(phase=phase,rate=int(rate),start=int(stamp),hosts=[host(s,int(stamp)) for s in samples])


def nodes(cluster):
    return {int(p['locality']['zoneid'], 16)-1:r for p in cluster['processes'].values()
            for r in p['roles'] if r['role']=='storage'}


def placement(status):
    versions = [nodes(c) for c in status]
    out = {}
    for rank,r in versions[-1].items():
        old = versions[0][rank]
        assert old['id']==r['id']
        out[rank]=[r['stored_bytes']]+[r[k]['counter']-old[k]['counter']
                for k in ('bytes_queried','mutation_bytes','total_queries','mutations')]
    return out


def read(root, name):
    path = root/name
    if path.exists():
        return path.read_text()
    with gzip.open(str(path)+'.gz','rt') as f:
        return f.read()


def shared_host(samples, start):
    data = [s for s in samples if 10 <= s[0]-start/1000 < 50]
    a, b = data[0], data[-1]
    dt = b[0]-a[0]

    def value(sample, key, group=2):
        return int(next(x.split()[1] for x in sample[group] if x.startswith(key+' ')))

    def delta(key, group=2):
        return value(b,key,group)-value(a,key,group)

    def psi(sample):
        return [int(x.split('total=')[1]) for x in sample[2] if x.startswith('some ')]

    row = dict(seconds=dt, cores=delta('usage_usec')/1e6/dt, sql=delta('usage_usec',3)/1e6/dt,
               throttled=100*delta('nr_throttled')/delta('nr_periods'),
               cpu_psi=(psi(b)[0]-psi(a)[0])/1e4/dt,
               io_psi=(psi(b)[1]-psi(a)[1])/1e4/dt)
    for key in [x.split()[0] for x in a[2] if '.pid ' in x]:
        if any(x.startswith(key+' ') for x in b[2]):
            row[key[:-4]]=delta(key)/(100*dt)
    return {k:round(v,3) for k,v in row.items()}


def distributed(data, count):
    boundaries=[int(x.split()[1]) for x in data.splitlines() if x.startswith('BOUNDARIES ')]
    samples=[json.loads(x.split(' ',1)[1]) for x in data.splitlines() if x.startswith('PLACEMENT ')]
    if len(boundaries)!=2 or min(boundaries)<2 or len(samples)!=2:
        return False
    for sample in samples:
        addresses=set()
        if set(sample)!={'head','history','outcome'}:
            return False
        for pairs in sample.values():
            if not sum(pairs.values()):
                return False
            for pair in pairs:
                parts=pair.split(',')
                if len(parts)!=2 or len({part.split(':')[0] for part in parts})!=2:
                    return False
                addresses.update(parts)
        if len(addresses)!=count:
            return False
    return True


def summarize(row, block, data, samples, shared, durable):
    for w in (row['measure'],row['warm']):
        assert w['Offered']==w['OK']+w['Late']+w['Busy']+w['Errors']
    cs = row.pop('status')
    assert len(cs)==3
    row['storage']=placement(cs)
    count=2 if block.startswith('two') else 3
    row['distributed']=(distributed(data,count) and
                        set(row['storage'])==set(range(3-count,3)) and
                        all(min(v)>0 for v in row['storage'].values()))
    if shared:
        row['shared']=shared_host(samples,row['start'])
    else:
        row['hosts']=[host(s,row['start']) for s in samples]
    row['block']=block
    row['block_audit']=durable
    row['replicated']=all(c['full_replication'] and c['configuration']['redundancy_mode']=='double'
        and c['configuration']['storage_engine']=='ssd-2' and c['configuration']['coordinators_count']==3
        and c['data']['state'].get('healthy') and c['data']['state'].get('min_replicas_remaining')==2
        and sum(r['role']=='log' for p in c['processes'].values() for r in p['roles'])==3 for c in cs)
    row['partitions']=[c['data'].get('partitions_count') for c in cs]
    row['moving']=[c['data']['moving_data']['in_flight_bytes'] for c in cs]
    row['qos']=[c['qos']['performance_limited_by']['name'] for c in cs]
    row['conflicts']=cs[-1]['workload']['transactions']['conflicted']['counter']-cs[0]['workload']['transactions']['conflicted']['counter']
    row['qualified']=bool(durable and row['pass'] and row['replicated'] and row['distributed'])
    return row


def partial(root):
    """Report only completed windows in the aborted local first block."""
    monitor=read(root,'shared.monitor')
    assert monitor.rstrip().endswith('CLEAN twoa\nGUARD')
    samples=[json.loads(line) for line in monitor.splitlines() if line.startswith('[')]
    assert samples[-1][1][3]>=5
    data=read(root,'twoa.log')
    assert 'DURABLE ' not in data
    for row in stages(data):
        yield summarize(row,'twoa',data,samples,True,None)



if __name__ == '__main__':
    root=Path(sys.argv[1])
    if sys.argv[2:]==['--intervals']:
        result=intervals(root)
    elif sys.argv[2:]==['--partial']:
        result=partial(root)
    else:
        raise SystemExit('usage: capacity_report.py DIR --intervals|--partial')
    for row in result:
        print(json.dumps(row,sort_keys=True))
