import unittest

from capacity_report import host


class Report(unittest.TestCase):
    def test_timing(self):
        a = [11, [0]*8, dict(driver=1), {'nvme0n1': [0,0,0]}, {}, [0,0], 'some total=0']
        b = [12, [100,0,0,300,0,0,0,0], dict(driver=26), {'nvme0n1': [0,20,150]}, {}, [0,100], 'some total=1000']
        h = host([a,b], 0)
        self.assertEqual((h['busy'], h['driver'], h['disk'], h['pressure']), (25, .25, 15, .1))

    def test_shared_distribution(self):
        from capacity_report import distributed
        import json
        sample = 'BOUNDARIES 15\nPLACEMENT '+json.dumps({
            kind: {'a:4501,b:4501':128} for kind in ('head','history','outcome')})+'\n'
        self.assertTrue(distributed(sample*2, 2))
        self.assertFalse(distributed(sample*2, 3))
        self.assertFalse(distributed(sample, 2))
        self.assertFalse(distributed(sample.replace('b:','a:')*2, 2))

    def test_partial(self):
        from pathlib import Path
        from capacity_report import partial
        rows=list(partial(Path('raw/capacity/continued/shared')))
        self.assertEqual([r['rate'] for r in rows],[64,128,256,512])
        self.assertTrue(all(not r['qualified'] for r in rows))
        self.assertTrue(rows[-1]['backlog']['Growing'])
        self.assertTrue(rows[-1]['shared']['throttled']>95)
        self.assertTrue(all(r['replicated'] for r in rows))

    def test_role_and_host_memory(self):
        a = [11, [0]*8, dict(k6=1), {}, dict(k6=8), [0,0], 'some total=0', 1000,4096,100]
        b = [12, [100,0,0,300,0,0,0,0], dict(k6=26), {}, dict(k6=4), [0,0], 'some total=1000', 2000,4096,100]
        h = host([a,b],0)
        self.assertEqual(h['k6'],.25)
        self.assertEqual(h['peakRSSBytes'],{'k6':8*4096})
        self.assertEqual(h['peakUsedBytes'],2000)
        self.assertIsNone(h['disk'])

    def test_interrupted_monitor_shows_coverage_without_a_verdict(self):
        from capacity_report import intervals
        from pathlib import Path
        import json
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'earlythree.log').write_text('STAGE 512 1000\n')
            samples=[[n,[n]*8,{'k6':n*10},{},{'k6':10},[n,n],f'some total={n}',1000,4096,100]
                     for n in (10,12,13,51)]
            (root/'earlythree-stats2').write_text(''.join(json.dumps(r)+'\n' for r in samples))
            row,=intervals(root)
            self.assertEqual((row['phase'],row['rate']),('earlythree',512))
            self.assertEqual([h['samples'] for h in row['hosts']],[0,0,2])
            self.assertEqual(row['hosts'][2]['k6'],.1)
            self.assertNotIn('qualified',row)
