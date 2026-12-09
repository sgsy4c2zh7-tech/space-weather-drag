import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from build_observer_data import build, FIELDS

def sample(id,n,e=0.001,epoch='2026-12-08T00:00:00'):
    return dict(zip(FIELDS,[f'SAT {id}',id,epoch,n,e,51.6,20,30,40,.00001,.00001,0]))

class ObserverTest(unittest.TestCase):
    def test_groups_and_latest(self):
        g=build([sample(1,15),sample(1,15.2,epoch='2026-12-09T00:00:00'),sample(2,1.0027),sample(3,2),sample(4,15,.99),sample(5,float('nan')),{}])
        self.assertEqual([x[1] for x in g['leo']],[1])
        self.assertEqual(g['leo'][0][3],15.2)
        self.assertEqual(g['leo'][0][2],'2026-12-09T00:00:00Z')
        self.assertEqual([x[1] for x in g['geo']],[2])
if __name__=='__main__':unittest.main()
