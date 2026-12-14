import sys, unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from common import event_key, BLOCK
import re
class Tests(unittest.TestCase):
    def test_hdfs(self): self.assertEqual(event_key('081109 203615 148 INFO dfs.DataNode$PacketResponder: Received block blk_-123'),'INFO|dfs.DataNode$PacketResponder')
    def test_invalid(self): self.assertEqual(event_key('unparseable line'),'UNPARSED')
    def test_warning(self): self.assertEqual(event_key('081109 203615 148 WARN dfs.FSNamesystem: error'),'WARN|dfs.FSNamesystem')
    def test_blocks(self): self.assertEqual(re.findall(BLOCK,'blk_-123 and blk_456'),['blk_-123','blk_456'])
if __name__=='__main__': unittest.main()
