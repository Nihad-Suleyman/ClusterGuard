"""Shared HDFS aggregation semantics; keep EventCount.java in sync."""
import re
HEADER = r'^\d{6}\s+\d{6}\s+\d+\s+(\S+)\s+(\S+):'
BLOCK = r'blk_-?\d+'
def event_key(line):
    m = re.match(HEADER, line)
    return '|'.join(m.groups()) if m else 'UNPARSED'
