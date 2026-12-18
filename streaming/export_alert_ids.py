"""Write the id_transaction of every row in HBase alertes (sorted) to the given file."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from profile_io import connect

ids = sorted(dict(c)[b"tx:id_transaction"].decode() for _, c in connect().table("alertes").scan(columns=[b"tx:id_transaction"]))
open(sys.argv[1], "w").write("\n".join(ids) + "\n")
print(len(ids), "alert ids ->", sys.argv[1])
