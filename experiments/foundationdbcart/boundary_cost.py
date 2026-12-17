"""Instrument only the offline grant comparison build."""
import json
from pathlib import Path
import sys

tmp = Path(sys.argv[1])
dense = Path("_dense").resolve()
files = {}


def replace(name, old, new):
    path = dense / name
    src = path.read_text()
    if src.count(old) != 1:
        raise ValueError(old)
    out = tmp / ("cost_" + name)
    out.write_text(src.replace(old, new))
    files[str(path)] = str(out)


for name in ("gateway.go", "batch.go"):
    write = 'tx.Set(g.key("history", id, current+off), data)'
    replace(name, write, write + '\nsetMarker(tx, g.key("mark", id, current+off), false)')
write = 'tx.Set(key, row.Value)'
replace("activation_test.go", write, write + """
        if families[family] == "history" {
            setMarker(tx, append(m.dst.key("mark"), suffix...), true)
        }""")
replace("delivery.go", "records, err = g.movePage(tx, records)",
        "records, err = g.markerPage(tx, records)")
(tmp / "cost.json").write_text(json.dumps({"Replace": files}))
