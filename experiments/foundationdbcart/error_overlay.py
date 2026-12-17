"""Instrument only disposable copies of the trial handlers."""
import json
import sys
from pathlib import Path

import gateway_arrivals


def instrument(out, *, expose=False):
    gateway_arrivals.instrument(out)
    overlay = out / "overlay.json"
    config = json.loads(overlay.read_text())
    base = "/repo/experiments/foundationdbcart"
    config["Replace"][base+"/_trial/error_probe.go"] = base+"/_probe/errors.go"
    for file, replacements in {
        "service.go": [
            ("func (s *service) LookupDecision(", "func (s *service) realLookup("),
            ("func (s *service) CommitDecision(", "func (s *service) realCommit("),
            ("s.retries.Add(1)", 's.retries.Add(1)\n if k,ok:=ctx.Value(traceID{}).(string);ok{trace(k,"retry",nil,"")}'),
            ("s.conflicts.Add(1)", 's.conflicts.Add(1)\n trace(r.GetCommandId(),"conflict",nil,"")'),
            ("if _, ok := err.(fdb.Error); ok {",
             'if _, ok := err.(fdb.Error); ok {\n if k,ok:=ctx.Value(traceID{}).(string);ok{trace(k,"fdb",err,"")}'),
        ],
        "app.go": [
            ("out, err := s.LoadServiceCommands.AddItem(ctx, r)",
             'out, err := s.LoadServiceCommands.AddItem(ctx, r)\n trace(r.GetCommandId(),"app",err,out.GetToken())'),
        ],
    }.items():
        src = (Path("_trial") / file).read_text()
        if expose and file == "app.go":
            replacements.append(("srv := &server{", "srv := &server{exposeStorageErrors: true, "))
        for old, new in replacements:
            assert src.count(old) == 1
            src = src.replace(old, new)
        (out / file).write_text(src)
        config["Replace"][base+"/_trial/"+file] = "/out/"+file
    overlay.write_text(json.dumps(config))


if __name__ == "__main__":
    instrument(Path(sys.argv[1]))
