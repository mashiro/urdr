import copy
import subprocess
import unittest
from system_hosts import plan, inventory, verify, movement, scripts


class Hosts(unittest.TestCase):
    def setUp(self):
        self.ips = [f"10.6.0.{i}" for i in range(1, 18)]
        self.hosts = inventory(self.ips)

    def test_matrix(self):
        for arm, count, apps, gateways in [
            ("base", 3, 1, 1), ("apps", 3, 2, 1), ("gateways", 3, 1, 2),
            ("six", 6, 1, 1), ("nine", 9, 1, 1)
        ]:
            p = plan(self.hosts, arm, "test1")
            self.assertEqual(len(p["db"]), count)
            self.assertEqual(len(p["writers"]), apps)
            self.assertEqual(len(p["gateways"]), gateways)
            self.assertEqual(p["cluster"], plan(self.hosts, "base", "test1")["cluster"])
            files = scripts(p)
            for command in files.values():
                subprocess.run(["bash", "-n"], input=command, text=True, check=True)
            self.assertIn("configure new double ssd", files["configure"])
            self.assertIn("TestSystemHosts", files["driver"])
            self.assertIn(p["url"], files["subscriber"])
            self.assertNotIn("single", "".join(files.values()))

    def test_generate_cli(self):
        import json
        from pathlib import Path
        import sys
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            inventory_file=root/"hosts"
            inventory_file.write_text("\n".join(self.ips))
            for arm in ["base","apps","gateways","six","nine"]:
                out=root/arm
                subprocess.run([sys.executable, "-B", "system_hosts.py", str(inventory_file),
                                arm, "smoke1", "--out", str(out)],check=True)
                expected=plan(self.hosts,arm,"smoke1")
                self.assertEqual(json.loads((out/"plan.json").read_text()),expected)
                self.assertEqual((out/"fdb.cluster").read_text().strip(),expected["cluster"])
                for name,command in scripts(expected).items():
                    self.assertEqual((out/(name+".sh")).read_text(),command)

            out = root / "sustain"
            subprocess.run([sys.executable, "-B", "system_hosts.py", str(inventory_file),
                            "gateways", "f1", "--out", str(out), "--sustain-rate", "32",
                            "--loss-target", "gateway2"], check=True)
            self.assertEqual(json.loads((out/"plan.json").read_text()),
                             plan(self.hosts, "gateways", "f1", 32, "gateway2"))

    def test_inventory(self):
        for bad in [self.ips[:-1], self.ips[:-1]+[self.ips[0]], self.ips[:-1]+["127.0.0.1"]]:
            with self.assertRaises(ValueError):
                inventory(bad)
        with self.assertRaises(ValueError):
            plan(self.hosts, "base", "a;echo")

    def test_status(self):
        p = plan(self.hosts, "base", "test1")
        c = dict(configuration=dict(redundancy_mode="double", storage_engine="ssd-2",
                                     log_engine="ssd-2", coordinators_count=3),
                 connection_string=p["cluster"], full_replication=True,
                 fault_tolerance={"max_zone_failures_without_losing_"+x: 1 for x in ("availability","data")},
                 data=dict(state=dict(healthy=True), moving_data=dict(in_queue_bytes=0, in_flight_bytes=0)),
                 processes={})
        for i, addr in enumerate(p["db"], 1):
            identity = f"{i:016x}"
            c["processes"][i] = dict(address=addr, locality=dict(machineid=identity, zoneid=identity),
                roles=[dict(role="coordinator"),dict(role="storage",stored_bytes=10),dict(role="log")])
        verify(p,c)
        for path, value in [
            (["configuration","redundancy_mode"],"single"), (["full_replication"],False),
            (["processes",2,"locality","zoneid"],"0000000000000001"),
            (["processes",1,"roles",1,"stored_bytes"],0),
            (["data","moving_data","in_queue_bytes"],1),
            (["fault_tolerance","max_zone_failures_without_losing_data"],0),
            (["connection_string"],"other"), (["processes",1,"roles"],[]),
        ]:
            changed=copy.deepcopy(c)
            target=changed
            for k in path[:-1]:
                target=target[k]
            target[path[-1]]=value
            with self.assertRaises(ValueError):
                verify(p,changed)

    def test_movement(self):
        old=plan(self.hosts,"base","test1")
        new=plan(self.hosts,"six","test1")
        a,b,c,d,e,f=new["db"]
        before={f"cart{i:06d}":["a"*64,[a,b]] for i in range(48)}
        after=copy.deepcopy(before)
        for i,node in enumerate([d,e,f]):
            after[f"cart{i:06d}"][1]=[b,node]
        self.assertEqual(movement(old,new,before,after),3)
        for bad in (before,{},dict(after,cart000000=["a"*64,[a,a]]),
                    dict(after,cart000000=["changed",[a,d]])):
            with self.assertRaises(ValueError):
                movement(old,new,before,bad)

    def test_sustained_driver_is_explicit(self):
        for arm in ("base", "apps", "gateways", "six", "nine"):
            smoke = scripts(plan(self.hosts, arm, "t1"))
            run = scripts(plan(self.hosts, arm, "t1", 64, "db3"))
            driver = run.pop("driver")
            self.assertNotIn("SYSTEM_RATE", smoke.pop("driver"))
            self.assertEqual(run, smoke)
            for field in ("ROLE=sustain", "SYSTEM_RATE=64", "SYSTEM_TARGET=db3",
                          "SYSTEM_TRIAL=t1", "SYSTEM_ARM="+arm, "-test.timeout=45m"):
                self.assertIn(field, driver)
            subprocess.run(["bash", "-n"], input=driver, text=True, check=True)
        for rate, target in ((0, None), (8193, None), (None, "db2"),
                             (32, "db4"), (32, "gateway2"), (True, None)):
            with self.assertRaises(ValueError):
                plan(self.hosts, "base", "t1", rate, target)
