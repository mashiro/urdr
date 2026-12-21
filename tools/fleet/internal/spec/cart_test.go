package spec

import "testing"

func TestCart(t *testing.T) {
	c := Cart{DB: Role{1, "c7i.xlarge"}, App: Role{3, "m7i.xlarge"}, K6: Role{2, "c7i.xlarge"}, Otelop: Role{1, "c7i.xlarge"}, Sample: .01, VUs: "1,8,32", Duration: "20s", Mode: "await"}
	if err := c.Validate(); err != nil || len(c.Types()) != 7 || c.Name(1) != "app-0" || c.Name(5) != "k6-1" || c.Name(6) != "otelop-0" || c.Seconds() != 70 {
		t.Fatal(err, c)
	}
	c.Otelop.Count = 0
	if c.Validate() != nil || len(c.Types()) != 6 {
		t.Fatal(c)
	}
	for _, bad := range []func(*Cart){func(c *Cart) { c.DB.Count = 2 }, func(c *Cart) { c.K6.Count = 0 }, func(c *Cart) { c.Mode = "other" }, func(c *Cart) { c.Sample = 2 }, func(c *Cart) { c.Duration = "20" }, func(c *Cart) { c.VUs = "1,1" }, func(c *Cart) { c.DB.Type = "c7g.xlarge" }} {
		b := c
		bad(&b)
		if b.Validate() == nil {
			t.Fatal(b)
		}
	}
}
