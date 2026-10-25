package router

import "testing"

func TestNewRouterInitialLSDB(t *testing.T) {
	cfg := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50001, SimulatedIP: "192.168.1.1"}
	r := newRouter(cfg)
	if r.config != cfg {
		t.Fatalf("router config = %+v, want %+v", r.config, cfg)
	}
	if len(r.LSDB) != 1 {
		t.Fatalf("initial LSDB has %d entries, want 1", len(r.LSDB))
	}
	self, ok := r.LSDB[cfg.SimulatedIP]
	if !ok || self.LinkStateID != cfg.SimulatedIP || self.SeqNumber != 0 {
		t.Fatalf("missing or invalid own LSA: %+v", self)
	}
	want := LinkDescription{LinkID: cfg.SimulatedIP, PortNum: -1, Weight: 0}
	if len(self.Links) != 1 || self.Links[0] != want {
		t.Fatalf("initial links = %+v, want [%+v]", self.Links, want)
	}
}
