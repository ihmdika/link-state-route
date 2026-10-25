package router

import (
	"fmt"
	"math"
	"reflect"
	"testing"
)

func routerWithTestGraph(edges [][3]int) *Router {
	r := newRouter(RouterConfig{SimulatedIP: "192.168.1.1"})
	for i := 2; i <= 6; i++ {
		ip := fmt.Sprintf("192.168.1.%d", i)
		r.LSDB[ip] = newRouter(RouterConfig{SimulatedIP: ip}).LSDB[ip]
	}
	for _, edge := range edges {
		for _, pair := range [][2]int{{edge[0], edge[1]}, {edge[1], edge[0]}} {
			from, to := fmt.Sprintf("192.168.1.%d", pair[0]), fmt.Sprintf("192.168.1.%d", pair[1])
			lsa := r.LSDB[from]
			lsa.Links = append(lsa.Links, LinkDescription{LinkID: to, PortNum: len(lsa.Links) - 1, Weight: edge[2]})
			r.LSDB[from] = lsa
		}
	}
	return r
}

func TestShortestPath(t *testing.T) {
	for _, test := range []struct {
		name        string
		edges       [][3]int
		destination int
		want        []int
	}{
		{"weighted, not fewest hops", [][3]int{{1, 4, 20}, {1, 2, 2}, {2, 3, 2}, {3, 4, 2}}, 4, []int{1, 2, 3, 4}},
		{"zero cost cycle", [][3]int{{1, 2, 0}, {2, 3, 0}, {1, 3, 5}}, 3, []int{1, 2, 3}},
		{"equal costs", [][3]int{{1, 3, 1}, {3, 4, 1}, {1, 2, 1}, {2, 4, 1}}, 4, []int{1, 2, 4}},
		{"self", nil, 1, []int{1}},
		{"disconnected", [][3]int{{1, 2, 1}}, 6, nil},
		{"unknown", [][3]int{{1, 2, 1}}, 9, nil},
		{"overflow cannot beat a valid route", [][3]int{{1, 2, 1}, {2, 3, math.MaxInt}, {1, 3, 5}, {3, 4, 2}}, 4, []int{1, 3, 4}},
		{"maximum representable cost", [][3]int{{1, 2, math.MaxInt}}, 2, []int{1, 2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := routerWithTestGraph(test.edges)
			var want []string
			for _, ip := range test.want {
				want = append(want, fmt.Sprintf("192.168.1.%d", ip))
			}
			if got := r.shortestPath(fmt.Sprintf("192.168.1.%d", test.destination)); !reflect.DeepEqual(got, want) {
				t.Fatalf("path = %v, want %v", got, want)
			}
		})
	}
}

func TestShortestPathUsesOnlyAdvertisedOutgoingEdges(t *testing.T) {
	r := routerWithTestGraph([][3]int{{1, 2, 1}, {2, 3, 1}})
	delete(r.LSDB, "192.168.1.2")
	if got := r.shortestPath("192.168.1.3"); got != nil {
		t.Fatalf("invented an edge through a missing advertisement: %v", got)
	}
	if got := r.shortestPath("192.168.1.2"); !reflect.DeepEqual(got, []string{"192.168.1.1", "192.168.1.2"}) {
		t.Fatalf("discarded a directly advertised destination: %v", got)
	}
}

func TestDetectOutput(t *testing.T) {
	r := routerWithTestGraph([][3]int{{1, 2, 2}, {2, 3, 2}, {3, 4, 2}, {4, 5, 2}})
	for destination, want := range map[string]string{
		"192.168.1.5": "Path found: 192.168.1.1 -> (2) 192.168.1.2 -> (2) 192.168.1.3 -> (2) 192.168.1.4 -> (2) 192.168.1.5",
		"192.168.1.6": "Path not found",
		"192.168.1.9": "Path not found",
		"192.168.1.1": "Path found: 192.168.1.1",
	} {
		if got := r.detect(destination); got != want {
			t.Errorf("detect %s = %q, want %q", destination, got, want)
		}
	}
}
