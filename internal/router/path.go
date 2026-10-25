package router

import (
	"fmt"
	"math"
	"slices"
)

func (r *Router) shortestPath(destination string) []string {
	source := r.config.SimulatedIP
	distance := map[string]int{source: 0}
	parent := make(map[string]string)
	visited := make(map[string]bool)
	for {
		current := ""
		for ip, cost := range distance {
			if visited[ip] {
				continue
			}
			if current == "" || cost < distance[current] || (cost == distance[current] && ip < current) {
				current = ip
			}
		}
		if current == "" {
			return nil
		}
		if current == destination {
			break
		}
		visited[current] = true
		for _, link := range r.LSDB[current].Links {
			// shortcut: totals beyond int range are skipped; use wider arithmetic for larger metrics.
			if visited[link.LinkID] || link.Weight > math.MaxInt-distance[current] {
				continue
			}
			cost := distance[current] + link.Weight
			if previous, known := distance[link.LinkID]; !known || cost < previous {
				distance[link.LinkID] = cost
				parent[link.LinkID] = current
			}
		}
	}
	path := []string{destination}
	for ip := destination; ip != source; {
		ip = parent[ip]
		path = append(path, ip)
	}
	slices.Reverse(path)
	return path
}

func (r *Router) detect(destination string) string {
	path := r.shortestPath(destination)
	if len(path) == 0 {
		return "Path not found"
	}
	result := "Path found: " + path[0]
	for i := 1; i < len(path); i++ {
		for _, link := range r.LSDB[path[i-1]].Links {
			if link.LinkID == path[i] {
				result += fmt.Sprintf(" -> (%d) %s", link.Weight, path[i])
				break
			}
		}
	}
	return result
}
