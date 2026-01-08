package main

import (
	"fmt"
	"github.com/mamatfranck/secureload/internal/ring"
)

func main() {
	r := ring.New(10)
	r.Add(ring.Node{ID: "node1", Addr: "10.0.0.1"})
	r.Add(ring.Node{ID: "node2", Addr: "10.0.0.2"})
	n, ok := r.Get("my-key")
	if !ok {
		fmt.Println("no node found")
		return
	}
	fmt.Printf("key assigned to node: %s (%s)\n", n.ID, n.Addr)
}
