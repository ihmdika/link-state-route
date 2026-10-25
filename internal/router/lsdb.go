package router

type LinkDescription struct {
	LinkID  string
	PortNum int
	Weight  int
}

type LSA struct {
	LinkStateID string
	SeqNumber   int // Starts at 0; increases when the originating router's links change.
	Links       []LinkDescription
}
