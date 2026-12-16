//go:build linux && amd64 && cgate && cgo && !plazadiag

package plaza

type streamProbe struct{}

func (*streamProbe) receive(uint32)   {}
func (*streamProbe) delivered(string) {}
func (*streamProbe) finish(Stream)    {}
func (*streamProbe) table(string)     {}
