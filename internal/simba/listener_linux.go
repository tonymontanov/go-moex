//go:build linux

package simba

import (
	"errors"
	"net"
	"os"
	"syscall"
)

var errSSMUnsupported = errors.New("ssm unsupported")

// ipAddSourceMembership — IP_ADD_SOURCE_MEMBERSHIP (linux/in.h); not
// exported by the syscall package.
const ipAddSourceMembership = 39

// listenSourceSpecific binds a UDP socket to group:port with SO_REUSEADDR
// and joins the group source-specifically (struct ip_mreq_source) on the
// interface's first IPv4 address (INADDR_ANY when iface is nil) — what
// MOEX's reference PythonSimbaClient does.
func listenSourceSpecific(group *net.UDPAddr, source net.IP, iface *net.Interface) (*net.UDPConn, error) {
	var ifaceIP net.IP = net.IPv4zero.To4()
	if iface != nil {
		var addrs []net.Addr
		var err error
		addrs, err = iface.Addrs()
		if err != nil {
			return nil, err
		}
		for _, a := range addrs {
			if ipn, ok := a.(*net.IPNet); ok && ipn.IP.To4() != nil {
				ifaceIP = ipn.IP.To4()
				break
			}
		}
		if ifaceIP.IsUnspecified() {
			return nil, errors.New("у выбранного интерфейса нет IPv4")
		}
	}

	var mreq [12]byte // imr_multiaddr, imr_interface, imr_sourceaddr — network byte order each.
	copy(mreq[0:4], group.IP.To4())
	copy(mreq[4:8], ifaceIP)
	copy(mreq[8:12], source.To4())

	// net.ListenPacket для multicast подменяет адрес группы на INADDR_ANY.
	// На общем порту соседняя группа тогда может имитировать живую линию.
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC|syscall.SOCK_NONBLOCK, syscall.IPPROTO_UDP)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "multicast")
	defer f.Close()
	if err = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		return nil, err
	}
	const ipMulticastAll = 49 // IP_MULTICAST_ALL, linux/in.h
	if err = syscall.SetsockoptInt(fd, syscall.IPPROTO_IP, ipMulticastAll, 0); err != nil {
		return nil, err
	}
	addr := &syscall.SockaddrInet4{Port: group.Port}
	copy(addr.Addr[:], group.IP.To4())
	if err = syscall.Bind(fd, addr); err != nil {
		return nil, err
	}
	if err = syscall.SetsockoptString(fd, syscall.IPPROTO_IP, ipAddSourceMembership, string(mreq[:])); err != nil {
		return nil, err
	}
	// FilePacketConn дублирует дескриптор, исходный закрывается здесь.
	pc, err := net.FilePacketConn(f)
	if err != nil {
		return nil, err
	}
	return pc.(*net.UDPConn), nil
}
