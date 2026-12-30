package forts

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync"

	"github.com/tonymontanov/go-moex/internal/simba"
)

// SIMBAReplay fetches two independent, owned responses for an inclusive
// range. Implementations must honor cancellation and finish both requests
// before returning. Use Range to check the transport result.
type SIMBAReplay func(ctx context.Context, first, last uint32) ([2][][]byte, error)

// MaxSIMBAGap limits one loss, excluding its two UDP neighbors.
const MaxSIMBAGap = 64

// ErrSIMBAConflict means the copies, session or UDP evidence disagree.
var ErrSIMBAConflict = errors.New("forts: conflicting SIMBA evidence")

// ErrSIMBAPartial means at least one requested packet is missing.
var ErrSIMBAPartial = errors.New("forts: incomplete SIMBA replay")

// ErrSIMBARange indicates a missing anchor or an oversized single range.
var ErrSIMBARange = errors.New("forts: invalid SIMBA replay range (maximum 64 missing packets plus two boundaries)")

// SpectraTestReplay uses the two fixed test endpoints and the shared budget.
func SpectraTestReplay(stand, budget string) SIMBAReplay {
	return func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
		return ReplayTestRange(ctx, stand, budget, first, last)
	}
}

// NewSIMBAReplay connects to distinct v10 endpoints under one shared
// reservation per range. The dialer may bind both sockets to an interface.
func NewSIMBAReplay(a, b netip.AddrPort, dial *net.Dialer, budget string) SIMBAReplay {
	return func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
		var empty [2][][]byte
		if !a.IsValid() || !b.IsValid() || a.Port() == 0 || b.Port() == 0 || a.Addr().Unmap() == b.Addr().Unmap() && a.Port() == b.Port() {
			return empty, errors.New("forts: need two distinct Replay endpoints")
		}
		if err := checkReplayRange(ctx, first, last); err != nil {
			return empty, err
		}
		release, err := ReserveReplayPair(budget)
		if err != nil {
			return empty, err
		}
		defer release()
		endpoints := [2]netip.AddrPort{a, b}
		var wg sync.WaitGroup
		var pair [2][][]byte
		var errs [2]error

		for i, addr := range endpoints {
			wg.Add(1)
			go func() {
				defer wg.Done()
				client := simba.ReplayClient{Addr: addr.String(), Dialer: dial, Version: simba.SchemaVersion10}
				count := int(last-first) + 1
				res, e := client.Replay(ctx, first, last, func(b []byte) {
					if len(pair[i]) < count {
						pair[i] = append(pair[i], bytes.Clone(b))
					}
				})
				if e != nil {
					errs[i] = e
					return
				}
				if res.FirstSeq != first || res.LastSeq != last || res.Packets != count || len(pair[i]) != count {
					errs[i] = ErrSIMBAPartial
				}
			}()
		}
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		if err := errors.Join(errs[0], errs[1]); err != nil {
			return empty, err
		}

		return pair, nil
	}
}

func checkReplayRange(ctx context.Context, first, last uint32) error {
	if first == 0 || last < first || last == simba.NullUint32 || last-first > MaxSIMBAGap+1 {
		return ErrSIMBARange
	}
	return ctx.Err()
}

// Range checks both responses for exact length, order and equality.
// Call VerifySIMBAReplay before using these packets to repair a book.
func (r SIMBAReplay) Range(ctx context.Context, first, last uint32) ([2][][]byte, error) {
	var empty [2][][]byte
	if err := checkReplayRange(ctx, first, last); err != nil {
		return empty, err
	}
	if r == nil {
		return empty, errors.New("forts: no SIMBA replay source")
	}
	pair, err := r(ctx, first, last)
	if err != nil {
		return empty, err
	}
	if err = ctx.Err(); err != nil {
		return empty, err
	}
	if len(pair[0]) != int(last-first)+1 {
		return empty, ErrSIMBAPartial
	}
	if err = validateReplayPair(pair, first); err != nil {
		return empty, err
	}
	return pair, nil
}

func validateReplayPair(pair [2][][]byte, first uint32) error {
	if len(pair[0]) == 0 || len(pair[0]) != len(pair[1]) {
		return ErrSIMBAPartial
	}
	for i, v := range pair[0] {
		if len(v) < 28 || binary.LittleEndian.Uint32(v) != first+uint32(i) {
			return ErrSIMBAConflict
		}
		if !bytes.Equal(v, pair[1][i]) {
			return ErrSIMBAConflict
		}
	}
	return nil
}

// VerifySIMBAReplay checks both inclusive responses against the original
// UDP boundaries, any interior UDP copies, and the active session.
func VerifySIMBAReplay(session uint32, before, after []byte, udp map[uint32][]byte, pair [2][][]byte) error {
	first, last := simba.PacketHeaderSeq(before), simba.PacketHeaderSeq(after)
	if first == 0 || last <= first || last-first < 2 || last-first > MaxSIMBAGap+1 || last == simba.NullUint32 {
		return ErrSIMBARange
	}
	for i, packets := range pair {
		if len(packets) != int(last-first)+1 {
			return ErrSIMBAPartial
		}
		if !bytes.Equal(packets[0], before) || !bytes.Equal(packets[len(packets)-1], after) {
			return ErrSIMBAConflict
		}
		pair[i] = packets[1 : len(packets)-1]
	}
	return VerifySIMBAInterior(session, before, after, udp, pair)
}

// VerifySIMBAInterior checks archived pairs stored without the two UDP
// packets. It does not establish that the servers returned the boundaries.
func VerifySIMBAInterior(session uint32, before, after []byte, udp map[uint32][]byte, pair [2][][]byte) error {
	first, last := simba.PacketHeaderSeq(before), simba.PacketHeaderSeq(after)
	if first == 0 || last <= first || last-first < 2 || last-first > MaxSIMBAGap+1 || last == simba.NullUint32 {
		return ErrSIMBARange
	}
	if len(pair[0]) != int(last-first)-1 {
		return ErrSIMBAPartial
	}
	if err := validateReplayPair(pair, first+1); err != nil {
		return err
	}
	var previous uint64
	for n := first; n <= last; n++ {
		var raw []byte
		switch n {
		case first:
			raw = before
		case last:
			raw = after
		default:
			raw = pair[0][n-first-1]
		}
		sid, sent, err := simba.OrderLogIdentity(raw, n)
		if err != nil {
			return errors.Join(ErrSIMBAConflict, err)
		}
		if sid != session || sent < previous {
			return ErrSIMBAConflict
		}
		if original, ok := udp[n]; ok && !bytes.Equal(original, raw) {
			return ErrSIMBAConflict
		}
		previous = sent
	}
	return nil
}

// Reject foreign, malformed or inverted anchors before consuming a pair.
func checkReplayBounds(session uint32, before, after []byte) error {
	first, last := simba.PacketHeaderSeq(before), simba.PacketHeaderSeq(after)
	sid, t, err := simba.OrderLogIdentity(before, first)
	if err != nil {
		return errors.Join(ErrSIMBARange, err)
	}
	if session != sid {
		return ErrSIMBAConflict
	}
	sid, end, err := simba.OrderLogIdentity(after, last)
	if err != nil {
		return errors.Join(ErrSIMBARange, err)
	}
	if session != sid || t > end {
		return ErrSIMBAConflict
	}
	return nil
}

// Repair fetches a bounded window, including both UDP boundaries in every
// request. Longer windows split only at observed UDP packets. The result
// contains the interior in order, including verified UDP copies. No partial
// result is returned if any of the ranges fails.
func (r SIMBAReplay) Repair(ctx context.Context, session uint32, before, after []byte, udp map[uint32][]byte) ([2][][]byte, error) {
	var empty, out [2][][]byte
	first, last := simba.PacketHeaderSeq(before), simba.PacketHeaderSeq(after)
	if first == 0 || last <= first || last-first < 2 || last == simba.NullUint32 {
		return empty, ErrSIMBARange
	}
	if err := checkReplayBounds(session, before, after); err != nil {
		return empty, err
	}
	for left := first; left < last; {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		right := last
		boundary := after
		if last-left > MaxSIMBAGap+1 {
			right = left + MaxSIMBAGap + 1
			for right > left && udp[right] == nil {
				right--
			}
			if right == left {
				return empty, ErrSIMBARange
			}
			boundary = udp[right]
			// Validate the split against the remaining window before reserving a pair.
			sid, t, err := simba.OrderLogIdentity(boundary, right)
			if err != nil {
				if right == left+1 {
					// A malformed adjacent UDP copy remains a conflict.
					return empty, ErrSIMBAConflict
				}
				return empty, errors.Join(ErrSIMBARange, err)
			}
			if sid != session || t < binary.LittleEndian.Uint64(before[8:]) || t > binary.LittleEndian.Uint64(after[8:]) {
				return empty, ErrSIMBAConflict
			}
		}
		if right == left+1 {
			// Adjacent observed packets need no Replay.
			if right != last {
				for i := range out {
					out[i] = append(out[i], bytes.Clone(boundary))
				}
			}
		} else {
			pair, err := r.Range(ctx, left, right)
			if err != nil {
				return empty, err
			}
			if err = VerifySIMBAReplay(session, before, boundary, udp, pair); err != nil {
				return empty, err
			}
			for i, packets := range pair {
				if right == last {
					packets = packets[:len(packets)-1]
				}
				out[i] = append(out[i], packets[1:]...)
			}
		}
		left, before = right, boundary
	}
	return out, nil
}
