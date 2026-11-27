package interrupt

import (
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type countingCloser struct {
	closed atomic.Int32
}

func (c *countingCloser) Close() error {
	c.closed.Add(1)
	return nil
}

func TestCombineAttachersRollsBackWhenOneIsClosed(t *testing.T) {
	open, closed := NewGroup(), NewGroup()
	require.NoError(t, closed.Close())
	closer := new(countingCloser)
	require.Nil(t, CombineAttachers([]Attacher{open.Attacher(true), closed.Attacher(true)})(closer))
	open.Interrupt(true)
	require.Zero(t, closer.closed.Load())
}

type closeCountingConn struct {
	net.Conn
	closed atomic.Int32
}

func (c *closeCountingConn) Close() error {
	c.closed.Add(1)
	return c.Conn.Close()
}

func TestAttachedConnClosesOnceAndDetaches(t *testing.T) {
	first, second := NewGroup(), NewGroup()
	pipe, peer := net.Pipe()
	defer peer.Close()
	conn := &closeCountingConn{Conn: pipe}
	tracked := AttachConn(conn, CombineAttachers([]func(io.Closer) func(){first.Attacher(false), second.Attacher(true)}))
	require.NotNil(t, tracked)

	second.Interrupt(false)
	require.Zero(t, conn.closed.Load(), "external connections survive a non-external interrupt")
	second.Interrupt(true)
	require.EqualValues(t, 1, conn.closed.Load())
	first.Interrupt(true)
	require.NoError(t, tracked.Close())
	require.EqualValues(t, 1, conn.closed.Load())
	require.Zero(t, first.connections.Len())
	require.Zero(t, second.connections.Len())
}

func TestGroupNewConnRefusedAfterClose(t *testing.T) {
	group := NewGroup()
	require.NoError(t, group.Close())
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	require.Nil(t, group.NewConn(conn, true, false))
}
