package route

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	R "github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func TestRouteConnectionSeparateStreamSniffers(t *testing.T) {
	const request = "GET / HTTP/1.1\r\nHost: example.org\r\n\r\n"
	for _, testCase := range []struct {
		name  string
		split int
	}{
		{"complete", len(request)},
		{"fragmented", len("GET / HTTP/1.1\r\nHost: ex")},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, metadata := newPreMatchQUICRouter(t, time.Minute)
			outbound := &sniffTestOutbound{}
			router.outbound = &preMatchQUICOutbounds{outbound: outbound}
			for _, protocol := range []string{C.ProtocolTLS, C.ProtocolHTTP} {
				action, err := R.NewRuleAction(context.Background(), logger.NOP(), option.RuleAction{
					Action:       C.RuleActionTypeSniff,
					SniffOptions: option.RouteActionSniff{Sniffer: []string{protocol}},
				})
				require.NoError(t, err)
				router.rules = append(router.rules, &preMatchQUICRule{action: action})
			}
			input, client := net.Pipe()
			defer input.Close()
			defer client.Close()
			go func() {
				io.WriteString(client, request[:testCase.split])
				if testCase.split < len(request) {
					io.WriteString(client, request[testCase.split:])
				}
			}()
			router.RouteConnectionEx(router.ctx, input, metadata, nil)
			require.NotNil(t, outbound.conn)
			defer outbound.conn.Close()
			require.NoError(t, outbound.metadata.SniffError)
			require.Equal(t, C.ProtocolHTTP, outbound.metadata.Protocol)
			require.Equal(t, "example.org", outbound.metadata.DomainHost())
			require.NoError(t, outbound.conn.SetReadDeadline(time.Now().Add(time.Second)))
			data := make([]byte, len(request))
			_, err := io.ReadFull(outbound.conn, data)
			require.NoError(t, err)
			require.Equal(t, request, string(data))
		})
	}
}

type sniffTestOutbound struct {
	destinationTestOutbound
	metadata adapter.InboundContext
}

func (o *sniffTestOutbound) NewConnection(_ context.Context, conn net.Conn, metadata adapter.InboundContext, _ N.CloseHandlerFunc) {
	o.conn = conn
	o.metadata = metadata
}
