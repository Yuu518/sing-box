package clashapi

import (
	"encoding/json"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/trafficcontrol"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestConnectionObjectMarshalJSONMetadata(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name                  string
		metadata              adapter.InboundContext
		expectedHost          string
		expectedDestinationIP string
	}{
		{
			name: "real ip with sniffed domain",
			metadata: adapter.InboundContext{
				Destination: M.ParseSocksaddr("1.1.1.1:443"),
				Domain:      "sniff.example.com",
			},
			expectedHost:          "sniff.example.com",
			expectedDestinationIP: "1.1.1.1",
		},
		{
			name: "real ip without domain",
			metadata: adapter.InboundContext{
				Destination: M.ParseSocksaddr("1.1.1.1:443"),
			},
			expectedHost:          "",
			expectedDestinationIP: "1.1.1.1",
		},
		{
			name: "unselected candidates",
			metadata: adapter.InboundContext{
				Destination:          M.ParseSocksaddr("dual.example:443"),
				DestinationAddresses: []netip.Addr{netip.MustParseAddr("2001:db8::2"), netip.MustParseAddr("192.0.2.2")},
			},
			expectedHost: "dual.example",
		},
		{
			name: "address override takes precedence over resolved addresses",
			metadata: adapter.InboundContext{
				Destination:          M.ParseSocksaddr("192.0.2.1:443"),
				DestinationAddresses: []netip.Addr{netip.MustParseAddr("2001:db8::2")},
			},
			expectedDestinationIP: "192.0.2.1",
		},
		{
			name: "fqdn over sniffed domain with resolved destination address",
			metadata: adapter.InboundContext{
				Destination:          M.ParseSocksaddr("origin.example.com:443"),
				DestinationAddresses: []netip.Addr{netip.MustParseAddr("93.184.216.34")},
				Domain:               "sniff.example.com",
			},
			expectedHost:          "origin.example.com",
			expectedDestinationIP: "93.184.216.34",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			obj := connectionObject(trafficcontrol.TrackerMetadata{
				Metadata: testCase.metadata,
				Upload:   new(atomic.Int64),
				Download: new(atomic.Int64),
			})
			raw, err := json.Marshal(obj)
			require.NoError(t, err)
			var parsed struct {
				Metadata struct {
					Host          string `json:"host"`
					DestinationIP string `json:"destinationIP"`
				} `json:"metadata"`
			}
			require.NoError(t, json.Unmarshal(raw, &parsed))
			require.Equal(t, testCase.expectedHost, parsed.Metadata.Host)
			require.Equal(t, testCase.expectedDestinationIP, parsed.Metadata.DestinationIP)
		})
	}
}
