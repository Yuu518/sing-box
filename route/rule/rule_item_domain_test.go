package rule

import (
	"testing"

	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestDomainRuleItemsPriority(t *testing.T) {
	t.Parallel()
	domainItem, err := NewDomainItem([]string{"origin.example", "sniff.example"}, nil)
	require.NoError(t, err)
	keywordItem := NewDomainKeywordItem([]string{"origin"})
	regexItem, err := NewDomainRegexItem([]string{`^sniff\.example$`})
	require.NoError(t, err)

	originMetadata := &adapter.InboundContext{
		Destination: M.ParseSocksaddr("Origin.Example.:443"),
		Domain:      "Sniff.Example.",
	}
	require.True(t, domainItem.Match(originMetadata))
	require.True(t, keywordItem.Match(originMetadata))
	require.False(t, regexItem.Match(originMetadata))

	sniffMetadata := &adapter.InboundContext{
		Destination: M.ParseSocksaddr("1.1.1.1:443"),
		Domain:      "Sniff.Example.",
	}
	require.True(t, domainItem.Match(sniffMetadata))
	require.False(t, keywordItem.Match(sniffMetadata))
	require.True(t, regexItem.Match(sniffMetadata))

	ipMetadata := &adapter.InboundContext{
		Destination: M.ParseSocksaddr("1.1.1.1:443"),
	}
	require.False(t, domainItem.Match(ipMetadata))
	require.False(t, keywordItem.Match(ipMetadata))
	require.False(t, regexItem.Match(ipMetadata))
}
