// Package share provides Skynet's cross-actor data sharing and pub/sub
// subsystems: sharetable, datasheet, and multicast.
package share

import (
	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// New returns the share contrib (sharetable, datasheet, multicast).
func New() *contrib.Contrib {
	return contrib.New("share",
		contrib.WithInit(initMulticastNode),
		contrib.WithFS(subFS),
		contrib.WithPreloads(map[string]moelua.GoFunc{
			"spacenet.multicast.core":  preloadMulticastCore,
			"spacenet.sharetable.core": preloadShareTableCore,
			"spacenet.datasheet.core":  preloadDatasheetCore,
		}),
	)
}

func toInt(v moelua.Value) int64 {
	if v.IsInt() {
		return v.Int()
	}
	if v.IsFloat() {
		return int64(v.Float())
	}
	return 0
}
