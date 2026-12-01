// Package share provides Skynet's cross-actor data sharing and pub/sub
// subsystems: sharetable, datasheet, and multicast.
package share

import (
	"math"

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

func checkInt(v moelua.Value) (int64, bool) {
	if v.IsInt() {
		return v.Int(), true
	}
	if v.IsFloat() {
		f := v.Float()
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			return int64(f), true
		}
	}
	return 0, false
}
