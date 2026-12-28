package api

import (
	"net/http"
	"time"
)

// regionStatus is one region in the /readyz body (E10-D026).
type regionStatus struct {
	Available bool  `json:"available"`
	Synced    bool  `json:"synced"`
	Revision  int64 `json:"revision"`
}

// readyBody is the /readyz body. UnavailableRegions is empty, never null, when every region is available.
type readyBody struct {
	Regions            map[string]regionStatus `json:"regions"`
	UnavailableRegions []string                `json:"unavailable_regions"`
}

// readyStatus decides /readyz. There is one store, so every region has its state (E25-D002): 200 while it is available,
// 503 until its first sync or once it has not been heard from within the threshold (E10-D014). draining is the shutdown
// path: readiness is 503 while the process is still answering (E10-D027), ahead of closing the listener.
func readyStatus(regions []string, snap storeSnap, now time.Time, threshold time.Duration, draining bool) (readyBody, int) {
	st := regionStatus{Available: snap.available(now, threshold), Synced: snap.synced}
	if snap.synced {
		st.Revision = snap.rev
	}
	body := readyBody{Regions: make(map[string]regionStatus, len(regions)), UnavailableRegions: []string{}}
	for _, name := range regions {
		body.Regions[name] = st
	}
	if !st.Available {
		body.UnavailableRegions = append(body.UnavailableRegions, regions...)
	}
	if draining || !st.Available {
		return body, http.StatusServiceUnavailable
	}
	return body, http.StatusOK
}
