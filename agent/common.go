package agent

// DataRequestOptions controls how much agent data is collected for a snapshot.
type DataRequestOptions struct {
	CacheTimeMs    uint16
	IncludeDetails bool
}
