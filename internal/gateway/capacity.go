package gateway

type ProviderLimit struct {
	Requests, Tokens                 int64
	ReservedRequests, ReservedTokens int64
}

type ProviderUsage struct {
	Requests, Tokens             int64
	NormalRequests, NormalTokens int64
}

func (l ProviderLimit) Allows(used ProviderUsage, upper int64, critical bool) bool {
	if upper <= 0 || used.Requests >= l.Requests || used.Tokens > l.Tokens-upper {
		return false
	}
	return critical || used.NormalRequests < l.Requests-l.ReservedRequests && used.NormalTokens <= l.Tokens-l.ReservedTokens-upper
}
