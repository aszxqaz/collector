package livedata

import (
	"chainlink_collector/httpx"
	"chainlink_collector/provider"
)

func fetchTickers() ([]provider.Ticker, error) {
	var rsp response
	err := httpx.FetchJSON(url, &rsp)
	if err != nil {
		return nil, err
	}

	nodes := rsp.Data.Values.Nodes

	tickers := make([]provider.Ticker, len(nodes))

	for i := range len(tickers) {
		tickers[i], err = convertTicker(nodes[i])
		if err != nil {
			return nil, err
		}
	}

	return tickers, nil
}
