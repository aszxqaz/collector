package livedata

import (
	"chainlink_collector/provider"
	"strconv"
	"time"
)

func convertTicker(node node) (provider.Ticker, error) {
	datetime, err := time.Parse("2006-01-02T15:04:05.999999999-07:00", node.Timestamp)
	if err != nil {
		return provider.Ticker{}, err
	}

	timestamp := datetime.UTC().Round(time.Second).Unix()

	price, err := strconv.ParseFloat(node.Value, 64)
	if err != nil {
		return provider.Ticker{}, err
	}

	return provider.Ticker{
		UnixTimestamp: timestamp,
		Price:         price,
	}, nil
}
