package livedata

import (
	"chainlink_collector/provider"
	"time"
)

const url = "https://data.chain.link/api/live-data-engine-stream-data?feedId=0x00039d9e45394f473ab1f050a1b963e6b05351e52d71e507509ada0c95ed75b8&abiIndex=0&queryWindow=1m&attributeName=benchmark"

type Config struct {
	FetchInterval time.Duration
}

type liveProvider struct {
	config      Config
	lastFetched time.Time
	stream      chan []provider.Ticker
}

func New(c Config) provider.Provider {
	b := &liveProvider{
		config: c,
		stream: make(chan []provider.Ticker, 1024),
	}

	go b.loop()

	return b
}

func (p *liveProvider) loop() {
	for {
		since := time.Since(p.lastFetched)
		if since < p.config.FetchInterval {
			time.Sleep(since)
		}

		tickers, err := fetchTickers()
		p.lastFetched = time.Now()

		if err != nil {
			continue
		}

		p.stream <- tickers
	}
}

func (p *liveProvider) Stream() <-chan []provider.Ticker {
	return p.stream
}
