package processor

import (
	"chainlink_collector/provider"
	"slices"
)

type Processor interface {
	Append(tickers ...provider.Ticker) ([]provider.Ticker, bool)
}

type Config struct {
	BatchPeriodSec int64
}

type processor struct {
	cfg           Config
	lastTimestamp int64
	store         []provider.Ticker
	reserve       []provider.Ticker
}

func New(cfg Config) Processor {
	return &processor{
		cfg: cfg,
	}
}

func (p *processor) Append(tickers ...provider.Ticker) ([]provider.Ticker, bool) {
	slices.SortFunc(tickers, func(a provider.Ticker, b provider.Ticker) int { return int(a.UnixTimestamp) - int(b.UnixTimestamp) })

	for _, ticker := range tickers {
		if ticker.UnixTimestamp > p.lastTimestamp {
			if p.getStorePeriod() < p.cfg.BatchPeriodSec {
				p.store = append(p.store, ticker)
			} else {
				p.reserve = append(p.reserve, ticker)
			}
			p.lastTimestamp = ticker.UnixTimestamp
		}
	}

	if p.getStorePeriod() >= p.cfg.BatchPeriodSec {
		return p.finalize(), true
	}

	return nil, false
}

func (p *processor) getStorePeriod() int64 {
	count := len(p.store)
	if count < 2 {
		return 0
	}
	return p.store[count-1].UnixTimestamp - p.store[0].UnixTimestamp
}

func (p *processor) finalize() []provider.Ticker {
	batch := slices.Clone(p.store)
	p.store = slices.Clone(p.reserve)
	p.reserve = p.reserve[:0]
	return batch
}
