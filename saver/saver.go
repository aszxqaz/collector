package saver

import "chainlink_collector/provider"

type Saver interface {
	Save(ID int64, batch []provider.Ticker) error
	Load(ID int64) ([]provider.Ticker, error)
}
