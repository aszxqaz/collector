package main

import (
	"chainlink_collector/processor"
	"chainlink_collector/provider/rtds"
	"chainlink_collector/saver/postgres"
	"os"
	"time"
)

func main() {
	provider := rtds.New(rtds.Config{})

	processor := processor.New(processor.Config{
		BatchPeriodSec: 60 * 60,
	})

	// saver := csv.New(csv.Config{
	// 	Dir:    "output/csv",
	// 	Prefix: "rtds",
	// })

	saver := postgres.New(postgres.Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
	})

	for tickers := range provider.Stream() {
		batch, ok := processor.Append(tickers...)
		if ok {
			id := time.Now().UTC().Unix()
			saver.Save(id, batch)
		}
	}
}
