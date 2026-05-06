package main

import (
	"chainlink_collector/saver/postgres"
	"fmt"
	"os"
)

func main() {
	loader := postgres.New(postgres.Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
	})

	tickers, err := loader.Load(1778056617)
	if err != nil {
		panic(err)
	}

	fmt.Printf("%+v", tickers)
}
