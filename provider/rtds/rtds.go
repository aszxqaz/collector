package rtds

import (
	"chainlink_collector/provider"
	"chainlink_collector/wsclient"
	"encoding/json"
	"time"
)

var subscribeMsg = map[string]any{
	"action": "subscribe",
	"subscriptions": []map[string]any{
		{
			"topic":   "crypto_prices_chainlink",
			"type":    "*",
			"filters": `{"symbol":"btc/usd"}`,
		},
	},
}

type Config struct {
}

type rtdsProvider struct {
	config Config
	stream chan []provider.Ticker
}

func New(c Config) provider.Provider {
	b := &rtdsProvider{
		config: c,
		stream: make(chan []provider.Ticker, 1024),
	}

	go b.loop()

	return b
}

func (p *rtdsProvider) loop() {
	client, err := wsclient.New(wsclient.Config{
		URL:               "wss://ws-live-data.polymarket.com",
		ReconnectDelay:    500 * time.Millisecond,
		PingInterval:      5 * time.Second,
		PingTimeout:       2 * time.Second,
		MaxSilence:        10 * time.Second,
		MessageBuffer:     1024,
		WriteBuffer:       1024,
		WriteTimeout:      1 * time.Second,
		OverwriteWrites:   false,
		OverwriteMessages: false,
		StatusBuffer:      32,
	})
	if err != nil {
		panic(err)
	}

	msg, _ := json.Marshal(subscribeMsg)

	client.Subscribe("prices", msg)
	client.Start()

	for msg := range client.Messages() {
		var ev event
		if err := json.Unmarshal(msg, &ev); err != nil {
			continue
		}

		switch ev.Type {
		case "subscribe":
			var ev subscribeEvent
			if err := json.Unmarshal(msg, &ev); err != nil {
				continue
			}
			p.processSubscribeEvent(ev)

		case "update":
			var ev updateEvent
			if err := json.Unmarshal(msg, &ev); err != nil {
				continue
			}
			p.processUpdateEvent(ev)
		}
	}
}

func (p *rtdsProvider) processSubscribeEvent(ev subscribeEvent) {
	nodes := ev.Payload.Data
	tickers := make([]provider.Ticker, len(nodes))

	for i, node := range nodes {
		tickers[i] = provider.Ticker{
			Price:         node.Value,
			UnixTimestamp: node.Timestamp / 1000,
		}
	}

	p.stream <- tickers
}

func (p *rtdsProvider) processUpdateEvent(ev updateEvent) {
	p.stream <- []provider.Ticker{
		{
			Price:         ev.Payload.Value,
			UnixTimestamp: ev.Payload.Timestamp / 1000,
		},
	}
}

func (p *rtdsProvider) Stream() <-chan []provider.Ticker {
	return p.stream
}
