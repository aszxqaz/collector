package provider

type Ticker struct {
	UnixTimestamp int64   `json:"unix_timestamp"`
	Price         float64 `json:"price"`
}

type Provider interface {
	Stream() <-chan []Ticker
}
