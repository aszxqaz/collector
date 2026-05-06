package wsclient

import (
	"errors"
	"time"
)

type MessageFilter func([]byte) bool

type Config struct {
	URL string

	ReconnectDelay time.Duration

	PingInterval time.Duration
	PingTimeout  time.Duration

	MaxSilence time.Duration

	MessageBuffer     int
	OverwriteMessages bool

	WriteBuffer     int
	WriteTimeout    time.Duration
	OverwriteWrites bool

	MessageFilter MessageFilter

	StatusBuffer int
}

func validateConfig(cfg Config) error {
	if cfg.PingInterval <= 0 {
		return errors.New("wsclient: PingInterval must be positive")
	}
	if cfg.PingTimeout <= 0 {
		return errors.New("wsclient: PingTimeout must be positive")
	}
	if cfg.WriteTimeout <= 0 {
		return errors.New("wsclient: WriteTimeout must be positive")
	}
	if cfg.MessageBuffer < 0 || cfg.WriteBuffer < 0 || cfg.StatusBuffer < 0 {
		return errors.New("wsclient: MessageBuffer, WriteBuffer, and StatusBuffer must be non-negative")
	}
	return nil
}

func DefaultConfig(url string) Config {
	return Config{
		URL:               url,
		ReconnectDelay:    2 * time.Second,
		PingInterval:      15 * time.Second,
		PingTimeout:       5 * time.Second,
		MaxSilence:        0,
		MessageBuffer:     1,
		OverwriteMessages: true,
		WriteBuffer:       4,
		WriteTimeout:      2 * time.Second,
		OverwriteWrites:   false,
		StatusBuffer:      10,
	}
}
