package postgres

import (
	"bytes"
	"chainlink_collector/provider"
	"chainlink_collector/saver"
	"encoding/gob"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type pgSaver struct {
	db *gorm.DB
}

type Config struct {
	DatabaseURL string
}

func New(c Config) saver.Saver {
	db, err := gorm.Open(postgres.Open(c.DatabaseURL))
	if err != nil {
		panic(err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		panic(err)
	}

	err = sqlDB.Ping()
	if err != nil {
		panic(err)
	}

	db.AutoMigrate(&Batch{})

	return &pgSaver{db}
}

func (s *pgSaver) Save(ID int64, batch []provider.Ticker) error {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(batch); err != nil {
		return err
	}
	return s.db.Create(&Batch{
		ID:      ID,
		Tickers: buf.Bytes(),
	}).Error
}

func (s *pgSaver) Load(ID int64) ([]provider.Ticker, error) {
	var batch Batch
	if err := s.db.First(&batch, ID).Error; err != nil {
		return nil, err
	}

	var tickers []provider.Ticker
	dec := gob.NewDecoder(bytes.NewReader(batch.Tickers))
	if err := dec.Decode(&tickers); err != nil {
		return nil, err
	}

	return tickers, nil
}
