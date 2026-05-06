package postgres

type Batch struct {
	ID      int64  `gorm:"primaryKey"`
	Tickers []byte `gorm:"type:bytea"`
}
